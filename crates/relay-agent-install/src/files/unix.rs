//! Anchor each operation to directory handles. A redirected path or symbolic link
//! cannot turn a project install or cleanup into a write in a different directory.
use std::{
    ffi::OsStr,
    fs::{File, Permissions},
    io::{self, Read, Write},
    path::{Component, Path},
};

use rustix::{
    fd::OwnedFd,
    fs::{self, AtFlags, Mode, OFlags},
    io::Errno,
};

use super::invalid;

const PRIVATE: Mode = Mode::RUSR.union(Mode::WUSR);
const DIR_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::DIRECTORY);

fn directory(path: &Path, create: bool) -> io::Result<OwnedFd> {
    let mut parts = path.components();
    if parts.next() != Some(Component::RootDir) {
        return Err(invalid("installer needs an absolute normalized directory"));
    }
    let mut dir = fs::open("/", DIR_FLAGS, Mode::empty())?;
    for part in parts {
        let Component::Normal(name) = part else {
            return Err(invalid("invalid directory component"));
        };
        dir = match fs::openat(&dir, name, DIR_FLAGS, Mode::empty()) {
            Ok(fd) => fd,
            Err(Errno::NOENT) if create => {
                match fs::mkdirat(&dir, name, PRIVATE | Mode::XUSR) {
                    Ok(()) => fs::fsync(&dir)?,
                    Err(Errno::EXIST) => (),
                    Err(e) => return Err(e.into()),
                }
                fs::openat(&dir, name, DIR_FLAGS, Mode::empty())?
            }
            Err(e) => return Err(e.into()),
        };
    }
    Ok(dir)
}

fn parts(path: &Path) -> io::Result<(&Path, &OsStr)> {
    path.parent()
        .zip(path.file_name())
        .ok_or_else(|| invalid("expected a file path"))
}

fn snapshot(dir: &OwnedFd, name: &OsStr) -> io::Result<Option<(String, Permissions)>> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let file = match fs::openat(dir, name, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(invalid("installer expects a regular file"));
    }
    const MAX: u64 = 16 * 1024 * 1024;
    let mut bytes = Vec::new();
    file.take(MAX + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX {
        return Err(invalid("configuration exceeds 16 MiB"));
    }
    let text = String::from_utf8(bytes).map_err(|_| invalid("configuration is not UTF-8"))?;
    Ok(Some((text, metadata.permissions())))
}

pub fn read(path: &Path) -> io::Result<Option<String>> {
    let (parent, name) = parts(path)?;
    let dir = match directory(parent, false) {
        Ok(dir) => dir,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    Ok(snapshot(&dir, name)?.map(|(text, _)| text))
}

pub fn lock(state: &Path) -> io::Result<File> {
    let dir = directory(state, true)?;
    let flags =
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let file = File::from(fs::openat(&dir, "install.lock", flags, PRIVATE)?);
    if !file.metadata()?.is_file() {
        return Err(invalid("invalid installer lock"));
    }
    fs2::FileExt::try_lock_exclusive(&file)?;
    Ok(file)
}

pub fn replace(path: &Path, old: Option<&str>, new: Option<&str>) -> io::Result<()> {
    if old == new {
        return Ok(());
    }
    let (parent, name) = parts(path)?;
    let dir = directory(parent, new.is_some())?;
    let verify = || -> io::Result<Option<Permissions>> {
        let seen = snapshot(&dir, name)?;
        if seen.as_ref().map(|(s, _)| s.as_str()) != old {
            return Err(invalid(format!(
                "file changed concurrently: {}",
                path.display()
            )));
        }
        Ok(seen.map(|(_, p)| p))
    };
    if let Some(content) = new {
        let id = getrandom::u64()
            .map_err(|_| io::Error::other("unable to create a random staging filename"))?;
        let staging_name = format!(".relaydb-{id:016x}.tmp");
        let flags =
            OFlags::WRONLY | OFlags::EXCL | OFlags::CREATE | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        let mut stage = File::from(fs::openat(&dir, staging_name.as_str(), flags, PRIVATE)?);
        let result = (|| -> io::Result<()> {
            stage.write_all(content.as_bytes())?;
            if let Some(permissions) = verify()? {
                stage.set_permissions(permissions)?;
            }
            stage.sync_all()?;
            verify()?;
            if old.is_some() {
                fs::renameat(&dir, staging_name.as_str(), &dir, name)?;
            } else {
                // A new destination must remain absent up to publication.
                fs::linkat(&dir, staging_name.as_str(), &dir, name, AtFlags::empty())?;
            }
            Ok(())
        })();
        let cleanup = fs::unlinkat(&dir, staging_name.as_str(), AtFlags::empty());
        result?;
        match cleanup {
            Ok(()) | Err(Errno::NOENT) => (),
            Err(e) => return Err(e.into()),
        }
    } else {
        verify()?;
        fs::unlinkat(&dir, name, AtFlags::empty())?;
    }
    fs::fsync(&dir)?;
    Ok(())
}

pub fn remove_empty_dir(path: &Path) -> io::Result<()> {
    let (parent, name) = parts(path)?;
    let dir = directory(parent, false)?;
    fs::unlinkat(dir, name, AtFlags::REMOVEDIR)?;
    Ok(())
}
