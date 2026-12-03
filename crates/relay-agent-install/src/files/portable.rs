use super::{check, invalid};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};
use tempfile::NamedTempFile;

pub fn read(path: &Path) -> io::Result<Option<String>> {
    check(path)?;
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Ok(m) if !m.is_file() => {
            return Err(invalid("expected a regular configuration or skill file"));
        }
        Ok(_) => (),
        Err(e) => return Err(e),
    }
    let mut bytes = Vec::new();
    const MAX: u64 = 16 * 1024 * 1024;
    File::open(path)?.take(MAX + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX {
        return Err(invalid("configuration exceeds 16 MiB"));
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| invalid("configuration is not UTF-8"))
}

pub fn ensure_dir(path: &Path) -> io::Result<()> {
    check(path)?;
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    builder.create(path)
}

pub fn lock(state: &Path) -> io::Result<File> {
    ensure_dir(state)?;
    let path = state.join("install.lock");
    check(&path)?;
    let mut opts = OpenOptions::new();
    opts.create(true).truncate(false).write(true).read(true);
    let file = opts.open(path)?;
    fs2::FileExt::try_lock_exclusive(&file)?;
    Ok(file)
}

pub fn replace(path: &Path, old: Option<&str>, new: Option<&str>) -> io::Result<()> {
    if old == new {
        return Ok(());
    }
    let parent = path
        .parent()
        .ok_or_else(|| invalid("missing installation directory"))?;
    ensure_dir(parent)?;
    let verify = || -> io::Result<()> {
        if read(path)?.as_deref() != old {
            Err(invalid(format!(
                "file changed concurrently: {}",
                path.display()
            )))
        } else {
            Ok(())
        }
    };
    if let Some(new) = new {
        let mut tmp = NamedTempFile::new_in(parent)?;
        tmp.write_all(new.as_bytes())?;
        if old.is_some() {
            tmp.as_file()
                .set_permissions(fs::metadata(path)?.permissions())?;
        }
        tmp.as_file().sync_all()?;
        verify()?;
        if old.is_some() {
            tmp.persist(path)?;
        } else {
            tmp.persist_noclobber(path)?;
        }
    } else {
        verify()?;
        fs::remove_file(path)?;
    }
    Ok(())
}

pub fn remove_empty_dir(path: &Path) -> io::Result<()> {
    check(path)?;
    fs::remove_dir(path)
}
