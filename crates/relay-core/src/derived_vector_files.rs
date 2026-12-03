//! Filesystem operations shared by vector publication and SQLite purge recovery.
use std::{
    fs,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

use crate::{Error, Result};

pub(crate) mod frame;
pub(crate) mod linear;

pub(crate) const ROOT: &str = "derived-vector-v1";

pub(crate) fn tenant_prefix(tenant: &str) -> String {
    hex::encode(Sha256::digest(tenant.as_bytes()))
}

pub(crate) fn remove_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    fs::File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub(crate) fn directory(root: &Path) -> Result<Option<PathBuf>> {
    let path = root.join(ROOT);
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_dir() => Ok(Some(path)),
        Ok(_) => Err(Error::Layout("invalid derived vector directory".into())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn purge(root: &Path, tenant: &str) -> Result<()> {
    let Some(path) = directory(root)? else {
        return Ok(());
    };
    let prefix = format!("{}-", tenant_prefix(tenant));
    for entry in fs::read_dir(&path)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(&prefix))
        {
            remove_file(&entry.path())?;
        }
    }
    sync_dir(&path)
}
