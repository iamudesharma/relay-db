use std::{
    fs, io,
    path::{Component, Path},
};
#[cfg(not(unix))]
mod portable;
#[cfg(not(unix))]
pub use portable::*;
#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::*;

use crate::invalid;

/// Never follow config/skill symlinks or open special files. Roots are canonical before joining.
pub fn check(path: &Path) -> io::Result<()> {
    if !path.is_absolute() || path.components().any(|p| matches!(p, Component::ParentDir)) {
        return Err(invalid("installer requires an absolute normalized path"));
    }
    for part in path.ancestors() {
        match fs::symlink_metadata(part) {
            Ok(m) if is_link(&m) => {
                return Err(invalid(format!(
                    "symlink requires manual configuration: {}",
                    part.display()
                )));
            }
            Ok(m) if part != path && !m.is_dir() => {
                return Err(invalid("non-directory configuration parent"));
            }
            Ok(_) => (),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub fn backup(state: &Path, old: &str) -> io::Result<std::path::PathBuf> {
    let dir = state.join("backups");
    let path = dir.join(format!("{}.bak", crate::digest(old.as_bytes())));
    match read(&path)? {
        Some(saved) if saved != old => Err(invalid("backup integrity check failed")),
        Some(_) => Ok(path),
        None => {
            replace(&path, None, Some(old))?;
            Ok(path)
        }
    }
}

fn is_link(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    metadata.is_symlink()
}
