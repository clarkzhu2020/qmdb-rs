use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::Result;

pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let temp_path = sibling_path(path, "tmp");
    let backup_path = sibling_path(path, "bak");
    if temp_path.exists() {
        std::fs::remove_file(&temp_path)?;
    }

    {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)?;
        file.write_all(bytes)?;
        file.sync_data()?;
    }

    replace_file(path, &temp_path, &backup_path)
}

pub fn recover_atomic_file(path: &Path) -> Result<()> {
    let temp_path = sibling_path(path, "tmp");
    let backup_path = sibling_path(path, "bak");
    if !path.exists() && backup_path.exists() {
        std::fs::rename(&backup_path, path)?;
    }
    if temp_path.exists() {
        std::fs::remove_file(temp_path)?;
    }
    Ok(())
}

pub fn recover_atomic_dir(path: &Path) -> Result<()> {
    let staging_path = sibling_path(path, "staging");
    let backup_path = sibling_path(path, "bak");
    if !path.exists() && backup_path.exists() {
        std::fs::rename(&backup_path, path)?;
    }
    if staging_path.exists() {
        std::fs::remove_dir_all(staging_path)?;
    }
    Ok(())
}

pub fn atomic_replace_dir(target: &Path, staging: &Path) -> Result<()> {
    let backup_path = sibling_path(target, "bak");
    if backup_path.exists() {
        std::fs::remove_dir_all(&backup_path)?;
    }

    if target.exists() {
        std::fs::rename(target, &backup_path)?;
    }

    if let Err(err) = std::fs::rename(staging, target) {
        if backup_path.exists() && !target.exists() {
            let _ = std::fs::rename(&backup_path, target);
        }
        return Err(err.into());
    }

    if backup_path.exists() {
        std::fs::remove_dir_all(backup_path)?;
    }
    Ok(())
}

pub fn link_or_copy_file(source: &Path, target: &Path) -> Result<()> {
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if target.exists() {
        std::fs::remove_file(target)?;
    }

    match std::fs::hard_link(source, target) {
        Ok(()) => Ok(()),
        Err(_) => {
            std::fs::copy(source, target)?;
            Ok(())
        }
    }
}

fn replace_file(target: &Path, temp_path: &Path, backup_path: &Path) -> Result<()> {
    if backup_path.exists() {
        std::fs::remove_file(backup_path)?;
    }

    if target.exists() {
        std::fs::rename(target, backup_path)?;
    }

    if let Err(err) = std::fs::rename(temp_path, target) {
        if backup_path.exists() && !target.exists() {
            let _ = std::fs::rename(backup_path, target);
        }
        return Err(err.into());
    }

    if backup_path.exists() {
        std::fs::remove_file(backup_path)?;
    }
    Ok(())
}

fn sibling_path(path: &Path, suffix: &str) -> PathBuf {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("artifact");
    path.with_file_name(format!("{file_name}.{suffix}"))
}
