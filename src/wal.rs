use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::batch::BatchOp;
use crate::error::Result;
use crate::fs_util::{atomic_write, recover_atomic_file};
use crate::value_log::{read_record, write_delete, write_put, LogRecord};

#[derive(Debug, Clone, Copy)]
pub struct WalPosition {
    pub segment_id: u64,
    pub offset: u64,
}

pub struct Wal {
    active_file: File,
    log_path: PathBuf,
    active_meta_path: PathBuf,
    active_segment_id: u64,
    archived_segments: Vec<u64>,
    applied_meta_path: PathBuf,
    applied_position: WalPosition,
}

impl Wal {
    pub fn open(log_path: impl AsRef<Path>, applied_meta_path: impl AsRef<Path>) -> Result<Self> {
        let log_path = log_path.as_ref().to_path_buf();
        let active_meta_path = active_meta_path(&log_path);
        let active_segment_id = read_active_segment_id(&active_meta_path)?;
        let archived_segments = discover_archived_segments(&log_path)?;
        let active_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&log_path)?;
        let applied_meta_path = applied_meta_path.as_ref().to_path_buf();
        let applied_position = read_applied_position(&applied_meta_path)?;

        Ok(Self {
            active_file,
            log_path,
            active_meta_path,
            active_segment_id,
            archived_segments,
            applied_meta_path,
            applied_position,
        })
    }

    pub fn append_put(&mut self, key: &[u8], value: &[u8]) -> Result<WalPosition> {
        self.append_put_with_sync(key, value, true)
    }

    pub fn append_put_with_sync(
        &mut self,
        key: &[u8],
        value: &[u8],
        sync: bool,
    ) -> Result<WalPosition> {
        self.active_file.seek(SeekFrom::End(0))?;
        write_put(&mut self.active_file, key, value)?;
        if sync {
            self.active_file.sync_data()?;
        }
        Ok(WalPosition {
            segment_id: self.active_segment_id,
            offset: self.active_file.seek(SeekFrom::End(0))?,
        })
    }

    pub fn append_delete(&mut self, key: &[u8]) -> Result<WalPosition> {
        self.append_delete_with_sync(key, true)
    }

    pub fn append_delete_with_sync(&mut self, key: &[u8], sync: bool) -> Result<WalPosition> {
        self.active_file.seek(SeekFrom::End(0))?;
        write_delete(&mut self.active_file, key)?;
        if sync {
            self.active_file.sync_data()?;
        }
        Ok(WalPosition {
            segment_id: self.active_segment_id,
            offset: self.active_file.seek(SeekFrom::End(0))?,
        })
    }

    pub fn append_batch_with_sync(
        &mut self,
        ops: &[BatchOp],
        sync: bool,
    ) -> Result<WalPosition> {
        let mut buffer = Vec::new();
        for op in ops {
            match op {
                BatchOp::Put(key, value) => write_put(&mut buffer, key, value)?,
                BatchOp::Delete(key) => write_delete(&mut buffer, key)?,
            }
        }

        let start = self.active_file.seek(SeekFrom::End(0))?;
        self.active_file.write_all(&buffer)?;
        if sync {
            self.active_file.sync_data()?;
        }
        Ok(WalPosition {
            segment_id: self.active_segment_id,
            offset: start + buffer.len() as u64,
        })
    }

    pub fn unapplied_records(&mut self) -> Result<Vec<LogRecord>> {
        let mut records = Vec::new();
        for &segment_id in &self.archived_segments {
            if segment_id < self.applied_position.segment_id {
                continue;
            }
            let path = segment_path(&self.log_path, segment_id);
            let mut file = OpenOptions::new().read(true).open(path)?;
            let start = if segment_id == self.applied_position.segment_id {
                self.applied_position.offset
            } else {
                0
            };
            file.seek(SeekFrom::Start(start))?;
            while let Some(record) = read_record(&mut file)? {
                records.push(record);
            }
        }

        let start = if self.active_segment_id == self.applied_position.segment_id {
            self.applied_position.offset
        } else {
            0
        };
        self.active_file.seek(SeekFrom::Start(start))?;
        while let Some(record) = read_record(&mut self.active_file)? {
            records.push(record);
        }
        self.active_file.seek(SeekFrom::End(0))?;
        Ok(records)
    }

    pub fn mark_applied(&mut self, position: WalPosition) -> Result<()> {
        self.applied_position = position;
        atomic_write(
            &self.applied_meta_path,
            format!("{}:{}", position.segment_id, position.offset).as_bytes(),
        )
    }

    pub fn current_position(&mut self) -> Result<WalPosition> {
        Ok(WalPosition {
            segment_id: self.active_segment_id,
            offset: self.active_file.seek(SeekFrom::End(0))?,
        })
    }

    pub fn sync(&mut self) -> Result<()> {
        self.active_file.sync_data()?;
        Ok(())
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    pub fn applied_meta_path(&self) -> &Path {
        &self.applied_meta_path
    }

    pub fn active_meta_path(&self) -> &Path {
        &self.active_meta_path
    }

    pub fn segment_paths(&self) -> Vec<PathBuf> {
        self.archived_segments
            .iter()
            .map(|segment_id| segment_path(&self.log_path, *segment_id))
            .collect()
    }

    pub fn active_segment_id(&self) -> u64 {
        self.active_segment_id
    }

    pub fn archived_segment_ids(&self) -> &[u64] {
        &self.archived_segments
    }

    pub fn maybe_rotate(&mut self, max_segment_size: Option<u64>) -> Result<()> {
        let Some(max_segment_size) = max_segment_size else {
            return Ok(());
        };

        let current_size = self.active_file.seek(SeekFrom::End(0))?;
        if current_size < max_segment_size {
            return Ok(());
        }
        self.rotate_active_segment()
    }

    pub fn reset(&mut self) -> Result<()> {
        let replacement = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&self.log_path)?;
        let old_file = std::mem::replace(&mut self.active_file, replacement);
        drop(old_file);

        for segment_id in self.archived_segments.drain(..) {
            let path = segment_path(&self.log_path, segment_id);
            if path.exists() {
                std::fs::remove_file(path)?;
            }
        }
        self.active_segment_id = 1;
        write_active_segment_id(&self.active_meta_path, self.active_segment_id)?;
        self.active_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.log_path)?;
        self.mark_applied(WalPosition {
            segment_id: 1,
            offset: 0,
        })?;
        Ok(())
    }

    fn rotate_active_segment(&mut self) -> Result<()> {
        let next_segment_id = self.active_segment_id.saturating_add(1);
        let archived_path = segment_path(&self.log_path, self.active_segment_id);

        let placeholder = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.log_path)?;
        let old_file = std::mem::replace(&mut self.active_file, placeholder);
        drop(old_file);

        if archived_path.exists() {
            std::fs::remove_file(&archived_path)?;
        }
        std::fs::rename(&self.log_path, &archived_path)?;
        self.archived_segments.push(self.active_segment_id);
        self.archived_segments.sort_unstable();
        self.active_segment_id = next_segment_id;
        write_active_segment_id(&self.active_meta_path, self.active_segment_id)?;
        self.active_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.log_path)?;
        Ok(())
    }
}

fn read_applied_position(path: &Path) -> Result<WalPosition> {
    recover_atomic_file(path)?;
    if !path.exists() {
        let position = WalPosition {
            segment_id: 1,
            offset: 0,
        };
        atomic_write(path, b"1:0")?;
        return Ok(position);
    }

    let mut content = String::new();
    OpenOptions::new()
        .read(true)
        .open(path)?
        .read_to_string(&mut content)?;

    let trimmed = content.trim();
    if let Some((segment, offset)) = trimmed.split_once(':') {
        Ok(WalPosition {
            segment_id: segment.parse::<u64>().unwrap_or(1),
            offset: offset.parse::<u64>().unwrap_or(0),
        })
    } else {
        Ok(WalPosition {
            segment_id: 1,
            offset: trimmed.parse::<u64>().unwrap_or(0),
        })
    }
}

fn active_meta_path(base_path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.active", base_path.display()))
}

fn segment_path(base_path: &Path, segment_id: u64) -> PathBuf {
    PathBuf::from(format!("{}.{segment_id:020}.seg", base_path.display()))
}

fn read_active_segment_id(path: &Path) -> Result<u64> {
    recover_atomic_file(path)?;
    if !path.exists() {
        write_active_segment_id(path, 1)?;
        return Ok(1);
    }

    let content = std::fs::read_to_string(path)?;
    Ok(content.trim().parse::<u64>().unwrap_or(1))
}

fn write_active_segment_id(path: &Path, segment_id: u64) -> Result<()> {
    atomic_write(path, segment_id.to_string().as_bytes())
}

fn discover_archived_segments(base_path: &Path) -> Result<Vec<u64>> {
    let parent = base_path.parent().unwrap_or_else(|| Path::new("."));
    let base_name = base_path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    let prefix = format!("{base_name}.");
    let suffix = ".seg";
    let mut segments = Vec::new();

    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(file_name) = file_name.to_str() else {
            continue;
        };
        if !file_name.starts_with(&prefix) || !file_name.ends_with(suffix) {
            continue;
        }
        let segment_id = &file_name[prefix.len()..file_name.len() - suffix.len()];
        if let Ok(segment_id) = segment_id.parse::<u64>() {
            segments.push(segment_id);
        }
    }

    segments.sort_unstable();
    Ok(segments)
}
