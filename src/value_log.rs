use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::batch::BatchOp;
use crate::error::{QmdbError, Result};
use crate::fs_util::{atomic_write, recover_atomic_file};
use crate::index::{Index, ValuePtr};

const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;
const HEADER_LEN: usize = 13;

pub struct ValueLog {
    active_file: File,
    base_path: PathBuf,
    active_meta_path: PathBuf,
    active_segment_id: u64,
    archived_segments: Vec<u64>,
}

#[derive(Clone)]
pub struct ValueLogReader {
    base_path: PathBuf,
    active_segment_id: u64,
}

impl ValueLog {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let base_path = path.as_ref().to_path_buf();
        let active_meta_path = active_meta_path(&base_path);
        let active_segment_id = read_active_segment_id(&active_meta_path)?;
        let archived_segments = discover_archived_segments(&base_path)?;
        let active_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&base_path)?;

        Ok(Self {
            active_file,
            base_path,
            active_meta_path,
            active_segment_id,
            archived_segments,
        })
    }

    pub fn append_put(&mut self, key: &[u8], value: &[u8]) -> Result<ValuePtr> {
        self.append_put_with_sync(key, value, true)
    }

    pub fn append_put_with_sync(
        &mut self,
        key: &[u8],
        value: &[u8],
        sync: bool,
    ) -> Result<ValuePtr> {
        let key_len = as_u32_len(key.len())?;
        let value_len = as_u32_len(value.len())?;
        let checksum = checksum_bytes(value);
        let record_offset = self.active_file.seek(SeekFrom::End(0))?;

        self.active_file.write_all(&[OP_PUT])?;
        self.active_file.write_all(&key_len.to_le_bytes())?;
        self.active_file.write_all(&value_len.to_le_bytes())?;
        self.active_file.write_all(&checksum.to_le_bytes())?;
        self.active_file.write_all(key)?;

        let value_offset = record_offset + HEADER_LEN as u64 + key.len() as u64;
        self.active_file.write_all(value)?;
        if sync {
            self.active_file.sync_data()?;
        }

        Ok(ValuePtr {
            segment_id: self.active_segment_id,
            offset: value_offset,
            len: value_len,
            checksum,
        })
    }

    pub fn append_delete(&mut self, key: &[u8]) -> Result<()> {
        self.append_delete_with_sync(key, true)
    }

    pub fn append_delete_with_sync(&mut self, key: &[u8], sync: bool) -> Result<()> {
        let key_len = as_u32_len(key.len())?;
        self.active_file.seek(SeekFrom::End(0))?;
        self.active_file.write_all(&[OP_DELETE])?;
        self.active_file.write_all(&key_len.to_le_bytes())?;
        self.active_file.write_all(&0u32.to_le_bytes())?;
        self.active_file.write_all(&0u32.to_le_bytes())?;
        self.active_file.write_all(key)?;
        if sync {
            self.active_file.sync_data()?;
        }
        Ok(())
    }

    pub fn append_batch_with_sync(
        &mut self,
        ops: &[BatchOp],
        sync: bool,
    ) -> Result<Vec<Option<ValuePtr>>> {
        let start_offset = self.active_file.seek(SeekFrom::End(0))?;
        let mut buffer = Vec::new();
        let mut pointers = Vec::with_capacity(ops.len());

        for op in ops {
            let record_offset = start_offset + buffer.len() as u64;
            match op {
                BatchOp::Put(key, value) => {
                    let checksum = checksum_bytes(value);
                    write_put(&mut buffer, key, value)?;
                    pointers.push(Some(ValuePtr {
                        segment_id: self.active_segment_id,
                        offset: record_offset + HEADER_LEN as u64 + key.len() as u64,
                        len: as_u32_len(value.len())?,
                        checksum,
                    }));
                }
                BatchOp::Delete(key) => {
                    write_delete(&mut buffer, key)?;
                    pointers.push(None);
                }
            }
        }

        self.active_file.write_all(&buffer)?;
        if sync {
            self.active_file.sync_data()?;
        }
        Ok(pointers)
    }

    pub fn read_value(&mut self, ptr: ValuePtr) -> Result<Vec<u8>> {
        let mut file = self.open_segment_for_read(ptr.segment_id)?;
        file.seek(SeekFrom::Start(ptr.offset))?;
        let mut data = vec![0u8; ptr.len as usize];
        file.read_exact(&mut data)?;
        if checksum_bytes(&data) != ptr.checksum {
            return Err(QmdbError::Corruption("value checksum mismatch"));
        }
        Ok(data)
    }

    pub fn rebuild_index(&mut self) -> Result<Index> {
        let mut index = Index::new();

        for &segment_id in &self.archived_segments {
            let path = segment_path(&self.base_path, segment_id);
            let mut file = OpenOptions::new().read(true).open(path)?;
            rebuild_index_from_file(&mut file, segment_id, &mut index)?;
        }

        self.active_file.seek(SeekFrom::Start(0))?;
        rebuild_index_from_file(&mut self.active_file, self.active_segment_id, &mut index)?;
        self.active_file.seek(SeekFrom::End(0))?;
        Ok(index)
    }

    pub fn sync(&mut self) -> Result<()> {
        self.active_file.sync_data()?;
        Ok(())
    }

    pub fn size(&mut self) -> Result<u64> {
        let active_size = self.active_file.seek(SeekFrom::End(0))?;
        let mut total_size = active_size;
        for &segment_id in &self.archived_segments {
            total_size = total_size.saturating_add(std::fs::metadata(segment_path(
                &self.base_path,
                segment_id,
            ))?
            .len());
        }
        Ok(total_size)
    }

    pub fn path(&self) -> &Path {
        &self.base_path
    }

    pub fn reader(&self) -> ValueLogReader {
        ValueLogReader {
            base_path: self.base_path.clone(),
            active_segment_id: self.active_segment_id,
        }
    }

    pub fn active_meta_path(&self) -> &Path {
        &self.active_meta_path
    }

    pub fn segment_paths(&self) -> Vec<PathBuf> {
        self.archived_segments
            .iter()
            .map(|segment_id| segment_path(&self.base_path, *segment_id))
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

    pub fn rewrite_from_entries(&mut self, entries: &[(Vec<u8>, Vec<u8>)]) -> Result<Index> {
        let temp_path = self.base_path.with_extension("log.compact");
        {
            let mut compacted = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&temp_path)?;

            for (key, value) in entries {
                write_put(&mut compacted, key, value)?;
            }
            compacted.sync_data()?;
        }

        let placeholder = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&temp_path)?;
        let old_file = std::mem::replace(&mut self.active_file, placeholder);
        drop(old_file);

        {
            let mut source = OpenOptions::new().read(true).open(&temp_path)?;
            let mut target = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&self.base_path)?;
            std::io::copy(&mut source, &mut target)?;
            target.sync_data()?;
        }
        std::fs::remove_file(&temp_path)?;
        for segment_id in self.archived_segments.drain(..) {
            let path = segment_path(&self.base_path, segment_id);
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
            .open(&self.base_path)?;
        self.rebuild_index()
    }

    fn open_segment_for_read(&self, segment_id: u64) -> Result<File> {
        let path = if segment_id == self.active_segment_id {
            self.base_path.clone()
        } else {
            segment_path(&self.base_path, segment_id)
        };
        OpenOptions::new().read(true).open(path).map_err(Into::into)
    }

    fn rotate_active_segment(&mut self) -> Result<()> {
        let next_segment_id = self.active_segment_id.saturating_add(1);
        let archived_path = segment_path(&self.base_path, self.active_segment_id);

        let placeholder = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.base_path)?;
        let old_file = std::mem::replace(&mut self.active_file, placeholder);
        drop(old_file);

        if archived_path.exists() {
            std::fs::remove_file(&archived_path)?;
        }
        std::fs::rename(&self.base_path, &archived_path)?;
        self.archived_segments.push(self.active_segment_id);
        self.archived_segments.sort_unstable();
        self.active_segment_id = next_segment_id;
        write_active_segment_id(&self.active_meta_path, self.active_segment_id)?;
        self.active_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.base_path)?;
        Ok(())
    }
}

impl ValueLogReader {
    pub fn read_value(&self, ptr: ValuePtr) -> Result<Vec<u8>> {
        let path = if ptr.segment_id == self.active_segment_id {
            self.base_path.clone()
        } else {
            segment_path(&self.base_path, ptr.segment_id)
        };
        let mut file = OpenOptions::new().read(true).open(path)?;
        file.seek(SeekFrom::Start(ptr.offset))?;
        let mut data = vec![0u8; ptr.len as usize];
        file.read_exact(&mut data)?;
        Ok(data)
    }
}

#[derive(Clone)]
pub enum LogRecord {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

pub(crate) fn read_record(file: &mut File) -> Result<Option<LogRecord>> {
    let Some((op, key_len, value_len, checksum)) = read_header(file)? else {
        return Ok(None);
    };

    let mut key = vec![0u8; key_len as usize];
    if !read_exact_or_truncated_tail(file, &mut key)? {
        return Ok(None);
    }

    match op {
        OP_PUT => {
            let mut value = vec![0u8; value_len as usize];
            if !read_exact_or_truncated_tail(file, &mut value)? {
                return Ok(None);
            }
            if checksum_bytes(&value) != checksum {
                return Err(QmdbError::Corruption("wal record checksum mismatch"));
            }
            Ok(Some(LogRecord::Put(key, value)))
        }
        OP_DELETE => {
            if checksum != 0 {
                return Err(QmdbError::Corruption("invalid delete checksum"));
            }
            Ok(Some(LogRecord::Delete(key)))
        }
        _ => Err(QmdbError::Corruption("invalid log opcode")),
    }
}

pub(crate) fn write_put<W: Write>(file: &mut W, key: &[u8], value: &[u8]) -> Result<()> {
    let key_len = as_u32_len(key.len())?;
    let value_len = as_u32_len(value.len())?;
    let checksum = checksum_bytes(value);
    file.write_all(&[OP_PUT])?;
    file.write_all(&key_len.to_le_bytes())?;
    file.write_all(&value_len.to_le_bytes())?;
    file.write_all(&checksum.to_le_bytes())?;
    file.write_all(key)?;
    file.write_all(value)?;
    Ok(())
}

pub(crate) fn write_delete<W: Write>(file: &mut W, key: &[u8]) -> Result<()> {
    let key_len = as_u32_len(key.len())?;
    file.write_all(&[OP_DELETE])?;
    file.write_all(&key_len.to_le_bytes())?;
    file.write_all(&0u32.to_le_bytes())?;
    file.write_all(&0u32.to_le_bytes())?;
    file.write_all(key)?;
    Ok(())
}

fn as_u32_len(len: usize) -> Result<u32> {
    u32::try_from(len).map_err(|_| QmdbError::Corruption("record too large"))
}

fn rebuild_index_from_file(file: &mut File, segment_id: u64, index: &mut Index) -> Result<()> {
    file.seek(SeekFrom::Start(0))?;

    loop {
        let record_offset = file.stream_position()?;
        let Some((op, key_len, value_len, checksum)) = read_header(file)? else {
            break;
        };

        let mut key = vec![0u8; key_len as usize];
        if !read_exact_or_truncated_tail(file, &mut key)? {
            break;
        }

        match op {
            OP_PUT => {
                let value_offset = record_offset + HEADER_LEN as u64 + key.len() as u64;
                let mut value = vec![0u8; value_len as usize];
                if !read_exact_or_truncated_tail(file, &mut value)? {
                    break;
                }
                if checksum_bytes(&value) != checksum {
                    return Err(QmdbError::Corruption("value log checksum mismatch"));
                }
                index.insert(
                    key,
                    ValuePtr {
                        segment_id,
                        offset: value_offset,
                        len: value_len,
                        checksum,
                    },
                );
            }
            OP_DELETE => {
                if checksum != 0 {
                    return Err(QmdbError::Corruption("invalid delete checksum"));
                }
                index.delete(&key);
            }
            _ => return Err(QmdbError::Corruption("invalid value log opcode")),
        }
    }

    Ok(())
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
        .ok_or(QmdbError::Corruption("invalid value log path"))?;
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

fn read_header(file: &mut File) -> Result<Option<(u8, u32, u32, u32)>> {
    let mut header = [0u8; HEADER_LEN];
    match file.read_exact(&mut header) {
        Ok(()) => Ok(Some((
            header[0],
            u32::from_le_bytes(header[1..5].try_into().unwrap()),
            u32::from_le_bytes(header[5..9].try_into().unwrap()),
            u32::from_le_bytes(header[9..13].try_into().unwrap()),
        ))),
        Err(err) if err.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn read_exact_or_truncated_tail(file: &mut File, buf: &mut [u8]) -> Result<bool> {
    match file.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::UnexpectedEof => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn checksum_bytes(data: &[u8]) -> u32 {
    let mut hash = 0x811c9dc5u32;
    for byte in data {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x01000193);
    }
    hash
}
