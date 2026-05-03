use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::thread;

use crate::batch::{BatchOp, WriteBatch};
use crate::error::{QmdbError, Result};
use crate::fs_util::{atomic_replace_dir, atomic_write, recover_atomic_dir};
use crate::index::Index;
use crate::manifest::{EngineStats, Manifest};
use crate::merkle;
use crate::options::QmdbOptions;
use crate::read_options::ReadOptions;
use crate::value_log::{LogRecord, ValueLog, ValueLogReader};
use crate::wal::{Wal, WalPosition};
use crate::write_options::WriteOptions;

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub path: std::path::PathBuf,
    pub entry_count: usize,
    pub merkle_root: [u8; 32],
    pub value_log_size: u64,
    pub wal_size: u64,
}

#[derive(Debug, Clone)]
pub struct HealthReport {
    pub writable: bool,
    pub entry_count: usize,
    pub merkle_root: [u8; 32],
    pub active_value_log_segment: u64,
    pub active_wal_segment: u64,
    pub archived_value_log_segments: usize,
    pub archived_wal_segments: usize,
}

#[derive(Debug, Clone, Default)]
pub struct SyncStats {
    pub pending_writes: usize,
    pub flush_count: u64,
    pub flushed_writes: u64,
    pub total_flush_time: std::time::Duration,
    pub last_flush_time: std::time::Duration,
}

#[derive(Debug, Clone)]
struct MerkleCache {
    root: [u8; 32],
    dirty: bool,
}

#[derive(Debug, Clone, Default)]
struct PendingSync {
    writes: usize,
    last_wal_position: Option<WalPosition>,
    stats: SyncStats,
}

#[derive(Debug, Clone)]
pub struct QmdbIterator {
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    position: usize,
}

impl Iterator for QmdbIterator {
    type Item = (Vec<u8>, Vec<u8>);

    fn next(&mut self) -> Option<Self::Item> {
        if self.position >= self.entries.len() {
            return None;
        }
        let item = self.entries[self.position].clone();
        self.position += 1;
        Some(item)
    }
}

#[derive(Debug, Clone)]
pub struct QmdbCursor {
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    position: usize,
}

impl QmdbCursor {
    pub fn valid(&self) -> bool {
        self.position < self.entries.len()
    }

    pub fn seek_to_first(&mut self) {
        self.position = 0;
    }

    pub fn seek(&mut self, target: &[u8]) {
        self.position = self
            .entries
            .partition_point(|(key, _)| key.as_slice() < target);
    }

    pub fn next(&mut self) {
        if self.valid() {
            self.position += 1;
        }
    }

    pub fn key(&self) -> Option<&[u8]> {
        self.entries
            .get(self.position)
            .map(|(key, _)| key.as_slice())
    }

    pub fn value(&self) -> Option<&[u8]> {
        self.entries
            .get(self.position)
            .map(|(_, value)| value.as_slice())
    }

    pub fn into_iter(self) -> QmdbIterator {
        QmdbIterator {
            entries: self.entries,
            position: self.position,
        }
    }
}

#[derive(Clone)]
pub struct QmdbLazyCursor {
    entries: Vec<(Vec<u8>, crate::index::ValuePtr)>,
    reader: ValueLogReader,
    position: usize,
}

impl QmdbLazyCursor {
    pub fn valid(&self) -> bool {
        self.position < self.entries.len()
    }

    pub fn seek_to_first(&mut self) {
        self.position = 0;
    }

    pub fn seek(&mut self, target: &[u8]) {
        self.position = self
            .entries
            .partition_point(|(key, _)| key.as_slice() < target);
    }

    pub fn next(&mut self) {
        if self.valid() {
            self.position += 1;
        }
    }

    pub fn key(&self) -> Option<&[u8]> {
        self.entries
            .get(self.position)
            .map(|(key, _)| key.as_slice())
    }

    pub fn value(&self) -> Result<Option<Vec<u8>>> {
        let Some((_, ptr)) = self.entries.get(self.position) else {
            return Ok(None);
        };
        Ok(Some(self.reader.read_value(*ptr)?))
    }
}

pub struct Qmdb {
    options: QmdbOptions,
    lock_path: PathBuf,
    _lock_file: std::fs::File,
    index: Mutex<Index>,
    vlog: Mutex<ValueLog>,
    wal: Mutex<Wal>,
    manifest: Mutex<Manifest>,
    merkle_cache: Mutex<MerkleCache>,
    pending_sync: Mutex<PendingSync>,
}

impl Qmdb {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(path, QmdbOptions::default())
    }

    pub fn open_with_options(path: impl AsRef<Path>, options: QmdbOptions) -> Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            if options.create_if_missing {
                std::fs::create_dir_all(path)?;
            } else {
                return Err(std::io::Error::from(std::io::ErrorKind::NotFound).into());
            }
        }

        let vlog_path = path.join("value.log");
        let wal_path = path.join("wal.log");
        let wal_meta_path = path.join("wal.applied");
        let manifest_path = path.join("manifest.meta");
        let lock_path = path.join("LOCK");
        let lock_file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock_path)
            .map_err(|err| {
                if err.kind() == std::io::ErrorKind::AlreadyExists {
                    QmdbError::Corruption("database directory is already locked")
                } else {
                    QmdbError::Io(err)
                }
            })?;

        let mut vlog = ValueLog::open(vlog_path)?;
        let mut index = vlog.rebuild_index()?;
        let mut wal = Wal::open(wal_path, wal_meta_path)?;
        let mut manifest = Manifest::open(manifest_path)?;

        for record in wal.unapplied_records()? {
            apply_record(&mut vlog, &mut index, record)?;
        }

        let current_offset = wal.current_position()?;
        wal.mark_applied(current_offset)?;
        manifest.sync_recovered_state(index.len())?;
        manifest.sync_value_log_segments(vlog.active_segment_id(), vlog.archived_segment_ids())?;
        manifest.sync_wal_segments(wal.active_segment_id(), wal.archived_segment_ids())?;

        Ok(Self {
            options,
            lock_path,
            _lock_file: lock_file,
            index: Mutex::new(index),
            vlog: Mutex::new(vlog),
            wal: Mutex::new(wal),
            manifest: Mutex::new(manifest),
            merkle_cache: Mutex::new(MerkleCache {
                root: merkle::empty_root(),
                dirty: true,
            }),
            pending_sync: Mutex::new(PendingSync::default()),
        })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_opt(key, value, WriteOptions::default())
    }

    pub fn put_opt(&self, key: &[u8], value: &[u8], write_options: WriteOptions) -> Result<()> {
        {
            let mut index = self.index.lock().unwrap();
            let mut vlog = self.vlog.lock().unwrap();
            let mut wal = self.wal.lock().unwrap();
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            let deferred_sync =
                sync_wal && sync_value_log && sync_batch_size > 1;

            wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
            vlog.maybe_rotate(self.options.value_log_segment_size_bytes)?;
            let wal_offset = wal.append_put_with_sync(key, value, sync_wal && !deferred_sync)?;
            let ptr =
                vlog.append_put_with_sync(key, value, sync_value_log && !deferred_sync)?;
            index.insert(key.to_vec(), ptr);
            mark_merkle_dirty(&self.merkle_cache);

            finish_write_commit(
                &self.pending_sync,
                &mut wal,
                &mut vlog,
                wal_offset,
                deferred_sync,
                sync_batch_size,
            )?;
            self.manifest.lock().unwrap().record_write(index.len())?;
            sync_manifest_segments(&self.manifest, &vlog)?;
            sync_manifest_wal_segments(&self.manifest, &wal)?;
        }
        self.maybe_auto_compact()?;
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.get_opt(key, &ReadOptions::default())
    }

    pub fn get_opt(&self, key: &[u8], read_options: &ReadOptions) -> Result<Vec<u8>> {
        if !read_options.contains(key) {
            return Err(QmdbError::NotFound);
        }
        let index = self.index.lock().unwrap();
        let ptr = index.get(key).ok_or(QmdbError::NotFound)?;
        drop(index);
        let mut vlog = self.vlog.lock().unwrap();
        vlog.read_value(ptr)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.delete_opt(key, WriteOptions::default())
    }

    pub fn delete_opt(&self, key: &[u8], write_options: WriteOptions) -> Result<()> {
        {
            let mut index = self.index.lock().unwrap();
            let mut vlog = self.vlog.lock().unwrap();
            let mut wal = self.wal.lock().unwrap();
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            let deferred_sync =
                sync_wal && sync_value_log && sync_batch_size > 1;

            wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
            vlog.maybe_rotate(self.options.value_log_segment_size_bytes)?;
            let wal_offset = wal.append_delete_with_sync(key, sync_wal && !deferred_sync)?;
            vlog.append_delete_with_sync(key, sync_value_log && !deferred_sync)?;
            index.delete(key);
            mark_merkle_dirty(&self.merkle_cache);

            finish_write_commit(
                &self.pending_sync,
                &mut wal,
                &mut vlog,
                wal_offset,
                deferred_sync,
                sync_batch_size,
            )?;
            self.manifest.lock().unwrap().record_write(index.len())?;
            sync_manifest_segments(&self.manifest, &vlog)?;
            sync_manifest_wal_segments(&self.manifest, &wal)?;
        }
        self.maybe_auto_compact()?;
        Ok(())
    }

    pub fn write(&self, batch: WriteBatch) -> Result<()> {
        self.write_opt(batch, WriteOptions::default())
    }

    pub fn write_opt(&self, batch: WriteBatch, write_options: WriteOptions) -> Result<()> {
        {
            let mut index = self.index.lock().unwrap();
            let mut vlog = self.vlog.lock().unwrap();
            let mut wal = self.wal.lock().unwrap();
            let mut last_offset = wal.current_position()?;
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            let deferred_sync =
                sync_wal && sync_value_log && sync_batch_size > 1;

            for op in batch.into_ops() {
                wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
                vlog.maybe_rotate(self.options.value_log_segment_size_bytes)?;
                match op {
                    BatchOp::Put(key, value) => {
                        last_offset =
                            wal.append_put_with_sync(&key, &value, sync_wal && !deferred_sync)?;
                        let ptr = vlog.append_put_with_sync(
                            &key,
                            &value,
                            sync_value_log && !deferred_sync,
                        )?;
                        index.insert(key, ptr);
                    }
                    BatchOp::Delete(key) => {
                        last_offset =
                            wal.append_delete_with_sync(&key, sync_wal && !deferred_sync)?;
                        vlog.append_delete_with_sync(&key, sync_value_log && !deferred_sync)?;
                        index.delete(&key);
                    }
                }
            }
            mark_merkle_dirty(&self.merkle_cache);

            finish_write_commit(
                &self.pending_sync,
                &mut wal,
                &mut vlog,
                last_offset,
                deferred_sync,
                sync_batch_size,
            )?;
            self.manifest.lock().unwrap().record_write(index.len())?;
            sync_manifest_segments(&self.manifest, &vlog)?;
            sync_manifest_wal_segments(&self.manifest, &wal)?;
        }
        self.maybe_auto_compact()?;
        Ok(())
    }

    pub fn write_parallel(&self, batch: WriteBatch) -> Result<()> {
        self.write_parallel_opt(batch, WriteOptions::default())
    }

    pub fn write_parallel_opt(
        &self,
        batch: WriteBatch,
        write_options: WriteOptions,
    ) -> Result<()> {
        let prepared = prepare_batch_parallel(batch)?;

        {
            let mut index = self.index.lock().unwrap();
            let mut vlog = self.vlog.lock().unwrap();
            let mut wal = self.wal.lock().unwrap();
            let mut last_offset = wal.current_position()?;
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            let deferred_sync =
                sync_wal && sync_value_log && sync_batch_size > 1;

            for op in prepared {
                wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
                vlog.maybe_rotate(self.options.value_log_segment_size_bytes)?;
                match op {
                    BatchOp::Put(key, value) => {
                        last_offset =
                            wal.append_put_with_sync(&key, &value, sync_wal && !deferred_sync)?;
                        let ptr = vlog.append_put_with_sync(
                            &key,
                            &value,
                            sync_value_log && !deferred_sync,
                        )?;
                        index.insert(key, ptr);
                    }
                    BatchOp::Delete(key) => {
                        last_offset =
                            wal.append_delete_with_sync(&key, sync_wal && !deferred_sync)?;
                        vlog.append_delete_with_sync(&key, sync_value_log && !deferred_sync)?;
                        index.delete(&key);
                    }
                }
            }
            mark_merkle_dirty(&self.merkle_cache);

            finish_write_commit(
                &self.pending_sync,
                &mut wal,
                &mut vlog,
                last_offset,
                deferred_sync,
                sync_batch_size,
            )?;
            self.manifest.lock().unwrap().record_write(index.len())?;
            sync_manifest_segments(&self.manifest, &vlog)?;
            sync_manifest_wal_segments(&self.manifest, &wal)?;
        }
        self.maybe_auto_compact()?;
        Ok(())
    }

    pub fn merkle_root(&self) -> Result<[u8; 32]> {
        {
            let cache = self.merkle_cache.lock().unwrap();
            if !cache.dirty {
                return Ok(cache.root);
            }
        }

        let index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let entries = collect_entries_locked(&index, &mut vlog)?;
        let root = build_merkle_from_entries(&entries);
        let mut cache = self.merkle_cache.lock().unwrap();
        cache.root = root;
        cache.dirty = false;
        self.manifest.lock().unwrap().set_merkle_root(root)?;
        Ok(root)
    }

    pub fn scan(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scan_opt(&ReadOptions::default())
    }

    pub fn scan_opt(&self, read_options: &ReadOptions) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let entries = collect_entries_locked(&index, &mut vlog)?;
        Ok(entries
            .into_iter()
            .filter(|(key, _)| read_options.contains(key))
            .collect())
    }

    pub fn prefix_scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let entries = self.scan()?;
        Ok(entries
            .into_iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .collect())
    }

    pub fn range_scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let entries = self.scan_opt(
            &ReadOptions::new()
                .with_lower_bound(start.to_vec())
                .with_upper_bound(end.to_vec()),
        )?;
        Ok(entries
            .into_iter()
            .collect())
    }

    pub fn stats(&self) -> EngineStats {
        self.manifest.lock().unwrap().stats()
    }

    pub fn health_check(&self) -> Result<HealthReport> {
        let stats = self.stats();
        let merkle_root = self.merkle_root()?;
        Ok(HealthReport {
            writable: self.lock_path.exists(),
            entry_count: stats.entry_count,
            merkle_root,
            active_value_log_segment: stats.active_value_log_segment,
            active_wal_segment: stats.active_wal_segment,
            archived_value_log_segments: stats.archived_value_log_segments.len(),
            archived_wal_segments: stats.archived_wal_segments.len(),
        })
    }

    pub fn sync_stats(&self) -> SyncStats {
        let pending = self.pending_sync.lock().unwrap();
        let mut stats = pending.stats.clone();
        stats.pending_writes = pending.writes;
        stats
    }

    pub fn options(&self) -> &QmdbOptions {
        &self.options
    }

    pub fn iter(&self) -> Result<QmdbIterator> {
        Ok(self.cursor()?.into_iter())
    }

    pub fn iter_opt(&self, read_options: &ReadOptions) -> Result<QmdbIterator> {
        Ok(self.cursor_opt(read_options)?.into_iter())
    }

    pub fn prefix_iter(&self, prefix: &[u8]) -> Result<QmdbIterator> {
        Ok(self.prefix_cursor(prefix)?.into_iter())
    }

    pub fn range_iter(&self, start: &[u8], end: &[u8]) -> Result<QmdbIterator> {
        Ok(self.range_cursor(start, end)?.into_iter())
    }

    pub fn cursor(&self) -> Result<QmdbCursor> {
        self.cursor_opt(&ReadOptions::default())
    }

    pub fn lazy_cursor(&self) -> Result<QmdbLazyCursor> {
        self.lazy_cursor_opt(&ReadOptions::default())
    }

    pub fn lazy_cursor_opt(&self, read_options: &ReadOptions) -> Result<QmdbLazyCursor> {
        let index = self.index.lock().unwrap();
        let vlog = self.vlog.lock().unwrap();
        let mut entries = index.entries();
        entries.sort_by(|(left, _), (right, _)| left.cmp(right));
        entries.retain(|(key, _)| read_options.contains(key));
        Ok(QmdbLazyCursor {
            entries,
            reader: vlog.reader(),
            position: 0,
        })
    }

    pub fn cursor_opt(&self, read_options: &ReadOptions) -> Result<QmdbCursor> {
        Ok(QmdbCursor {
            entries: self.scan_opt(read_options)?,
            position: 0,
        })
    }

    pub fn prefix_cursor(&self, prefix: &[u8]) -> Result<QmdbCursor> {
        Ok(QmdbCursor {
            entries: self.prefix_scan(prefix)?,
            position: 0,
        })
    }

    pub fn range_cursor(&self, start: &[u8], end: &[u8]) -> Result<QmdbCursor> {
        Ok(QmdbCursor {
            entries: self.range_scan(start, end)?,
            position: 0,
        })
    }

    pub fn snapshot(&self, path: impl AsRef<Path>) -> Result<Snapshot> {
        self.flush()?;
        let path = path.as_ref();
        recover_atomic_dir(path)?;
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)?;
        let staging = checkpoint_staging_path(path);
        if staging.exists() {
            std::fs::remove_dir_all(&staging)?;
        }
        std::fs::create_dir_all(&staging)?;

        let index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let entries = collect_entries_locked(&index, &mut vlog)?;
        let entry_count = index.len();
        let merkle_root = build_merkle_from_entries(&entries);
        let mut wal = self.wal.lock().unwrap();
        vlog.sync()?;
        wal.sync()?;

        let value_log_size = vlog.size()?;
        let wal_size = wal.current_position()?.offset;

        let snapshot_value_log = staging.join("value.log");
        let snapshot_wal_log = staging.join("wal.log");
        let snapshot_wal_applied = staging.join("wal.applied");
        let snapshot_meta = staging.join("snapshot.meta");

        std::fs::copy(vlog.path(), &snapshot_value_log)?;
        std::fs::copy(vlog.active_meta_path(), staging.join("value.log.active"))?;
        for segment_path in vlog.segment_paths() {
            let file_name = segment_path
                .file_name()
                .ok_or(QmdbError::Corruption("invalid value log segment path"))?;
            std::fs::copy(&segment_path, staging.join(file_name))?;
        }
        std::fs::copy(wal.log_path(), &snapshot_wal_log)?;
        std::fs::copy(wal.active_meta_path(), staging.join("wal.log.active"))?;
        for segment_path in wal.segment_paths() {
            let file_name = segment_path
                .file_name()
                .ok_or(QmdbError::Corruption("invalid wal segment path"))?;
            std::fs::copy(&segment_path, staging.join(file_name))?;
        }
        std::fs::copy(wal.applied_meta_path(), &snapshot_wal_applied)?;
        let snapshot_meta_content = format!(
            "entries={entry_count}\nmerkle_root={}\nvalue_log_size={value_log_size}\nwal_size={wal_size}\n",
            merkle::to_hex(merkle_root)
        );
        atomic_write(&snapshot_meta, snapshot_meta_content.as_bytes())?;
        atomic_replace_dir(path, &staging)?;

        let mut cache = self.merkle_cache.lock().unwrap();
        cache.root = merkle_root;
        cache.dirty = false;
        self.manifest
            .lock()
            .unwrap()
            .record_snapshot(entry_count, merkle_root)?;
        sync_manifest_segments(&self.manifest, &vlog)?;
        sync_manifest_wal_segments(&self.manifest, &wal)?;

        Ok(Snapshot {
            path: path.to_path_buf(),
            entry_count,
            merkle_root,
            value_log_size,
            wal_size,
        })
    }

    pub fn compact(&self) -> Result<()> {
        self.flush()?;
        let mut index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let mut wal = self.wal.lock().unwrap();

        let entries = collect_entries_locked(&index, &mut vlog)?;
        let merkle_root = build_merkle_from_entries(&entries);
        let rebuilt_index = vlog.rewrite_from_entries(&entries)?;
        *index = rebuilt_index;
        wal.reset()?;

        let mut cache = self.merkle_cache.lock().unwrap();
        cache.root = merkle_root;
        cache.dirty = false;
        self.manifest
            .lock()
            .unwrap()
            .record_compaction(index.len(), merkle_root)?;
        sync_manifest_segments(&self.manifest, &vlog)?;
        sync_manifest_wal_segments(&self.manifest, &wal)?;
        Ok(())
    }

    pub fn checkpoint(&self, path: impl AsRef<Path>) -> Result<Snapshot> {
        self.snapshot(path)
    }

    pub fn flush(&self) -> Result<()> {
        let mut vlog = self.vlog.lock().unwrap();
        let mut wal = self.wal.lock().unwrap();
        flush_pending_sync(&self.pending_sync, &mut wal, &mut vlog)
    }

    fn maybe_auto_compact(&self) -> Result<()> {
        let Some(threshold) = self.options.auto_compact_threshold_bytes else {
            return Ok(());
        };

        let should_compact = {
            let mut vlog = self.vlog.lock().unwrap();
            vlog.size()? >= threshold
        };

        if should_compact {
            self.compact()?;
        }
        Ok(())
    }
}

impl Drop for Qmdb {
    fn drop(&mut self) {
        let _ = self.flush();
        let _ = std::fs::remove_file(&self.lock_path);
    }
}

fn checkpoint_staging_path(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("checkpoint");
    path.with_file_name(format!("{file_name}.staging"))
}

fn apply_record(vlog: &mut ValueLog, index: &mut Index, record: LogRecord) -> Result<()> {
    match record {
        LogRecord::Put(key, value) => {
            let ptr = vlog.append_put(&key, &value)?;
            index.insert(key, ptr);
        }
        LogRecord::Delete(key) => {
            vlog.append_delete(&key)?;
            index.delete(&key);
        }
    }

    Ok(())
}

fn prepare_batch_parallel(batch: WriteBatch) -> Result<Vec<BatchOp>> {
    let ops = batch.into_ops();
    if ops.len() <= 1 {
        return Ok(ops);
    }

    let worker_count = thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
        .min(ops.len());

    if worker_count <= 1 {
        return ops
            .into_iter()
            .map(prepare_op)
            .collect::<Result<Vec<BatchOp>>>();
    }

    let chunk_size = ops.len().div_ceil(worker_count);
    let mut handles = Vec::new();

    for chunk in ops.chunks(chunk_size) {
        let chunk = chunk.to_vec();
        handles.push(thread::spawn(move || {
            chunk
                .into_iter()
                .map(prepare_op)
                .collect::<Result<Vec<BatchOp>>>()
        }));
    }

    let mut prepared = Vec::new();
    for handle in handles {
        let chunk = handle
            .join()
            .map_err(|_| QmdbError::Corruption("parallel batch worker panicked"))??;
        prepared.extend(chunk);
    }
    Ok(prepared)
}

fn prepare_op(op: BatchOp) -> Result<BatchOp> {
    match op {
        BatchOp::Put(key, value) => {
            validate_record_size(&key, &value)?;
            let _leaf_hint = merkle::leaf_hash(&key, &value);
            Ok(BatchOp::Put(key, value))
        }
        BatchOp::Delete(key) => {
            validate_record_size(&key, &[])?;
            Ok(BatchOp::Delete(key))
        }
    }
}

fn validate_record_size(key: &[u8], value: &[u8]) -> Result<()> {
    if key.len() > u32::MAX as usize || value.len() > u32::MAX as usize {
        return Err(QmdbError::Corruption("record too large"));
    }
    Ok(())
}

fn mark_merkle_dirty(cache: &Mutex<MerkleCache>) {
    let mut cache = cache.lock().unwrap();
    cache.dirty = true;
}

fn collect_entries_locked(index: &Index, vlog: &mut ValueLog) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut entries = index.entries();
    entries.sort_by(|(left, _), (right, _)| left.cmp(right));

    let mut materialized = Vec::with_capacity(entries.len());
    for (key, ptr) in entries {
        materialized.push((key, vlog.read_value(ptr)?));
    }
    Ok(materialized)
}

fn build_merkle_from_entries(entries: &[(Vec<u8>, Vec<u8>)]) -> [u8; 32] {
    let leaves = entries
        .iter()
        .map(|(key, value)| merkle::leaf_hash(key, value))
        .collect();
    merkle::build_root(leaves)
}

fn sync_manifest_segments(manifest: &Mutex<Manifest>, vlog: &ValueLog) -> Result<()> {
    manifest.lock().unwrap().sync_value_log_segments(
        vlog.active_segment_id(),
        vlog.archived_segment_ids(),
    )
}

fn sync_manifest_wal_segments(manifest: &Mutex<Manifest>, wal: &Wal) -> Result<()> {
    manifest
        .lock()
        .unwrap()
        .sync_wal_segments(wal.active_segment_id(), wal.archived_segment_ids())
}

fn finish_write_commit(
    pending_sync: &Mutex<PendingSync>,
    wal: &mut Wal,
    vlog: &mut ValueLog,
    wal_offset: WalPosition,
    deferred_sync: bool,
    sync_batch_size: usize,
) -> Result<()> {
    if !deferred_sync {
        wal.mark_applied(wal_offset)?;
        return Ok(());
    }

    let mut pending = pending_sync.lock().unwrap();
    pending.writes = pending.writes.saturating_add(1);
    pending.last_wal_position = Some(wal_offset);
    let should_flush = pending.writes >= sync_batch_size;
    drop(pending);
    if should_flush {
        flush_pending_sync(pending_sync, wal, vlog)?;
    }
    Ok(())
}

fn flush_pending_sync(
    pending_sync: &Mutex<PendingSync>,
    wal: &mut Wal,
    vlog: &mut ValueLog,
) -> Result<()> {
    let mut pending = pending_sync.lock().unwrap();
    let Some(last_position) = pending.last_wal_position else {
        return Ok(());
    };
    let started = std::time::Instant::now();
    let flushed_writes = pending.writes as u64;
    vlog.sync()?;
    wal.sync()?;
    wal.mark_applied(last_position)?;
    let elapsed = started.elapsed();
    pending.stats.flush_count = pending.stats.flush_count.saturating_add(1);
    pending.stats.flushed_writes = pending.stats.flushed_writes.saturating_add(flushed_writes);
    pending.stats.total_flush_time += elapsed;
    pending.stats.last_flush_time = elapsed;
    pending.writes = 0;
    pending.last_wal_position = None;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::Qmdb;
    use crate::batch::WriteBatch;
    use crate::error::QmdbError;
    use crate::merkle;
    use crate::options::QmdbOptions;
    use crate::read_options::ReadOptions;
    use crate::wal::Wal;
    use crate::write_options::WriteOptions;

    fn test_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("qmdb-{name}-{nanos}"))
    }

    #[test]
    fn put_get_delete_roundtrip() {
        let dir = test_dir("roundtrip");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"key1", b"value1").unwrap();
        assert_eq!(db.get(b"key1").unwrap(), b"value1");

        db.delete(b"key1").unwrap();
        assert!(matches!(db.get(b"key1"), Err(QmdbError::NotFound)));

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn batch_write_matches_rocksdb_style_flow() {
        let dir = test_dir("batch");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"key1", b"value1").unwrap();

        let mut batch = WriteBatch::new();
        batch.put(b"k2".to_vec(), b"v2".to_vec());
        batch.delete(b"key1".to_vec());
        batch.put(b"k3".to_vec(), b"v3".to_vec());
        db.write(batch).unwrap();

        assert!(matches!(db.get(b"key1"), Err(QmdbError::NotFound)));
        assert_eq!(db.get(b"k2").unwrap(), b"v2");
        assert_eq!(db.get(b"k3").unwrap(), b"v3");

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reopen_rebuilds_index_from_value_log() {
        let dir = test_dir("reopen");
        {
            let db = Qmdb::open(&dir).unwrap();
            db.put(b"key1", b"value1").unwrap();
            db.put(b"key2", b"value2").unwrap();
        }

        let reopened = Qmdb::open(&dir).unwrap();
        assert_eq!(reopened.get(b"key1").unwrap(), b"value1");
        assert_eq!(reopened.get(b"key2").unwrap(), b"value2");

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn open_replays_unapplied_wal_records() {
        let dir = test_dir("wal-recovery");
        fs::create_dir_all(&dir).unwrap();

        let wal_path = dir.join("wal.log");
        let wal_meta_path = dir.join("wal.applied");
        let mut wal = Wal::open(&wal_path, &wal_meta_path).unwrap();
        wal.append_put(b"recover-key", b"recover-value").unwrap();

        let db = Qmdb::open(&dir).unwrap();
        assert_eq!(db.get(b"recover-key").unwrap(), b"recover-value");

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn merkle_root_is_stable_across_reopen() {
        let dir = test_dir("merkle");
        let initial_root = {
            let db = Qmdb::open(&dir).unwrap();
            db.put(b"a", b"1").unwrap();
            db.put(b"b", b"2").unwrap();
            db.merkle_root().unwrap()
        };

        let reopened = Qmdb::open(&dir).unwrap();
        let reopened_root = reopened.merkle_root().unwrap();
        assert_eq!(initial_root, reopened_root);
        assert_ne!(initial_root, merkle::empty_root());

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn parallel_write_applies_batch() {
        let dir = test_dir("parallel");
        let db = Qmdb::open(&dir).unwrap();

        let mut batch = WriteBatch::new();
        for idx in 0..32 {
            batch.put(
                format!("key-{idx}").into_bytes(),
                format!("value-{idx}").into_bytes(),
            );
        }
        batch.delete(b"key-3".to_vec());

        db.write_parallel(batch).unwrap();
        assert!(matches!(db.get(b"key-3"), Err(QmdbError::NotFound)));
        assert_eq!(db.get(b"key-7").unwrap(), b"value-7");

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn snapshot_exports_recoverable_files() {
        let dir = test_dir("snapshot");
        let snapshot_dir = dir.join("exported");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"key1", b"value1").unwrap();
        db.put(b"key2", b"value2").unwrap();

        let snapshot = db.snapshot(&snapshot_dir).unwrap();
        assert_eq!(snapshot.entry_count, 2);
        assert!(snapshot_dir.join("value.log").exists());
        assert!(snapshot_dir.join("wal.log").exists());
        assert!(snapshot_dir.join("wal.applied").exists());
        assert!(snapshot_dir.join("snapshot.meta").exists());

        let reopened = Qmdb::open(&snapshot_dir).unwrap();
        assert_eq!(reopened.get(b"key1").unwrap(), b"value1");
        assert_eq!(reopened.merkle_root().unwrap(), snapshot.merkle_root);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scan_returns_sorted_live_entries() {
        let dir = test_dir("scan");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"b", b"2").unwrap();
        db.put(b"a", b"1").unwrap();
        db.put(b"c", b"3").unwrap();
        db.delete(b"b").unwrap();

        let entries = db.scan().unwrap();
        assert_eq!(
            entries,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"c".to_vec(), b"3".to_vec())
            ]
        );

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn compact_rewrites_value_log_and_resets_wal() {
        let dir = test_dir("compact");
        {
            let db = Qmdb::open(&dir).unwrap();

            db.put(b"key1", b"value1").unwrap();
            db.put(b"key1", b"value1-new").unwrap();
            db.put(b"key2", b"value2").unwrap();
            db.delete(b"key2").unwrap();

            let before_size = fs::metadata(dir.join("value.log")).unwrap().len();
            db.compact().unwrap();
            let after_size = fs::metadata(dir.join("value.log")).unwrap().len();
            let wal_size = fs::metadata(dir.join("wal.log")).unwrap().len();

            assert!(after_size < before_size);
            assert_eq!(db.get(b"key1").unwrap(), b"value1-new");
            assert!(matches!(db.get(b"key2"), Err(QmdbError::NotFound)));
            assert_eq!(wal_size, 0);
        }

        let reopened = Qmdb::open(&dir).unwrap();
        assert_eq!(reopened.get(b"key1").unwrap(), b"value1-new");
        assert_eq!(reopened.scan().unwrap().len(), 1);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn merkle_cache_updates_after_mutation() {
        let dir = test_dir("merkle-cache");
        let db = Qmdb::open(&dir).unwrap();

        let empty = db.merkle_root().unwrap();
        db.put(b"key1", b"value1").unwrap();
        let after_put = db.merkle_root().unwrap();
        let cached = db.merkle_root().unwrap();
        db.delete(b"key1").unwrap();
        let after_delete = db.merkle_root().unwrap();

        assert_eq!(after_put, cached);
        assert_ne!(empty, after_put);
        assert_eq!(empty, after_delete);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn prefix_and_range_scan_filter_sorted_entries() {
        let dir = test_dir("range-prefix");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"acct:001", b"alice").unwrap();
        db.put(b"acct:002", b"bob").unwrap();
        db.put(b"order:001", b"first").unwrap();
        db.put(b"order:002", b"second").unwrap();

        let prefixed = db.prefix_scan(b"acct:").unwrap();
        assert_eq!(
            prefixed,
            vec![
                (b"acct:001".to_vec(), b"alice".to_vec()),
                (b"acct:002".to_vec(), b"bob".to_vec())
            ]
        );

        let ranged = db.range_scan(b"acct:001", b"order:001").unwrap();
        assert_eq!(
            ranged,
            vec![
                (b"acct:001".to_vec(), b"alice".to_vec()),
                (b"acct:002".to_vec(), b"bob".to_vec())
            ]
        );

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn manifest_persists_engine_stats() {
        let dir = test_dir("manifest");
        let snapshot_dir = dir.join("snap");
        let stats = {
            let db = Qmdb::open(&dir).unwrap();

            db.put(b"k1", b"v1").unwrap();
            db.put(b"k2", b"v2").unwrap();
            db.snapshot(&snapshot_dir).unwrap();
            db.compact().unwrap();

            let stats = db.stats();
            assert_eq!(stats.sequence, 2);
            assert_eq!(stats.entry_count, 2);
            assert_eq!(stats.compaction_count, 1);
            assert_eq!(stats.snapshot_count, 1);
            assert_ne!(stats.last_merkle_root, merkle::empty_root());
            stats
        };

        let reopened = Qmdb::open(&dir).unwrap();
        let reopened_stats = reopened.stats();
        assert_eq!(reopened_stats.sequence, 2);
        assert_eq!(reopened_stats.entry_count, 2);
        assert_eq!(reopened_stats.compaction_count, 1);
        assert_eq!(reopened_stats.snapshot_count, 1);
        assert_eq!(reopened_stats.last_merkle_root, stats.last_merkle_root);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn iterator_variants_return_snapshot_order() {
        let dir = test_dir("iterator");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"a:1", b"one").unwrap();
        db.put(b"a:2", b"two").unwrap();
        db.put(b"b:1", b"three").unwrap();

        let all = db.iter().unwrap().collect::<Vec<_>>();
        let prefixed = db.prefix_iter(b"a:").unwrap().collect::<Vec<_>>();
        let ranged = db.range_iter(b"a:2", b"c").unwrap().collect::<Vec<_>>();

        assert_eq!(
            all,
            vec![
                (b"a:1".to_vec(), b"one".to_vec()),
                (b"a:2".to_vec(), b"two".to_vec()),
                (b"b:1".to_vec(), b"three".to_vec())
            ]
        );
        assert_eq!(
            prefixed,
            vec![
                (b"a:1".to_vec(), b"one".to_vec()),
                (b"a:2".to_vec(), b"two".to_vec())
            ]
        );
        assert_eq!(
            ranged,
            vec![
                (b"a:2".to_vec(), b"two".to_vec()),
                (b"b:1".to_vec(), b"three".to_vec())
            ]
        );

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn options_control_auto_compaction_and_sync_policy() {
        let dir = test_dir("options");
        let options = QmdbOptions {
            wal_sync: false,
            value_log_sync: false,
            auto_compact_threshold_bytes: Some(1),
            ..QmdbOptions::default()
        };
        let db = Qmdb::open_with_options(&dir, options.clone()).unwrap();

        db.put(b"key1", b"value1").unwrap();
        db.put(b"key1", b"value1-new").unwrap();

        assert_eq!(db.get(b"key1").unwrap(), b"value1-new");
        assert_eq!(db.options().wal_sync, options.wal_sync);
        assert_eq!(db.options().value_log_sync, options.value_log_sync);
        assert_eq!(fs::metadata(dir.join("wal.log")).unwrap().len(), 0);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn open_with_options_respects_create_if_missing() {
        let dir = test_dir("missing");
        let options = QmdbOptions {
            create_if_missing: false,
            ..QmdbOptions::default()
        };

        let err = match Qmdb::open_with_options(&dir, options) {
            Ok(_) => panic!("expected missing directory error"),
            Err(err) => err,
        };
        assert!(matches!(err, QmdbError::Io(_)));
    }

    #[test]
    fn read_options_bound_get_scan_and_iter() {
        let dir = test_dir("read-options");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"a1", b"v1").unwrap();
        db.put(b"b1", b"v2").unwrap();
        db.put(b"c1", b"v3").unwrap();

        let opts = ReadOptions::new()
            .with_lower_bound(b"b0".to_vec())
            .with_upper_bound(b"c0".to_vec());

        assert!(matches!(db.get_opt(b"a1", &opts), Err(QmdbError::NotFound)));
        assert_eq!(db.get_opt(b"b1", &opts).unwrap(), b"v2");
        assert_eq!(db.scan_opt(&opts).unwrap(), vec![(b"b1".to_vec(), b"v2".to_vec())]);
        assert_eq!(db.iter_opt(&opts).unwrap().collect::<Vec<_>>(), vec![(b"b1".to_vec(), b"v2".to_vec())]);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn write_options_override_default_sync_policy() {
        let dir = test_dir("write-options");
        let options = QmdbOptions {
            wal_sync: true,
            value_log_sync: true,
            auto_compact_threshold_bytes: None,
            ..QmdbOptions::default()
        };
        let db = Qmdb::open_with_options(&dir, options).unwrap();

        db.put_opt(
            b"key1",
            b"value1",
            WriteOptions::new().sync_wal(false).sync_value_log(false),
        )
        .unwrap();

        let mut batch = WriteBatch::new();
        batch.put(b"key2".to_vec(), b"value2".to_vec());
        batch.delete(b"key1".to_vec());
        db.write_parallel_opt(
            batch,
            WriteOptions::new().sync_wal(false).sync_value_log(false),
        )
        .unwrap();

        assert!(matches!(db.get(b"key1"), Err(QmdbError::NotFound)));
        assert_eq!(db.get(b"key2").unwrap(), b"value2");

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cursor_supports_seek_and_step() {
        let dir = test_dir("cursor");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"a1", b"v1").unwrap();
        db.put(b"b1", b"v2").unwrap();
        db.put(b"c1", b"v3").unwrap();

        let mut cursor = db.cursor().unwrap();
        assert!(cursor.valid());
        assert_eq!(cursor.key(), Some(&b"a1"[..]));
        assert_eq!(cursor.value(), Some(&b"v1"[..]));

        cursor.seek(b"b0");
        assert_eq!(cursor.key(), Some(&b"b1"[..]));
        assert_eq!(cursor.value(), Some(&b"v2"[..]));

        cursor.next();
        assert_eq!(cursor.key(), Some(&b"c1"[..]));
        cursor.next();
        assert!(!cursor.valid());

        cursor.seek_to_first();
        assert_eq!(cursor.key(), Some(&b"a1"[..]));

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn bounded_cursor_respects_read_options() {
        let dir = test_dir("bounded-cursor");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"acct:1", b"alice").unwrap();
        db.put(b"acct:2", b"bob").unwrap();
        db.put(b"order:1", b"first").unwrap();

        let options = ReadOptions::new()
            .with_lower_bound(b"acct:2".to_vec())
            .with_upper_bound(b"order:0".to_vec());
        let mut cursor = db.cursor_opt(&options).unwrap();
        assert_eq!(cursor.key(), Some(&b"acct:2"[..]));
        cursor.seek(b"order:0");
        assert!(!cursor.valid());

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn checkpoint_exports_recoverable_state() {
        let dir = test_dir("checkpoint");
        let checkpoint_dir = dir.join("checkpoint-out");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"k1", b"v1").unwrap();
        db.put(b"k2", b"v2").unwrap();

        let checkpoint = db.checkpoint(&checkpoint_dir).unwrap();
        assert_eq!(checkpoint.entry_count, 2);

        let reopened = Qmdb::open(&checkpoint_dir).unwrap();
        assert_eq!(reopened.get(b"k1").unwrap(), b"v1");
        assert_eq!(reopened.get(b"k2").unwrap(), b"v2");

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn value_log_rotates_segments_and_recovers() {
        let dir = test_dir("segments");
        let options = QmdbOptions {
            value_log_segment_size_bytes: Some(1),
            auto_compact_threshold_bytes: None,
            ..QmdbOptions::default()
        };
        {
            let db = Qmdb::open_with_options(&dir, options).unwrap();

            db.put(b"k1", b"value1").unwrap();
            db.put(b"k2", b"value2").unwrap();
            db.put(b"k3", b"value3").unwrap();

            let segment_files = fs::read_dir(&dir)
                .unwrap()
                .filter_map(|entry| entry.ok())
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with("value.log.")
                        && entry.file_name().to_string_lossy().ends_with(".seg")
                })
                .count();
            assert!(segment_files >= 1);
            assert_eq!(db.get(b"k1").unwrap(), b"value1");
            assert_eq!(db.get(b"k3").unwrap(), b"value3");
        }

        let reopened = Qmdb::open(&dir).unwrap();
        assert_eq!(reopened.get(b"k1").unwrap(), b"value1");
        assert_eq!(reopened.get(b"k2").unwrap(), b"value2");
        assert_eq!(reopened.get(b"k3").unwrap(), b"value3");

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn manifest_tracks_value_log_segments() {
        let dir = test_dir("manifest-segments");
        let options = QmdbOptions {
            value_log_segment_size_bytes: Some(1),
            ..QmdbOptions::default()
        };
        let stats = {
            let db = Qmdb::open_with_options(&dir, options).unwrap();

            db.put(b"k1", b"value1").unwrap();
            db.put(b"k2", b"value2").unwrap();

            let stats = db.stats();
            assert!(stats.active_value_log_segment >= 2);
            assert!(!stats.archived_value_log_segments.is_empty());
            stats
        };

        let reopened = Qmdb::open(&dir).unwrap();
        let reopened_stats = reopened.stats();
        assert_eq!(reopened_stats.active_value_log_segment, stats.active_value_log_segment);
        assert_eq!(
            reopened_stats.archived_value_log_segments,
            stats.archived_value_log_segments
        );

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn lazy_cursor_reads_values_on_demand() {
        let dir = test_dir("lazy-cursor");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"a1", b"v1").unwrap();
        db.put(b"b1", b"v2").unwrap();
        db.put(b"c1", b"v3").unwrap();

        let mut cursor = db.lazy_cursor_opt(
            &ReadOptions::new()
                .with_lower_bound(b"b0".to_vec())
                .with_upper_bound(b"z".to_vec()),
        )
        .unwrap();
        assert_eq!(cursor.key(), Some(&b"b1"[..]));
        assert_eq!(cursor.value().unwrap(), Some(b"v2".to_vec()));
        cursor.seek(b"c1");
        assert_eq!(cursor.key(), Some(&b"c1"[..]));
        assert_eq!(cursor.value().unwrap(), Some(b"v3".to_vec()));
        cursor.next();
        assert!(!cursor.valid());
        assert_eq!(cursor.value().unwrap(), None);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn blockchain_options_presets_are_sane() {
        let fast = QmdbOptions::for_high_throughput_blockchain();
        assert!(!fast.wal_sync);
        assert!(!fast.value_log_sync);
        assert_eq!(fast.sync_batch_size, 1);
        assert_eq!(fast.auto_compact_threshold_bytes, Some(64 * 1024 * 1024));
        assert_eq!(fast.value_log_segment_size_bytes, Some(8 * 1024 * 1024));

        let durable = QmdbOptions::for_durable_blockchain();
        assert!(durable.wal_sync);
        assert!(durable.value_log_sync);
        assert_eq!(durable.sync_batch_size, 1);
        assert_eq!(durable.auto_compact_threshold_bytes, Some(64 * 1024 * 1024));
        assert_eq!(durable.value_log_segment_size_bytes, Some(8 * 1024 * 1024));

        let grouped = QmdbOptions::for_group_commit_blockchain();
        assert!(grouped.wal_sync);
        assert!(grouped.value_log_sync);
        assert_eq!(grouped.sync_batch_size, 16);
    }

    #[test]
    fn open_rejects_second_live_instance_for_same_directory() {
        let dir = test_dir("lock");
        let _db = Qmdb::open(&dir).unwrap();

        let err = match Qmdb::open(&dir) {
            Ok(_) => panic!("expected second open to fail"),
            Err(err) => err,
        };
        assert!(matches!(err, QmdbError::Corruption("database directory is already locked")));

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn health_check_reports_live_engine_state() {
        let dir = test_dir("health");
        let db = Qmdb::open(&dir).unwrap();
        db.put(b"acct:alice", b"100").unwrap();
        db.put(b"acct:bob", b"50").unwrap();

        let report = db.health_check().unwrap();
        assert!(report.writable);
        assert_eq!(report.entry_count, 2);
        assert_ne!(report.merkle_root, merkle::empty_root());
        assert!(report.active_value_log_segment >= 1);
        assert!(report.active_wal_segment >= 1);

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn open_detects_corrupted_value_log_checksum() {
        let dir = test_dir("corrupt-vlog");
        {
            let db = Qmdb::open(&dir).unwrap();
            db.put(b"acct:alice", b"100").unwrap();
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.join("value.log"))
            .unwrap();
        file.seek(SeekFrom::End(-1)).unwrap();
        file.write_all(&[b'9']).unwrap();
        file.flush().unwrap();

        let err = match Qmdb::open(&dir) {
            Ok(_) => panic!("expected checksum mismatch"),
            Err(err) => err,
        };
        assert!(matches!(err, QmdbError::Corruption("value log checksum mismatch")));

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn open_detects_corrupted_wal_checksum() {
        let dir = test_dir("corrupt-wal");
        fs::create_dir_all(&dir).unwrap();

        let wal_path = dir.join("wal.log");
        let wal_meta_path = dir.join("wal.applied");
        let mut wal = Wal::open(&wal_path, &wal_meta_path).unwrap();
        wal.append_put(b"recover-key", b"recover-value").unwrap();
        drop(wal);

        let mut file = OpenOptions::new().read(true).write(true).open(&wal_path).unwrap();
        file.seek(SeekFrom::End(-1)).unwrap();
        file.write_all(&[b'!']).unwrap();
        file.flush().unwrap();

        let err = match Qmdb::open(&dir) {
            Ok(_) => panic!("expected wal checksum mismatch"),
            Err(err) => err,
        };
        assert!(matches!(err, QmdbError::Corruption("wal record checksum mismatch")));

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn open_recovers_from_truncated_value_log_tail() {
        let dir = test_dir("truncated-vlog");
        {
            let db = Qmdb::open(&dir).unwrap();
            db.put(b"acct:alice", b"100").unwrap();
        }

        let mut file = OpenOptions::new()
            .append(true)
            .open(dir.join("value.log"))
            .unwrap();
        file.write_all(&[1, 2, 3, 4, 5, 6]).unwrap();
        file.flush().unwrap();

        let reopened = Qmdb::open(&dir).unwrap();
        assert_eq!(reopened.get(b"acct:alice").unwrap(), b"100");

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn open_recovers_from_truncated_wal_tail() {
        let dir = test_dir("truncated-wal");
        fs::create_dir_all(&dir).unwrap();

        let wal_path = dir.join("wal.log");
        let wal_meta_path = dir.join("wal.applied");
        let mut wal = Wal::open(&wal_path, &wal_meta_path).unwrap();
        wal.append_put(b"recover-key", b"recover-value").unwrap();
        drop(wal);

        let mut file = OpenOptions::new().append(true).open(&wal_path).unwrap();
        file.write_all(&[9, 8, 7, 6, 5]).unwrap();
        file.flush().unwrap();

        let reopened = Qmdb::open(&dir).unwrap();
        assert_eq!(reopened.get(b"recover-key").unwrap(), b"recover-value");

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn checkpoint_replaces_existing_directory_atomically() {
        let dir = test_dir("checkpoint-replace");
        let checkpoint_dir = dir.join("checkpoint");
        let db = Qmdb::open(&dir).unwrap();

        db.put(b"acct:alice", b"100").unwrap();
        db.checkpoint(&checkpoint_dir).unwrap();

        db.put(b"acct:alice", b"120").unwrap();
        db.put(b"acct:bob", b"50").unwrap();
        db.checkpoint(&checkpoint_dir).unwrap();

        let reopened = Qmdb::open(&checkpoint_dir).unwrap();
        assert_eq!(reopened.get(b"acct:alice").unwrap(), b"120");
        assert_eq!(reopened.get(b"acct:bob").unwrap(), b"50");
        assert!(!checkpoint_dir.with_file_name("checkpoint.staging").exists());
        assert!(!checkpoint_dir.with_file_name("checkpoint.bak").exists());

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn crash_matrix_reopen_preserves_state_across_write_paths() {
        let dir = test_dir("crash-matrix");
        let checkpoint_dir = dir.join("checkpoint");
        let expected_root = {
            let db = Qmdb::open(&dir).unwrap();
            db.put(b"acct:alice", b"100").unwrap();

            let reopened = Qmdb::open(&dir).err();
            assert!(reopened.is_some());
            drop(db);

            let db = Qmdb::open(&dir).unwrap();
            let mut batch = WriteBatch::new();
            batch.put(b"acct:bob".to_vec(), b"50".to_vec());
            batch.put(b"acct:carol".to_vec(), b"25".to_vec());
            db.write(batch).unwrap();
            db.compact().unwrap();
            db.checkpoint(&checkpoint_dir).unwrap();
            db.merkle_root().unwrap()
        };

        let reopened = Qmdb::open(&dir).unwrap();
        assert_eq!(reopened.get(b"acct:alice").unwrap(), b"100");
        assert_eq!(reopened.get(b"acct:bob").unwrap(), b"50");
        assert_eq!(reopened.get(b"acct:carol").unwrap(), b"25");
        assert_eq!(reopened.merkle_root().unwrap(), expected_root);

        let checkpoint = Qmdb::open(&checkpoint_dir).unwrap();
        assert_eq!(checkpoint.merkle_root().unwrap(), expected_root);
        assert_eq!(checkpoint.get(b"acct:alice").unwrap(), b"100");
        assert_eq!(checkpoint.get(b"acct:bob").unwrap(), b"50");
        assert_eq!(checkpoint.get(b"acct:carol").unwrap(), b"25");

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn group_commit_defers_applied_position_until_threshold() {
        let dir = test_dir("group-commit-threshold");
        let db = Qmdb::open_with_options(
            &dir,
            QmdbOptions {
                sync_batch_size: 2,
                ..QmdbOptions::for_durable_blockchain()
            },
        )
        .unwrap();

        db.put(b"k1", b"v1").unwrap();
        assert_eq!(
            fs::read_to_string(dir.join("wal.applied")).unwrap_or_default(),
            "1:0"
        );

        db.put(b"k2", b"v2").unwrap();
        assert_ne!(
            fs::read_to_string(dir.join("wal.applied")).unwrap_or_default(),
            "1:0"
        );

        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn explicit_flush_advances_group_commit_recovery_point() {
        let dir = test_dir("group-commit-flush");
        let db = Qmdb::open_with_options(
            &dir,
            QmdbOptions {
                sync_batch_size: 8,
                ..QmdbOptions::for_durable_blockchain()
            },
        )
        .unwrap();

        db.put(b"k1", b"v1").unwrap();
        assert_eq!(
            fs::read_to_string(dir.join("wal.applied")).unwrap_or_default(),
            "1:0"
        );

        db.flush().unwrap();
        assert_ne!(
            fs::read_to_string(dir.join("wal.applied")).unwrap_or_default(),
            "1:0"
        );
        let stats = db.sync_stats();
        assert_eq!(stats.flush_count, 1);
        assert_eq!(stats.flushed_writes, 1);
        assert_eq!(stats.pending_writes, 0);
        assert!(stats.last_flush_time.as_nanos() > 0);

        fs::remove_dir_all(dir).ok();
    }
}
