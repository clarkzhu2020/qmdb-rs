use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::thread;

use crate::batch::{BatchOp, WriteBatch};
use crate::error::{QmdbError, Result};
use crate::fs_util::{atomic_replace_dir, atomic_write, link_or_copy_file, recover_atomic_dir};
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
    bucket_roots: Vec<[u8; 32]>,
    buckets: Vec<BTreeMap<Vec<u8>, [u8; 32]>>,
}

#[derive(Debug, Clone, Default)]
struct PendingSync {
    writes: usize,
    last_wal_position: Option<WalPosition>,
    stats: SyncStats,
}

#[derive(Debug, Clone, Default)]
struct MemTable {
    entries: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    estimated_bytes: usize,
    write_count: usize,
    last_wal_position: Option<WalPosition>,
}

struct FlushPlan {
    ops: Vec<BatchOp>,
    flushed_writes: usize,
    last_wal_position: Option<WalPosition>,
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
    entries: Vec<(Vec<u8>, Option<crate::index::ValuePtr>)>,
    overlay_values: HashMap<Vec<u8>, Vec<u8>>,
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
        let Some((key, ptr)) = self.entries.get(self.position) else {
            return Ok(None);
        };
        if let Some(value) = self.overlay_values.get(key) {
            return Ok(Some(value.clone()));
        }
        let Some(ptr) = ptr else {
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
    memtable: Mutex<MemTable>,
    immutable_memtables: Mutex<Vec<MemTable>>,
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
        let index = vlog.rebuild_index()?;
        let mut wal = Wal::open(wal_path, wal_meta_path)?;
        let mut manifest = Manifest::open(manifest_path)?;

        let mut memtable = MemTable::default();
        let mut recovered_updates = Vec::new();
        for record in wal.unapplied_records()? {
            apply_record_to_memtable(&mut memtable, record.clone());
            recovered_updates.push(record);
        }
        manifest.set_recovered_state(index.len());
        manifest.set_value_log_segments(vlog.active_segment_id(), vlog.archived_segment_ids());
        manifest.set_wal_segments(wal.active_segment_id(), wal.archived_segment_ids());
        manifest.persist_now()?;
        let mut merkle_cache = load_merkle_cache(&index, &mut vlog)?;
        if !recovered_updates.is_empty() {
            let mut merkle_updates = Vec::new();
            for record in recovered_updates {
                match record {
                    LogRecord::Put(key, value) => {
                        merkle_updates.push((key.clone(), Some(merkle::leaf_hash(&key, &value))));
                    }
                    LogRecord::Delete(key) => {
                        merkle_updates.push((key, None));
                    }
                }
            }
            apply_merkle_cache_updates_in_place(&mut merkle_cache, merkle_updates);
            memtable.last_wal_position = Some(wal.current_position()?);
        }

        Ok(Self {
            options,
            lock_path,
            _lock_file: lock_file,
            index: Mutex::new(index),
            vlog: Mutex::new(vlog),
            wal: Mutex::new(wal),
            manifest: Mutex::new(manifest),
            merkle_cache: Mutex::new(merkle_cache),
            memtable: Mutex::new(memtable),
            immutable_memtables: Mutex::new(Vec::new()),
            pending_sync: Mutex::new(PendingSync::default()),
        })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_opt(key, value, WriteOptions::default())
    }

    pub fn put_opt(&self, key: &[u8], value: &[u8], write_options: WriteOptions) -> Result<()> {
        let should_flush;
        {
            let mut wal = self.wal.lock().unwrap();
            let mut memtable = self.memtable.lock().unwrap();
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
            let wal_offset = wal.append_put_with_sync(key, value, sync_wal)?;
            apply_record_to_memtable(&mut memtable, LogRecord::Put(key.to_vec(), value.to_vec()));
            memtable.last_wal_position = Some(wal_offset);
            update_merkle_cache_put(&self.merkle_cache, key, value);
            let visible_len = visible_entry_count(&self.index.lock().unwrap(), &memtable);
            let mut manifest = self.manifest.lock().unwrap();
            manifest.set_write_stats(visible_len);
            manifest.set_wal_segments(wal.active_segment_id(), wal.archived_segment_ids());
            if self.options.persist_manifest_on_write {
                manifest.persist_now()?;
            }
            let mut pending = self.pending_sync.lock().unwrap();
            pending.writes = pending.writes.saturating_add(1);
            pending.last_wal_position = Some(wal_offset);
            should_flush = should_flush_memtable(&self.options, &memtable)
                || should_flush_sync_batch(sync_wal, sync_value_log, sync_batch_size, pending.writes);
        }
        if should_flush {
            if self.options.memtable_pipeline {
                self.rotate_memtable_if_needed()?;
            } else {
                self.flush()?;
            }
        }
        self.maybe_auto_compact()?;
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.get_opt(key, &ReadOptions::default())
    }

    pub fn multi_get(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        let memtable = self.memtable.lock().unwrap();
        let immutable = self.immutable_memtables.lock().unwrap();
        let index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let mut values = Vec::with_capacity(keys.len());
        for key in keys {
            match memtable.entries.get(key.as_slice()) {
                Some(Some(value)) => values.push(Some(value.clone())),
                Some(None) => values.push(None),
                None => {
                    if let Some(value) = find_in_immutable_memtables(&immutable, key) {
                        values.push(value);
                    } else {
                        match index.get(key) {
                            Some(ptr) => values.push(Some(vlog.read_value(ptr)?)),
                            None => values.push(None),
                        }
                    }
                }
            }
        }
        Ok(values)
    }

    pub fn get_opt(&self, key: &[u8], read_options: &ReadOptions) -> Result<Vec<u8>> {
        if !read_options.contains(key) {
            return Err(QmdbError::NotFound);
        }
        let memtable = self.memtable.lock().unwrap();
        if let Some(value) = memtable.entries.get(key) {
            return match value {
                Some(value) => Ok(value.clone()),
                None => Err(QmdbError::NotFound),
            };
        }
        drop(memtable);
        let immutable = self.immutable_memtables.lock().unwrap();
        if let Some(value) = find_in_immutable_memtables(&immutable, key) {
            return value.ok_or(QmdbError::NotFound);
        }
        drop(immutable);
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
        let should_flush;
        {
            let mut wal = self.wal.lock().unwrap();
            let mut memtable = self.memtable.lock().unwrap();
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
            let wal_offset = wal.append_delete_with_sync(key, sync_wal)?;
            apply_record_to_memtable(&mut memtable, LogRecord::Delete(key.to_vec()));
            memtable.last_wal_position = Some(wal_offset);
            update_merkle_cache_delete(&self.merkle_cache, key);
            let visible_len = visible_entry_count(&self.index.lock().unwrap(), &memtable);
            let mut manifest = self.manifest.lock().unwrap();
            manifest.set_write_stats(visible_len);
            manifest.set_wal_segments(wal.active_segment_id(), wal.archived_segment_ids());
            if self.options.persist_manifest_on_write {
                manifest.persist_now()?;
            }
            let mut pending = self.pending_sync.lock().unwrap();
            pending.writes = pending.writes.saturating_add(1);
            pending.last_wal_position = Some(wal_offset);
            should_flush = should_flush_memtable(&self.options, &memtable)
                || should_flush_sync_batch(sync_wal, sync_value_log, sync_batch_size, pending.writes);
        }
        if should_flush {
            if self.options.memtable_pipeline {
                self.rotate_memtable_if_needed()?;
            } else {
                self.flush()?;
            }
        }
        self.maybe_auto_compact()?;
        Ok(())
    }

    pub fn write(&self, batch: WriteBatch) -> Result<()> {
        self.write_opt(batch, WriteOptions::default())
    }

    pub fn write_opt(&self, batch: WriteBatch, write_options: WriteOptions) -> Result<()> {
        let ops = batch.into_ops();
        if ops.is_empty() {
            return Ok(());
        }
        let should_flush;
        {
            let mut wal = self.wal.lock().unwrap();
            let mut memtable = self.memtable.lock().unwrap();
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
            let last_offset = wal.append_batch_with_sync(&ops, sync_wal)?;
            let mut merkle_updates = Vec::with_capacity(ops.len());

            for op in &ops {
                match op {
                    BatchOp::Put(key, value) => {
                        apply_record_to_memtable(
                            &mut memtable,
                            LogRecord::Put(key.clone(), value.clone()),
                        );
                        merkle_updates.push((key.clone(), Some(merkle::leaf_hash(key, value))));
                    }
                    BatchOp::Delete(key) => {
                        apply_record_to_memtable(&mut memtable, LogRecord::Delete(key.clone()));
                        merkle_updates.push((key.clone(), None));
                    }
                }
            }
            memtable.last_wal_position = Some(last_offset);
            apply_merkle_cache_updates(&self.merkle_cache, merkle_updates);
            let visible_len = visible_entry_count(&self.index.lock().unwrap(), &memtable);
            let mut manifest = self.manifest.lock().unwrap();
            manifest.set_write_stats(visible_len);
            manifest.set_wal_segments(wal.active_segment_id(), wal.archived_segment_ids());
            if self.options.persist_manifest_on_write {
                manifest.persist_now()?;
            }
            let mut pending = self.pending_sync.lock().unwrap();
            pending.writes = pending.writes.saturating_add(ops.len());
            pending.last_wal_position = Some(last_offset);
            should_flush = should_flush_memtable(&self.options, &memtable)
                || should_flush_sync_batch(sync_wal, sync_value_log, sync_batch_size, pending.writes);
        }
        if should_flush {
            if self.options.memtable_pipeline {
                self.rotate_memtable_if_needed()?;
            } else {
                self.flush()?;
            }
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
        if prepared.is_empty() {
            return Ok(());
        }

        let should_flush;
        {
            let mut wal = self.wal.lock().unwrap();
            let mut memtable = self.memtable.lock().unwrap();
            let sync_wal = write_options.sync_wal.unwrap_or(self.options.wal_sync);
            let sync_value_log = write_options
                .sync_value_log
                .unwrap_or(self.options.value_log_sync);
            let sync_batch_size =
                write_options.sync_batch_size.unwrap_or(self.options.sync_batch_size).max(1);
            wal.maybe_rotate(self.options.wal_segment_size_bytes)?;
            let last_offset = wal.append_batch_with_sync(&prepared, sync_wal)?;
            let mut merkle_updates = Vec::with_capacity(prepared.len());

            for op in &prepared {
                match op {
                    BatchOp::Put(key, value) => {
                        apply_record_to_memtable(
                            &mut memtable,
                            LogRecord::Put(key.clone(), value.clone()),
                        );
                        merkle_updates.push((key.clone(), Some(merkle::leaf_hash(key, value))));
                    }
                    BatchOp::Delete(key) => {
                        apply_record_to_memtable(&mut memtable, LogRecord::Delete(key.clone()));
                        merkle_updates.push((key.clone(), None));
                    }
                }
            }
            memtable.last_wal_position = Some(last_offset);
            apply_merkle_cache_updates(&self.merkle_cache, merkle_updates);
            let visible_len = visible_entry_count(&self.index.lock().unwrap(), &memtable);
            let mut manifest = self.manifest.lock().unwrap();
            manifest.set_write_stats(visible_len);
            manifest.set_wal_segments(wal.active_segment_id(), wal.archived_segment_ids());
            if self.options.persist_manifest_on_write {
                manifest.persist_now()?;
            }
            let mut pending = self.pending_sync.lock().unwrap();
            pending.writes = pending.writes.saturating_add(prepared.len());
            pending.last_wal_position = Some(last_offset);
            should_flush = should_flush_memtable(&self.options, &memtable)
                || should_flush_sync_batch(sync_wal, sync_value_log, sync_batch_size, pending.writes);
        }
        if should_flush {
            if self.options.memtable_pipeline {
                self.rotate_memtable_if_needed()?;
            } else {
                self.flush()?;
            }
        }
        self.maybe_auto_compact()?;
        Ok(())
    }

    pub fn merkle_root(&self) -> Result<[u8; 32]> {
        let root = self.merkle_cache.lock().unwrap().root;
        self.manifest.lock().unwrap().set_merkle_root(root)?;
        Ok(root)
    }

    pub fn preview_merkle_root(
        &self,
        updates: &[(Vec<u8>, Option<Vec<u8>>)],
    ) -> Result<[u8; 32]> {
        let cache = self.merkle_cache.lock().unwrap();
        let mut bucket_roots = cache.bucket_roots.clone();
        let mut bucket_copies: HashMap<usize, BTreeMap<Vec<u8>, [u8; 32]>> = HashMap::new();

        for (key, value) in updates {
            let bucket = bucket_index(key);
            let bucket_map = bucket_copies
                .entry(bucket)
                .or_insert_with(|| cache.buckets[bucket].clone());
            match value {
                Some(value) => {
                    bucket_map.insert(key.clone(), merkle::leaf_hash(key, value));
                }
                None => {
                    bucket_map.remove(key);
                }
            }
        }

        for (bucket, bucket_map) in bucket_copies {
            bucket_roots[bucket] = build_bucket_root(&bucket_map);
        }

        Ok(build_global_root(&bucket_roots))
    }

    pub fn scan(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scan_opt(&ReadOptions::default())
    }

    pub fn scan_opt(&self, read_options: &ReadOptions) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let memtable = self.memtable.lock().unwrap();
        let immutable = self.immutable_memtables.lock().unwrap();
        let index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let entries =
            collect_entries_with_memtables_locked(&index, &memtable, &immutable, &mut vlog)?;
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

    pub fn prefix_keys(&self, prefix: &[u8]) -> Result<Vec<Vec<u8>>> {
        let memtable = self.memtable.lock().unwrap();
        let immutable = self.immutable_memtables.lock().unwrap();
        let index = self.index.lock().unwrap();
        let mut keys: HashSet<Vec<u8>> = index
            .entries()
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| key.starts_with(prefix))
            .collect();
        apply_memtable_keys_overlay(&mut keys, &immutable, prefix);
        for (key, value) in &memtable.entries {
            if key.starts_with(prefix) {
                match value {
                    Some(_) => {
                        keys.insert(key.clone());
                    }
                    None => {
                        keys.remove(key);
                    }
                }
            }
        }
        let mut keys: Vec<Vec<u8>> = keys.into_iter().collect();
        keys.sort();
        Ok(keys)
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
        let memtable = self.memtable.lock().unwrap();
        let immutable = self.immutable_memtables.lock().unwrap();
        let vlog = self.vlog.lock().unwrap();
        let mut overlay_values = HashMap::new();
        let mut entries: Vec<(Vec<u8>, Option<crate::index::ValuePtr>)> = index
            .entries()
            .into_iter()
            .filter(|(key, _)| !memtable.entries.contains_key(key) && !exists_in_immutable_memtables(&immutable, key))
            .map(|(key, ptr)| (key, Some(ptr)))
            .collect();
        for table in immutable.iter() {
            for (key, value) in &table.entries {
                match value {
                    Some(value) => {
                        overlay_values.insert(key.clone(), value.clone());
                    }
                    None => {
                        overlay_values.remove(key);
                    }
                }
            }
        }
        for (key, value) in &memtable.entries {
            if let Some(value) = value {
                overlay_values.insert(key.clone(), value.clone());
                entries.push((key.clone(), None));
            } else {
                overlay_values.remove(key);
            }
        }
        for key in overlay_values.keys() {
            entries.push((key.clone(), None));
        }
        entries.sort_by(|(left, _), (right, _)| left.cmp(right));
        entries.dedup_by(|left, right| left.0 == right.0);
        entries.retain(|(key, _)| read_options.contains(key));
        Ok(QmdbLazyCursor {
            entries,
            overlay_values,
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

        let merkle_root = self.merkle_root()?;
        let index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let entry_count = index.len();
        let mut wal = self.wal.lock().unwrap();
        vlog.sync()?;
        wal.sync()?;

        let value_log_size = vlog.size()?;
        let wal_size = wal.current_position()?.offset;

        let snapshot_value_log = staging.join("value.log");
        let snapshot_wal_log = staging.join("wal.log");
        let snapshot_wal_applied = staging.join("wal.applied");
        let snapshot_meta = staging.join("snapshot.meta");

        link_or_copy_file(vlog.path(), &snapshot_value_log)?;
        link_or_copy_file(vlog.active_meta_path(), &staging.join("value.log.active"))?;
        for segment_path in vlog.segment_paths() {
            let file_name = segment_path
                .file_name()
                .ok_or(QmdbError::Corruption("invalid value log segment path"))?;
            link_or_copy_file(&segment_path, &staging.join(file_name))?;
        }
        link_or_copy_file(wal.log_path(), &snapshot_wal_log)?;
        link_or_copy_file(wal.active_meta_path(), &staging.join("wal.log.active"))?;
        for segment_path in wal.segment_paths() {
            let file_name = segment_path
                .file_name()
                .ok_or(QmdbError::Corruption("invalid wal segment path"))?;
            link_or_copy_file(&segment_path, &staging.join(file_name))?;
        }
        link_or_copy_file(wal.applied_meta_path(), &snapshot_wal_applied)?;
        let snapshot_meta_content = format!(
            "entries={entry_count}\nmerkle_root={}\nvalue_log_size={value_log_size}\nwal_size={wal_size}\n",
            merkle::to_hex(merkle_root)
        );
        atomic_write(&snapshot_meta, snapshot_meta_content.as_bytes())?;
        atomic_replace_dir(path, &staging)?;

        let mut cache = self.merkle_cache.lock().unwrap();
        cache.root = merkle_root;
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
        let merkle_root = self.merkle_root()?;
        let mut index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let mut wal = self.wal.lock().unwrap();

        let entries = collect_entries_locked(&index, &mut vlog)?;
        let rebuilt_index = vlog.rewrite_from_entries(&entries)?;
        *index = rebuilt_index;
        wal.reset()?;

        let mut cache = self.merkle_cache.lock().unwrap();
        cache.root = merkle_root;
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
        self.flush_internal(true).map(|_| ())
    }

    pub fn background_flush_step(&self) -> Result<bool> {
        self.flush_internal(true)
    }

    pub fn flush_immutable(&self) -> Result<bool> {
        self.flush_internal(false)
    }

    fn flush_internal(&self, include_active: bool) -> Result<bool> {
        let mut memtable = self.memtable.lock().unwrap();
        let mut immutable = self.immutable_memtables.lock().unwrap();
        if (!include_active || memtable.entries.is_empty()) && immutable.is_empty() {
            return Ok(false);
        }
        if include_active && !memtable.entries.is_empty() {
            immutable.push(std::mem::take(&mut *memtable));
        }
        let mut index = self.index.lock().unwrap();
        let mut vlog = self.vlog.lock().unwrap();
        let mut wal = self.wal.lock().unwrap();
        let tables = std::mem::take(&mut *immutable);
        let flush_plan = merge_memtables_for_flush(tables);
        if !flush_plan.ops.is_empty() {
            vlog.maybe_rotate(self.options.value_log_segment_size_bytes)?;
            let pointers = vlog.append_batch_with_sync(&flush_plan.ops, self.options.value_log_sync)?;
            for (op, ptr) in flush_plan.ops.iter().zip(pointers) {
                match (op, ptr) {
                    (BatchOp::Put(key, _), Some(ptr)) => {
                        index.insert(key.clone(), ptr);
                    }
                    (BatchOp::Delete(key), None) => {
                        index.delete(key);
                    }
                    _ => return Err(QmdbError::Corruption("memtable flush pointer mismatch")),
                }
            }
        }
        if let Some(last_position) = flush_plan.last_wal_position {
            wal.mark_applied(last_position)?;
        }
        let started = std::time::Instant::now();
        wal.sync()?;
        let elapsed = started.elapsed();
        let visible_len = visible_entry_count_with_queues(&index, &memtable, &immutable);
        let mut manifest = self.manifest.lock().unwrap();
        manifest.set_recovered_state(visible_len);
        manifest.set_value_log_segments(vlog.active_segment_id(), vlog.archived_segment_ids());
        manifest.set_wal_segments(wal.active_segment_id(), wal.archived_segment_ids());
        manifest.persist_now()?;
        let mut pending = self.pending_sync.lock().unwrap();
        pending.stats.flush_count = pending.stats.flush_count.saturating_add(1);
        pending.stats.flushed_writes = pending
            .stats
            .flushed_writes
            .saturating_add(flush_plan.flushed_writes as u64);
        pending.stats.total_flush_time += elapsed;
        pending.stats.last_flush_time = elapsed;
        pending.writes = pending.writes.saturating_sub(flush_plan.flushed_writes);
        pending.last_wal_position = memtable.last_wal_position;
        Ok(true)
    }

    fn maybe_auto_compact(&self) -> Result<()> {
        let Some(threshold) = self.options.auto_compact_threshold_bytes else {
            return Ok(());
        };

        let memtable_bytes = self.memtable.lock().unwrap().estimated_bytes as u64;
        let current_vlog_size = {
            let mut vlog = self.vlog.lock().unwrap();
            vlog.size()?
        };

        if memtable_bytes > 0 && current_vlog_size.saturating_add(memtable_bytes) >= threshold {
            self.flush()?;
        }

        let should_compact = {
            let mut vlog = self.vlog.lock().unwrap();
            vlog.size()? >= threshold
        };

        if should_compact {
            self.compact()?;
        }
        Ok(())
    }

    fn rotate_memtable_if_needed(&self) -> Result<()> {
        let mut memtable = self.memtable.lock().unwrap();
        if memtable.entries.is_empty() || !should_flush_memtable(&self.options, &memtable) {
            return Ok(());
        }
        let rotated = std::mem::take(&mut *memtable);
        drop(memtable);
        self.immutable_memtables.lock().unwrap().push(rotated);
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

fn update_merkle_cache_put(cache: &Mutex<MerkleCache>, key: &[u8], value: &[u8]) {
    apply_merkle_cache_updates(
        cache,
        std::iter::once((key.to_vec(), Some(merkle::leaf_hash(key, value)))),
    );
}

fn update_merkle_cache_delete(cache: &Mutex<MerkleCache>, key: &[u8]) {
    apply_merkle_cache_updates(cache, std::iter::once((key.to_vec(), None)));
}

fn apply_merkle_cache_updates(
    cache: &Mutex<MerkleCache>,
    updates: impl IntoIterator<Item = (Vec<u8>, Option<[u8; 32]>)>,
) {
    let mut cache = cache.lock().unwrap();
    apply_merkle_cache_updates_in_place(&mut cache, updates);
}

fn apply_merkle_cache_updates_in_place(
    cache: &mut MerkleCache,
    updates: impl IntoIterator<Item = (Vec<u8>, Option<[u8; 32]>)>,
) {
    let mut affected_buckets = HashSet::new();

    for (key, hash) in updates {
        let bucket = bucket_index(&key);
        affected_buckets.insert(bucket);
        match hash {
            Some(hash) => {
                cache.buckets[bucket].insert(key, hash);
            }
            None => {
                cache.buckets[bucket].remove(&key);
            }
        }
    }

    for bucket in affected_buckets {
        cache.bucket_roots[bucket] = build_bucket_root(&cache.buckets[bucket]);
    }
    cache.root = build_global_root(&cache.bucket_roots);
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

fn collect_entries_with_memtables_locked(
    index: &Index,
    memtable: &MemTable,
    immutable: &[MemTable],
    vlog: &mut ValueLog,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut entries = collect_entries_locked(index, vlog)?;
    let mut overlay = HashMap::new();
    for table in immutable {
        for (key, value) in &table.entries {
            overlay.insert(key.clone(), value.clone());
        }
    }
    for (key, value) in &memtable.entries {
        overlay.insert(key.clone(), value.clone());
    }
    entries.retain(|(key, _)| !overlay.contains_key(key));
    for (key, value) in overlay {
        if let Some(value) = value {
            entries.push((key, value));
        }
    }
    entries.sort_by(|(left, _), (right, _)| left.cmp(right));
    Ok(entries)
}

fn apply_record_to_memtable(memtable: &mut MemTable, record: LogRecord) {
    match record {
        LogRecord::Put(key, value) => {
            let previous = memtable.entries.insert(key.clone(), Some(value.clone()));
            if let Some(previous) = previous {
                memtable.estimated_bytes = memtable
                    .estimated_bytes
                    .saturating_sub(memtable_entry_bytes(&key, previous.as_deref()));
            }
            memtable.estimated_bytes = memtable
                .estimated_bytes
                .saturating_add(memtable_entry_bytes(&key, Some(&value)));
        }
        LogRecord::Delete(key) => {
            let previous = memtable.entries.insert(key.clone(), None);
            if let Some(previous) = previous {
                memtable.estimated_bytes = memtable
                    .estimated_bytes
                    .saturating_sub(memtable_entry_bytes(&key, previous.as_deref()));
            }
            memtable.estimated_bytes = memtable
                .estimated_bytes
                .saturating_add(memtable_entry_bytes(&key, None));
        }
    }
    memtable.write_count = memtable.write_count.saturating_add(1);
}

fn memtable_entry_bytes(key: &[u8], value: Option<&[u8]>) -> usize {
    key.len() + value.map(|value| value.len()).unwrap_or(0) + 16
}

fn merge_memtables_for_flush(memtables: Vec<MemTable>) -> FlushPlan {
    let mut merged = BTreeMap::<Vec<u8>, Option<Vec<u8>>>::new();
    let mut last_wal_position = None;
    let mut flushed_writes = 0usize;

    for table in memtables {
        last_wal_position = table.last_wal_position;
        flushed_writes = flushed_writes.saturating_add(table.write_count);
        for (key, value) in table.entries {
            merged.insert(key, value);
        }
    }

    let ops = merged
        .into_iter()
        .map(|(key, value)| match value {
            Some(value) => BatchOp::Put(key, value),
            None => BatchOp::Delete(key),
        })
        .collect();

    FlushPlan {
        ops,
        flushed_writes,
        last_wal_position,
    }
}

fn visible_entry_count(index: &Index, memtable: &MemTable) -> usize {
    let mut count = index.len();
    for (key, value) in &memtable.entries {
        match (index.get(key), value) {
            (Some(_), None) => count = count.saturating_sub(1),
            (None, Some(_)) => count = count.saturating_add(1),
            _ => {}
        }
    }
    count
}

fn visible_entry_count_with_queues(index: &Index, memtable: &MemTable, immutable: &[MemTable]) -> usize {
    let mut count = index.len();
    let mut overlay = HashMap::new();
    for table in immutable {
        for (key, value) in &table.entries {
            overlay.insert(key.clone(), value.clone());
        }
    }
    for (key, value) in &memtable.entries {
        overlay.insert(key.clone(), value.clone());
    }
    for (key, value) in overlay {
        match (index.get(&key), value) {
            (Some(_), None) => count = count.saturating_sub(1),
            (None, Some(_)) => count = count.saturating_add(1),
            _ => {}
        }
    }
    count
}

fn find_in_immutable_memtables(immutable: &[MemTable], key: &[u8]) -> Option<Option<Vec<u8>>> {
    for table in immutable.iter().rev() {
        if let Some(value) = table.entries.get(key) {
            return Some(value.clone());
        }
    }
    None
}

fn exists_in_immutable_memtables(immutable: &[MemTable], key: &[u8]) -> bool {
    immutable.iter().rev().any(|table| table.entries.contains_key(key))
}

fn apply_memtable_keys_overlay(keys: &mut HashSet<Vec<u8>>, immutable: &[MemTable], prefix: &[u8]) {
    for table in immutable {
        for (key, value) in &table.entries {
            if key.starts_with(prefix) {
                match value {
                    Some(_) => {
                        keys.insert(key.clone());
                    }
                    None => {
                        keys.remove(key);
                    }
                }
            }
        }
    }
}

fn should_flush_memtable(options: &QmdbOptions, memtable: &MemTable) -> bool {
    if memtable.estimated_bytes >= options.memtable_size_bytes {
        return true;
    }
    if let Some(segment_size) = options.value_log_segment_size_bytes {
        if memtable.estimated_bytes as u64 >= segment_size {
            return true;
        }
    }
    false
}

fn should_flush_sync_batch(
    sync_wal: bool,
    sync_value_log: bool,
    sync_batch_size: usize,
    pending_writes: usize,
) -> bool {
    sync_wal && sync_value_log && sync_batch_size > 1 && pending_writes >= sync_batch_size
}

fn build_merkle_from_leaves(
    leaves: impl IntoIterator<Item = [u8; 32]>,
) -> [u8; 32] {
    merkle::build_root(leaves.into_iter().collect())
}

fn load_merkle_cache(index: &Index, vlog: &mut ValueLog) -> Result<MerkleCache> {
    let mut entries = index.entries();
    entries.sort_by(|(left, _), (right, _)| left.cmp(right));

    let mut buckets = vec![BTreeMap::new(); 256];
    for (key, ptr) in entries {
        let value = vlog.read_value(ptr)?;
        let bucket = bucket_index(&key);
        buckets[bucket].insert(key.clone(), merkle::leaf_hash(&key, &value));
    }

    let bucket_roots: Vec<[u8; 32]> = buckets.iter().map(build_bucket_root).collect();

    Ok(MerkleCache {
        root: build_global_root(&bucket_roots),
        bucket_roots,
        buckets,
    })
}

fn bucket_index(key: &[u8]) -> usize {
    let mut hash = 0x811c9dc5u32;
    for byte in key {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    (hash as usize) & 0xff
}

fn build_bucket_root(bucket: &BTreeMap<Vec<u8>, [u8; 32]>) -> [u8; 32] {
    build_merkle_from_leaves(bucket.values().copied())
}

fn build_global_root(bucket_roots: &[[u8; 32]]) -> [u8; 32] {
    merkle::build_root(bucket_roots.to_vec())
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
    fn multi_get_returns_values_in_input_order() {
        let dir = test_dir("multi-get");
        let db = Qmdb::open(&dir).unwrap();
        db.put(b"k1", b"v1").unwrap();
        db.put(b"k2", b"v2").unwrap();

        let values = db
            .multi_get(&[b"k2".to_vec(), b"missing".to_vec(), b"k1".to_vec()])
            .unwrap();
        assert_eq!(
            values,
            vec![
                Some(b"v2".to_vec()),
                None,
                Some(b"v1".to_vec())
            ]
        );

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
