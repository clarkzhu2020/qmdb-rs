#[derive(Debug, Clone)]
pub struct QmdbOptions {
    pub create_if_missing: bool,
    pub wal_sync: bool,
    pub value_log_sync: bool,
    pub sync_batch_size: usize,
    pub memtable_size_bytes: usize,
    pub memtable_pipeline: bool,
    pub persist_manifest_on_write: bool,
    pub auto_compact_threshold_bytes: Option<u64>,
    pub value_log_segment_size_bytes: Option<u64>,
    pub wal_segment_size_bytes: Option<u64>,
}

impl Default for QmdbOptions {
    fn default() -> Self {
        Self {
            create_if_missing: true,
            wal_sync: true,
            value_log_sync: true,
            sync_batch_size: 1,
            memtable_size_bytes: 1,
            memtable_pipeline: false,
            persist_manifest_on_write: true,
            auto_compact_threshold_bytes: None,
            value_log_segment_size_bytes: None,
            wal_segment_size_bytes: None,
        }
    }
}

impl QmdbOptions {
    pub fn for_high_throughput_blockchain() -> Self {
        Self {
            create_if_missing: true,
            // Favor throughput; callers can still override per write with WriteOptions.
            wal_sync: false,
            value_log_sync: false,
            sync_batch_size: 1,
            memtable_size_bytes: 4 * 1024 * 1024,
            memtable_pipeline: true,
            persist_manifest_on_write: false,
            // Keep logs compact enough for steady-state block processing.
            auto_compact_threshold_bytes: Some(64 * 1024 * 1024),
            // Rotate value log into smaller segments for easier recovery and compaction.
            value_log_segment_size_bytes: Some(8 * 1024 * 1024),
            // Keep WAL segments smaller so node restart replay stays bounded.
            wal_segment_size_bytes: Some(4 * 1024 * 1024),
        }
    }

    pub fn for_durable_blockchain() -> Self {
        Self {
            create_if_missing: true,
            wal_sync: true,
            value_log_sync: true,
            sync_batch_size: 1,
            memtable_size_bytes: 2 * 1024 * 1024,
            memtable_pipeline: false,
            persist_manifest_on_write: true,
            auto_compact_threshold_bytes: Some(64 * 1024 * 1024),
            value_log_segment_size_bytes: Some(8 * 1024 * 1024),
            wal_segment_size_bytes: Some(4 * 1024 * 1024),
        }
    }

    pub fn for_group_commit_blockchain() -> Self {
        Self {
            create_if_missing: true,
            wal_sync: true,
            value_log_sync: true,
            sync_batch_size: 16,
            memtable_size_bytes: 4 * 1024 * 1024,
            memtable_pipeline: true,
            persist_manifest_on_write: false,
            auto_compact_threshold_bytes: Some(64 * 1024 * 1024),
            value_log_segment_size_bytes: Some(8 * 1024 * 1024),
            wal_segment_size_bytes: Some(4 * 1024 * 1024),
        }
    }
}
