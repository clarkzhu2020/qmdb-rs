use std::fs::OpenOptions;
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::error::Result;
use crate::fs_util::{atomic_write, recover_atomic_file};
use crate::merkle;

pub const MANIFEST_FORMAT: &str = "qmdb-manifest";
pub const MANIFEST_VERSION: u64 = 1;

#[derive(Debug, Clone)]
pub struct EngineStats {
    pub sequence: u64,
    pub entry_count: usize,
    pub compaction_count: u64,
    pub snapshot_count: u64,
    pub last_merkle_root: [u8; 32],
    pub active_value_log_segment: u64,
    pub archived_value_log_segments: Vec<u64>,
    pub active_wal_segment: u64,
    pub archived_wal_segments: Vec<u64>,
}

pub struct Manifest {
    path: PathBuf,
    stats: EngineStats,
}

impl Manifest {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        recover_atomic_file(&path)?;
        let stats = if path.exists() {
            read_stats(&path)?
        } else {
            default_stats()
        };

        Ok(Self { path, stats })
    }

    pub fn sync_recovered_state(&mut self, entry_count: usize) -> Result<()> {
        self.stats.entry_count = entry_count;
        self.persist()
    }

    pub fn set_recovered_state(&mut self, entry_count: usize) {
        self.stats.entry_count = entry_count;
    }

    pub fn sync_value_log_segments(
        &mut self,
        active_segment: u64,
        archived_segments: &[u64],
    ) -> Result<()> {
        self.stats.active_value_log_segment = active_segment;
        self.stats.archived_value_log_segments = archived_segments.to_vec();
        self.persist()
    }

    pub fn set_value_log_segments(&mut self, active_segment: u64, archived_segments: &[u64]) {
        self.stats.active_value_log_segment = active_segment;
        self.stats.archived_value_log_segments = archived_segments.to_vec();
    }

    pub fn sync_wal_segments(
        &mut self,
        active_segment: u64,
        archived_segments: &[u64],
    ) -> Result<()> {
        self.stats.active_wal_segment = active_segment;
        self.stats.archived_wal_segments = archived_segments.to_vec();
        self.persist()
    }

    pub fn set_wal_segments(&mut self, active_segment: u64, archived_segments: &[u64]) {
        self.stats.active_wal_segment = active_segment;
        self.stats.archived_wal_segments = archived_segments.to_vec();
    }

    pub fn record_write(&mut self, entry_count: usize) -> Result<()> {
        self.stats.sequence = self.stats.sequence.saturating_add(1);
        self.stats.entry_count = entry_count;
        self.persist()
    }

    pub fn set_write_stats(&mut self, entry_count: usize) {
        self.stats.sequence = self.stats.sequence.saturating_add(1);
        self.stats.entry_count = entry_count;
    }

    pub fn record_snapshot(&mut self, entry_count: usize, merkle_root: [u8; 32]) -> Result<()> {
        self.stats.snapshot_count = self.stats.snapshot_count.saturating_add(1);
        self.stats.entry_count = entry_count;
        self.stats.last_merkle_root = merkle_root;
        self.persist()
    }

    pub fn record_compaction(&mut self, entry_count: usize, merkle_root: [u8; 32]) -> Result<()> {
        self.stats.compaction_count = self.stats.compaction_count.saturating_add(1);
        self.stats.entry_count = entry_count;
        self.stats.last_merkle_root = merkle_root;
        self.persist()
    }

    pub fn set_merkle_root(&mut self, merkle_root: [u8; 32]) -> Result<()> {
        self.stats.last_merkle_root = merkle_root;
        self.persist()
    }

    pub fn persist_now(&self) -> Result<()> {
        self.persist()
    }

    pub fn stats(&self) -> EngineStats {
        self.stats.clone()
    }

    fn persist(&self) -> Result<()> {
        let content = format!(
            "manifest_format={MANIFEST_FORMAT}\nmanifest_version={MANIFEST_VERSION}\nsequence={}\nentry_count={}\ncompaction_count={}\nsnapshot_count={}\nlast_merkle_root={}\nactive_value_log_segment={}\narchived_value_log_segments={}\nactive_wal_segment={}\narchived_wal_segments={}\n",
            self.stats.sequence,
            self.stats.entry_count,
            self.stats.compaction_count,
            self.stats.snapshot_count,
            merkle::to_hex(self.stats.last_merkle_root),
            self.stats.active_value_log_segment,
            join_segments(&self.stats.archived_value_log_segments),
            self.stats.active_wal_segment,
            join_segments(&self.stats.archived_wal_segments)
        );
        atomic_write(&self.path, content.as_bytes())
    }
}

fn default_stats() -> EngineStats {
    EngineStats {
        sequence: 0,
        entry_count: 0,
        compaction_count: 0,
        snapshot_count: 0,
        last_merkle_root: merkle::empty_root(),
        active_value_log_segment: 1,
        archived_value_log_segments: Vec::new(),
        active_wal_segment: 1,
        archived_wal_segments: Vec::new(),
    }
}

fn read_stats(path: &Path) -> Result<EngineStats> {
    let mut content = String::new();
    OpenOptions::new()
        .read(true)
        .open(path)?
        .read_to_string(&mut content)?;

    let mut stats = default_stats();
    let mut manifest_version = None;
    let mut manifest_format = None;
    for line in content.lines() {
        if let Some((key, value)) = line.split_once('=') {
            match key {
                "manifest_format" => manifest_format = Some(value.trim().to_string()),
                "manifest_version" => {
                    manifest_version = Some(value.parse::<u64>().unwrap_or_default())
                }
                "sequence" => stats.sequence = value.parse::<u64>().unwrap_or(0),
                "entry_count" => stats.entry_count = value.parse::<usize>().unwrap_or(0),
                "compaction_count" => {
                    stats.compaction_count = value.parse::<u64>().unwrap_or(0)
                }
                "snapshot_count" => stats.snapshot_count = value.parse::<u64>().unwrap_or(0),
                "last_merkle_root" => {
                    stats.last_merkle_root =
                        merkle::from_hex(value).unwrap_or_else(merkle::empty_root)
                }
                "active_value_log_segment" => {
                    stats.active_value_log_segment = value.parse::<u64>().unwrap_or(1)
                }
                "archived_value_log_segments" => {
                    stats.archived_value_log_segments = parse_segments(value)
                }
                "active_wal_segment" => {
                    stats.active_wal_segment = value.parse::<u64>().unwrap_or(1)
                }
                "archived_wal_segments" => {
                    stats.archived_wal_segments = parse_segments(value)
                }
                _ => {}
            }
        }
    }

    if let Some(format) = manifest_format {
        if format != MANIFEST_FORMAT {
            return Err(crate::QmdbError::Corruption("unsupported manifest format"));
        }
    }
    if let Some(version) = manifest_version {
        if version > MANIFEST_VERSION {
            return Err(crate::QmdbError::Corruption("unsupported manifest version"));
        }
    }

    Ok(stats)
}

fn join_segments(segments: &[u64]) -> String {
    segments
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn parse_segments(value: &str) -> Vec<u64> {
    value
        .split(',')
        .filter(|part| !part.trim().is_empty())
        .filter_map(|part| part.trim().parse::<u64>().ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{read_stats, MANIFEST_FORMAT, MANIFEST_VERSION};
    use crate::error::QmdbError;
    use crate::Result;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_file(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("qmdb-manifest-{name}-{nanos}.meta"))
    }

    #[test]
    fn manifest_rejects_future_version() {
        let path = test_file("future-version");
        std::fs::write(
            &path,
            format!(
                "manifest_format={MANIFEST_FORMAT}\nmanifest_version={}\nsequence=1\n",
                MANIFEST_VERSION + 1
            ),
        )
        .unwrap();

        let err = match read_stats(&path) {
            Ok(_) => panic!("expected future manifest version to be rejected"),
            Err(err) => err,
        };
        assert!(matches!(err, QmdbError::Corruption("unsupported manifest version")));
        std::fs::remove_file(path).ok();
    }

    #[test]
    fn manifest_accepts_legacy_unversioned_files() -> Result<()> {
        let path = test_file("legacy");
        std::fs::write(
            &path,
            "sequence=7\nentry_count=3\ncompaction_count=1\nsnapshot_count=2\n",
        )?;

        let stats = read_stats(&path)?;
        assert_eq!(stats.sequence, 7);
        assert_eq!(stats.entry_count, 3);
        assert_eq!(stats.compaction_count, 1);
        assert_eq!(stats.snapshot_count, 2);

        std::fs::remove_file(path).ok();
        Ok(())
    }
}
