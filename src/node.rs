use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::blockchain::{BlockchainStore, HeightCheckpoint};
use crate::{QmdbOptions, Result};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MaintenancePhase {
    Compact,
    Checkpoint,
    PruneUndo,
}

#[derive(Debug, Clone)]
pub struct MaintenanceConfig {
    pub interval: Duration,
    pub auto_compact: bool,
    pub checkpoint_dir: Option<PathBuf>,
    pub prune_undo_keep_recent_blocks: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct FlushConfig {
    pub interval: Duration,
}

impl Default for FlushConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_millis(250),
        }
    }
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(30),
            auto_compact: true,
            checkpoint_dir: None,
            prune_undo_keep_recent_blocks: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct MaintenanceReport {
    pub phases: Vec<MaintenancePhase>,
    pub checkpoint: Option<HeightCheckpoint>,
    pub pruned_undo_entries: usize,
}

pub struct MaintenanceWorker {
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl MaintenanceWorker {
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for MaintenanceWorker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

pub struct NodeBackend {
    store: Arc<BlockchainStore>,
}

impl NodeBackend {
    pub fn open(path: impl AsRef<Path>, options: QmdbOptions) -> Result<Self> {
        Ok(Self {
            store: Arc::new(BlockchainStore::open(path, options)?),
        })
    }

    pub fn store(&self) -> Arc<BlockchainStore> {
        Arc::clone(&self.store)
    }

    pub fn run_maintenance_cycle(
        &self,
        config: &MaintenanceConfig,
    ) -> Result<MaintenanceReport> {
        self.run_maintenance_cycle_with_height(config, None)
    }

    pub fn run_maintenance_cycle_with_height(
        &self,
        config: &MaintenanceConfig,
        current_height_hint: Option<u64>,
    ) -> Result<MaintenanceReport> {
        let mut report = MaintenanceReport::default();
        if config.auto_compact {
            self.store.db().compact()?;
            report.phases.push(MaintenancePhase::Compact);
        }
        if let Some(dir) = &config.checkpoint_dir {
            report.checkpoint = Some(self.store.create_height_checkpoint(dir)?);
            report.phases.push(MaintenancePhase::Checkpoint);
        }
        if let Some(keep_recent_blocks) = config.prune_undo_keep_recent_blocks {
            let current_height = current_height_hint.unwrap_or(self.store.current_height()?);
            let keep_from_height = current_height.saturating_sub(keep_recent_blocks).saturating_add(1);
            if keep_from_height > 1 {
                report.pruned_undo_entries = self.store.prune_undo_before(keep_from_height)?;
                report.phases.push(MaintenancePhase::PruneUndo);
            }
        }
        Ok(report)
    }

    pub fn start_maintenance_worker(&self, config: MaintenanceConfig) -> MaintenanceWorker {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let store = Arc::clone(&self.store);

        let join = thread::spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                let backend = NodeBackend {
                    store: Arc::clone(&store),
                };
                let _ = backend.run_maintenance_cycle(&config);
                thread::sleep(config.interval);
            }
        });

        MaintenanceWorker {
            stop,
            join: Some(join),
        }
    }

    pub fn start_flush_worker(&self, config: FlushConfig) -> MaintenanceWorker {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let store = Arc::clone(&self.store);

        let join = thread::spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                let _ = store.db().background_flush_step();
                thread::sleep(config.interval);
            }
        });

        MaintenanceWorker {
            stop,
            join: Some(join),
        }
    }

    pub fn restore_checkpoint(
        checkpoint_dir: impl AsRef<Path>,
        options: QmdbOptions,
    ) -> Result<Self> {
        Ok(Self {
            store: Arc::new(BlockchainStore::restore_height_checkpoint(
                checkpoint_dir,
                options,
            )?),
        })
    }

    pub fn restore_checkpoint_at_height(
        checkpoints_root: impl AsRef<Path>,
        height: u64,
        options: QmdbOptions,
    ) -> Result<Self> {
        let checkpoint_dir = checkpoints_root
            .as_ref()
            .join(format!("block-{height:020}"));
        Self::restore_checkpoint(checkpoint_dir, options)
    }
}

#[cfg(test)]
mod tests {
    use super::{FlushConfig, MaintenanceConfig, MaintenancePhase, NodeBackend};
    use crate::blockchain::{IndexedTransaction, StateUpdate};
    use crate::{QmdbOptions, Result, WriteOptions};
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn test_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("qmdb-node-{name}-{nanos}"))
    }

    #[test]
    fn maintenance_cycle_runs_configured_phases() -> Result<()> {
        let dir = test_dir("maintenance");
        let checkpoints = dir.join("checkpoints");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let store = backend.store();

        for height in 1..=3 {
            store.apply_block(
                height,
                &[IndexedTransaction {
                    tx_id: format!("tx-{height}").into_bytes(),
                    updates: vec![StateUpdate {
                        key: b"acct:alice".to_vec(),
                        value: Some(height.to_string().into_bytes()),
                    }],
                }],
                WriteOptions::default(),
            )?;
        }

        let report = backend.run_maintenance_cycle(&MaintenanceConfig {
            interval: Duration::from_millis(50),
            auto_compact: true,
            checkpoint_dir: Some(checkpoints.clone()),
            prune_undo_keep_recent_blocks: Some(1),
        })?;

        assert!(report.phases.contains(&MaintenancePhase::Compact));
        assert!(report.phases.contains(&MaintenancePhase::Checkpoint));
        assert!(report.phases.contains(&MaintenancePhase::PruneUndo));
        assert!(report.checkpoint.is_some());
        assert!(report.pruned_undo_entries >= 1);

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn restore_checkpoint_at_height_reopens_state() -> Result<()> {
        let dir = test_dir("restore-height");
        let checkpoints = dir.join("checkpoints");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let store = backend.store();

        store.apply_block(
            1,
            &[IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"100".to_vec()),
                }],
            }],
            WriteOptions::default(),
        )?;
        store.create_height_checkpoint(&checkpoints)?;

        let restored = NodeBackend::restore_checkpoint_at_height(
            &checkpoints,
            1,
            QmdbOptions::for_high_throughput_blockchain(),
        )?;
        assert_eq!(restored.store().current_height()?, 1);
        assert_eq!(restored.store().db().get(b"acct:alice")?, b"100");

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn flush_worker_advances_group_commit_state() -> Result<()> {
        let dir = test_dir("flush-worker");
        let backend = NodeBackend::open(
            &dir,
            QmdbOptions {
                sync_batch_size: 64,
                ..QmdbOptions::for_group_commit_blockchain()
            },
        )?;
        let worker = backend.start_flush_worker(FlushConfig {
            interval: Duration::from_millis(50),
        });
        let store = backend.store();

        store.apply_block(
            1,
            &[IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"100".to_vec()),
                }],
            }],
            WriteOptions::new()
                .sync_wal(true)
                .sync_value_log(true)
                .sync_batch_size(64),
        )?;

        std::thread::sleep(Duration::from_millis(200));
        worker.stop();

        let stats = store.db().sync_stats();
        assert!(stats.flush_count >= 1);
        assert!(stats.flushed_writes >= 1);
        assert_eq!(stats.pending_writes, 0);

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }
}
