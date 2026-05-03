use crate::blockchain::{AppliedBlock, BlockchainStore, HeightCheckpoint, IndexedTransaction};
use crate::metrics::PerfCounters;
use crate::node::{MaintenanceConfig, MaintenanceReport, NodeBackend};
use crate::{Result, WriteOptions};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct ImportPlan {
    pub height: u64,
    pub tx_count: usize,
}

#[derive(Debug, Clone)]
pub struct ImportResult {
    pub applied: AppliedBlock,
    pub checkpoint: Option<HeightCheckpoint>,
    pub maintenance: Option<MaintenanceReport>,
    pub trace: ImportTrace,
}

#[derive(Debug, Clone)]
pub struct ImportFailure {
    pub height: u64,
    pub stage: ImportStage,
    pub message: String,
    pub trace: ImportTrace,
    pub rollback: Option<RollbackTrace>,
}

#[derive(Debug, Clone, Default)]
pub struct ImportTrace {
    pub height: u64,
    pub tx_count: usize,
    pub update_count: u64,
    pub backpressure_elapsed: Duration,
    pub prepare_elapsed: Duration,
    pub apply_elapsed: Duration,
    pub maintenance_elapsed: Duration,
    pub flush_elapsed: Duration,
    pub elapsed: Duration,
    pub checkpoint_created: bool,
    pub pruned_undo_entries: usize,
    pub backpressure_triggered: bool,
    pub pending_writes_before_backpressure: usize,
    pub flush_performed: bool,
    pub pending_writes_before_flush: usize,
    pub rollback_performed: bool,
    pub rollback_elapsed: Duration,
    pub restore_verification_elapsed: Duration,
    pub restore_root_verified: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ImportStage {
    Backpressure,
    Prepare,
    Apply,
    Maintenance,
    RestoreVerification,
}

#[derive(Debug, Clone, Default)]
pub struct RollbackTrace {
    pub attempted: bool,
    pub succeeded: bool,
    pub elapsed: Duration,
    pub restored_height: Option<u64>,
    pub restored_root: Option<[u8; 32]>,
}

#[derive(Debug, Clone)]
pub struct ReplayBlock {
    pub height: u64,
    pub txs: Vec<IndexedTransaction>,
    pub expected_prior_root: Option<[u8; 32]>,
    pub expected_result_root: Option<[u8; 32]>,
}

pub struct BlockImportPipeline {
    backend: NodeBackend,
    write_options: WriteOptions,
    maintenance: Option<MaintenanceConfig>,
    flush_policy: PipelineFlushPolicy,
    backpressure_policy: PipelineBackpressurePolicy,
    counters: Mutex<PerfCounters>,
    rollback_on_failure: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PipelineFlushPolicy {
    pub flush_on_block_boundary: bool,
    pub flush_pending_writes_threshold: Option<usize>,
}

impl PipelineFlushPolicy {
    pub fn for_group_commit(threshold: usize) -> Self {
        Self {
            flush_on_block_boundary: false,
            flush_pending_writes_threshold: Some(threshold.max(1)),
        }
    }

    pub fn for_durable_blocks() -> Self {
        Self {
            flush_on_block_boundary: true,
            flush_pending_writes_threshold: Some(1),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PipelineBackpressurePolicy {
    pub max_pending_writes: Option<usize>,
    pub sleep_on_backpressure: Duration,
    pub force_flush: bool,
}

impl Default for PipelineBackpressurePolicy {
    fn default() -> Self {
        Self {
            max_pending_writes: None,
            sleep_on_backpressure: Duration::default(),
            force_flush: false,
        }
    }
}

impl PipelineBackpressurePolicy {
    pub fn adaptive_for_group_commit(max_pending_writes: usize) -> Self {
        Self {
            max_pending_writes: Some(max_pending_writes.max(1)),
            sleep_on_backpressure: Duration::from_millis(2),
            force_flush: true,
        }
    }
}

impl BlockImportPipeline {
    pub fn new(
        backend: NodeBackend,
        write_options: WriteOptions,
        maintenance: Option<MaintenanceConfig>,
    ) -> Self {
        Self {
            backend,
            write_options,
            maintenance,
            flush_policy: PipelineFlushPolicy::default(),
            backpressure_policy: PipelineBackpressurePolicy::default(),
            counters: Mutex::new(PerfCounters::default()),
            rollback_on_failure: true,
        }
    }

    pub fn with_flush_policy(mut self, flush_policy: PipelineFlushPolicy) -> Self {
        self.flush_policy = flush_policy;
        self
    }

    pub fn with_backpressure_policy(
        mut self,
        backpressure_policy: PipelineBackpressurePolicy,
    ) -> Self {
        self.backpressure_policy = backpressure_policy;
        self
    }

    pub fn backend(&self) -> &NodeBackend {
        &self.backend
    }

    pub fn prepare_block(&self, height: u64, txs: &[IndexedTransaction]) -> Result<ImportPlan> {
        let expected = self.backend.store().current_height()?.saturating_add(1);
        if height != expected {
            return Err(crate::QmdbError::Corruption("pipeline received unexpected block height"));
        }
        Ok(ImportPlan {
            height,
            tx_count: txs.len(),
        })
    }

    pub fn import_block(&self, height: u64, txs: &[IndexedTransaction]) -> Result<ImportResult> {
        self.import_block_traced(height, txs)
            .map_err(|failure| {
                crate::QmdbError::Io(std::io::Error::other(failure.message))
            })
    }

    pub fn import_block_traced(
        &self,
        height: u64,
        txs: &[IndexedTransaction],
    ) -> std::result::Result<ImportResult, ImportFailure> {
        let started = Instant::now();
        let backpressure_started = Instant::now();
        let pending_before_backpressure = self.backend.store().db().sync_stats().pending_writes;
        let backpressure_triggered = self
            .backpressure_policy
            .max_pending_writes
            .map(|threshold| pending_before_backpressure >= threshold)
            .unwrap_or(false);
        if backpressure_triggered {
            if self.backpressure_policy.force_flush {
                if let Err(err) = self.backend.store().db().flush() {
                    return Err(ImportFailure {
                        height,
                        stage: ImportStage::Backpressure,
                        message: err.to_string(),
                        trace: ImportTrace {
                            height,
                            tx_count: txs.len(),
                            update_count: txs.iter().map(|tx| tx.updates.len() as u64).sum(),
                            backpressure_elapsed: backpressure_started.elapsed(),
                            backpressure_triggered: true,
                            pending_writes_before_backpressure: pending_before_backpressure,
                            ..ImportTrace::default()
                        },
                        rollback: None,
                    });
                }
            } else if !self.backpressure_policy.sleep_on_backpressure.is_zero() {
                thread::sleep(self.backpressure_policy.sleep_on_backpressure);
            }
        }
        let backpressure_elapsed = backpressure_started.elapsed();
        let prepare_started = Instant::now();
        if let Err(err) = self.prepare_block(height, txs) {
            return Err(ImportFailure {
                height,
                stage: ImportStage::Prepare,
                message: err.to_string(),
                trace: ImportTrace {
                    height,
                    tx_count: txs.len(),
                    update_count: txs.iter().map(|tx| tx.updates.len() as u64).sum(),
                    backpressure_elapsed,
                    prepare_elapsed: prepare_started.elapsed(),
                    backpressure_triggered,
                    pending_writes_before_backpressure: pending_before_backpressure,
                    ..ImportTrace::default()
                },
                rollback: None,
            });
        }
        let prepare_elapsed = prepare_started.elapsed();
        let update_count = txs.iter().map(|tx| tx.updates.len() as u64).sum::<u64>();
        let apply_started = Instant::now();
        let applied = match self
            .backend
            .store()
            .apply_block(height, txs, self.write_options)
        {
            Ok(applied) => applied,
            Err(err) => {
                return Err(ImportFailure {
                    height,
                    stage: ImportStage::Apply,
                    message: err.to_string(),
                    trace: ImportTrace {
                        height,
                        tx_count: txs.len(),
                        update_count,
                        backpressure_elapsed,
                        prepare_elapsed,
                        apply_elapsed: apply_started.elapsed(),
                        elapsed: started.elapsed(),
                        backpressure_triggered,
                        pending_writes_before_backpressure: pending_before_backpressure,
                        ..ImportTrace::default()
                    },
                    rollback: None,
                });
            }
        };
        let apply_elapsed = apply_started.elapsed();

        let maintenance_started = Instant::now();
        let maintenance = if let Some(config) = &self.maintenance {
            match self
                .backend
                .run_maintenance_cycle_with_height(config, Some(applied.height))
            {
                Ok(report) => Some(report),
                Err(err) => {
                    let rollback_started = Instant::now();
                    let mut rollback = RollbackTrace {
                        attempted: self.rollback_on_failure,
                        ..RollbackTrace::default()
                    };
                    if self.rollback_on_failure {
                        if self
                            .backend
                            .store()
                            .rollback_last_block(self.write_options)
                            .is_ok()
                        {
                            rollback.succeeded = true;
                            rollback.restored_height = self.backend.store().current_height().ok();
                            rollback.restored_root = self.backend.store().db().merkle_root().ok();
                        }
                    }
                    rollback.elapsed = rollback_started.elapsed();
                    return Err(ImportFailure {
                        height,
                        stage: ImportStage::Maintenance,
                        message: err.to_string(),
                        trace: ImportTrace {
                            height,
                            tx_count: txs.len(),
                            update_count,
                            backpressure_elapsed,
                            prepare_elapsed,
                            apply_elapsed,
                            maintenance_elapsed: maintenance_started.elapsed(),
                            elapsed: started.elapsed(),
                            backpressure_triggered,
                            pending_writes_before_backpressure: pending_before_backpressure,
                            rollback_performed: rollback.succeeded,
                            rollback_elapsed: rollback.elapsed,
                            ..ImportTrace::default()
                        },
                        rollback: Some(rollback),
                    });
                }
            }
        } else {
            None
        };
        let maintenance_elapsed = maintenance_started.elapsed();
        let checkpoint = maintenance.as_ref().and_then(|report| report.checkpoint.clone());
        let sync_before_flush = self.backend.store().db().sync_stats();
        let should_flush = self.flush_policy.flush_on_block_boundary
            || self
                .flush_policy
                .flush_pending_writes_threshold
                .map(|threshold| sync_before_flush.pending_writes >= threshold)
                .unwrap_or(false);
        let flush_started = Instant::now();
        if should_flush {
            if let Err(err) = self.backend.store().db().flush() {
                return Err(ImportFailure {
                    height,
                    stage: ImportStage::Maintenance,
                    message: err.to_string(),
                    trace: ImportTrace {
                        height,
                        tx_count: txs.len(),
                        update_count,
                        backpressure_elapsed,
                        prepare_elapsed,
                        apply_elapsed,
                        maintenance_elapsed,
                        flush_elapsed: flush_started.elapsed(),
                        elapsed: started.elapsed(),
                        checkpoint_created: checkpoint.is_some(),
                        pruned_undo_entries: maintenance
                            .as_ref()
                            .map(|report| report.pruned_undo_entries)
                            .unwrap_or(0),
                        backpressure_triggered,
                        pending_writes_before_backpressure: pending_before_backpressure,
                        flush_performed: true,
                        pending_writes_before_flush: sync_before_flush.pending_writes,
                        ..ImportTrace::default()
                    },
                    rollback: None,
                });
            }
        }
        let flush_elapsed = flush_started.elapsed();
        let trace = ImportTrace {
            height,
            tx_count: txs.len(),
            update_count,
            backpressure_elapsed,
            prepare_elapsed,
            apply_elapsed,
            maintenance_elapsed,
            flush_elapsed,
            elapsed: started.elapsed(),
            checkpoint_created: checkpoint.is_some(),
            pruned_undo_entries: maintenance
                .as_ref()
                .map(|report| report.pruned_undo_entries)
                .unwrap_or(0),
            backpressure_triggered,
            pending_writes_before_backpressure: pending_before_backpressure,
            flush_performed: should_flush,
            pending_writes_before_flush: sync_before_flush.pending_writes,
            rollback_performed: false,
            rollback_elapsed: Duration::default(),
            restore_verification_elapsed: Duration::default(),
            restore_root_verified: false,
        };
        let mut counters = self.counters.lock().unwrap();
        counters.blocks_imported += 1;
        counters.txs_imported += txs.len() as u64;
        counters.state_updates_applied += update_count;
        counters.import_wall_time += trace.elapsed;
        counters.backpressure_time += trace.backpressure_elapsed;
        counters.prepare_time += trace.prepare_elapsed;
        counters.apply_time += trace.apply_elapsed;
        counters.maintenance_time += trace.maintenance_elapsed;
        counters.flush_time += trace.flush_elapsed;
        if trace.backpressure_triggered {
            counters.backpressure_events += 1;
        }
        if checkpoint.is_some() {
            counters.checkpoints_created += 1;
        }
        if trace.flush_performed {
            counters.flushes_requested += 1;
        }
        counters.undo_entries_pruned += maintenance
            .as_ref()
            .map(|report| report.pruned_undo_entries as u64)
            .unwrap_or(0);

        Ok(ImportResult {
            applied,
            checkpoint,
            maintenance,
            trace,
        })
    }

    pub fn counters(&self) -> PerfCounters {
        self.counters.lock().unwrap().clone()
    }

    pub fn restore_from_checkpoint(
        checkpoint_height: u64,
        checkpoints_root: impl AsRef<std::path::Path>,
        options: crate::QmdbOptions,
        write_options: WriteOptions,
        maintenance: Option<MaintenanceConfig>,
    ) -> Result<Self> {
        let backend =
            NodeBackend::restore_checkpoint_at_height(checkpoints_root, checkpoint_height, options)?;
        Ok(Self::new(backend, write_options, maintenance))
    }

    pub fn replay_blocks(&self, blocks: &[ReplayBlock]) -> Result<Vec<ImportResult>> {
        let mut results = Vec::with_capacity(blocks.len());
        for block in blocks {
            if let Some(expected_prior_root) = block.expected_prior_root {
                let current_root = self.backend.store().db().merkle_root()?;
                if current_root != expected_prior_root {
                    return Err(crate::QmdbError::Corruption(
                        "replay root continuity check failed before apply",
                    ));
                }
            }
            results.push(self.import_block(block.height, &block.txs)?);
            if let Some(expected_result_root) = block.expected_result_root {
                let current_root = self.backend.store().db().merkle_root()?;
                if current_root != expected_result_root {
                    return Err(crate::QmdbError::Corruption(
                        "replay root continuity check failed after apply",
                    ));
                }
            }
        }
        Ok(results)
    }

    pub fn restore_and_replay_from_checkpoint(
        checkpoint_height: u64,
        checkpoints_root: impl AsRef<std::path::Path>,
        blocks: &[ReplayBlock],
        options: crate::QmdbOptions,
        write_options: WriteOptions,
        maintenance: Option<MaintenanceConfig>,
    ) -> Result<(Self, Vec<ImportResult>)> {
        let checkpoints_root = checkpoints_root.as_ref().to_path_buf();
        let pipeline = Self::restore_from_checkpoint(
            checkpoint_height,
            &checkpoints_root,
            options,
            write_options,
            maintenance,
        )?;
        let checkpoint_root = pipeline.backend.store().db().merkle_root()?;
        let checkpoint_dir = checkpoints_root.join(format!("block-{checkpoint_height:020}"));
        let snapshot_meta = std::fs::read_to_string(checkpoint_dir.join("snapshot.meta"))?;
        let expected_root = snapshot_meta
            .lines()
            .find_map(|line| line.strip_prefix("merkle_root="))
            .and_then(crate::merkle::from_hex)
            .ok_or(crate::QmdbError::Corruption(
                "invalid checkpoint snapshot root encoding",
            ))?;
        let verify_started = Instant::now();
        if checkpoint_root != expected_root {
            return Err(crate::QmdbError::Corruption(
                "restored checkpoint root does not match checkpoint manifest",
            ));
        }
        let verify_elapsed = verify_started.elapsed();
        let mut results = pipeline.replay_blocks(blocks)?;
        if let Some(first) = results.first_mut() {
            first.trace.restore_verification_elapsed = verify_elapsed;
            first.trace.restore_root_verified = true;
        }
        Ok((pipeline, results))
    }
}

#[allow(dead_code)]
fn _ensure_types_used(_store: &BlockchainStore) {}

#[cfg(test)]
mod tests {
    use super::{
        BlockImportPipeline, PipelineBackpressurePolicy, PipelineFlushPolicy, ReplayBlock,
    };
    use crate::blockchain::{IndexedTransaction, StateUpdate};
    use crate::column_family::{CfHandle, ColumnFamily};
    use crate::node::{MaintenanceConfig, MaintenancePhase, NodeBackend};
    use crate::overlay::PendingStateOverlay;
    use crate::{QmdbOptions, Result, WriteOptions};
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn test_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("qmdb-pipeline-{name}-{nanos}"))
    }

    #[test]
    fn pipeline_tracks_metrics_and_trace() -> Result<()> {
        let dir = test_dir("metrics");
        let checkpoints = dir.join("checkpoints");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let pipeline = BlockImportPipeline::new(
            backend,
            WriteOptions::default(),
            Some(MaintenanceConfig {
                interval: Duration::from_millis(10),
                auto_compact: true,
                checkpoint_dir: Some(checkpoints),
                prune_undo_keep_recent_blocks: Some(4),
            }),
        );

        let result = pipeline.import_block(
            1,
            &[IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![
                    StateUpdate {
                        key: b"acct:alice".to_vec(),
                        value: Some(b"100".to_vec()),
                    },
                    StateUpdate {
                        key: b"acct:bob".to_vec(),
                        value: Some(b"50".to_vec()),
                    },
                ],
            }],
        )?;
        assert_eq!(result.trace.height, 1);
        assert_eq!(result.trace.tx_count, 1);
        assert_eq!(result.trace.update_count, 2);
        assert!(result.trace.elapsed.as_nanos() > 0);
        assert!(result.trace.prepare_elapsed.as_nanos() > 0);
        assert!(result.trace.apply_elapsed.as_nanos() > 0);
        assert!(result.trace.maintenance_elapsed.as_nanos() > 0);
        assert!(!result.trace.flush_performed);
        assert!(result
            .maintenance
            .as_ref()
            .unwrap()
            .phases
            .contains(&MaintenancePhase::Checkpoint));

        let counters = pipeline.counters();
        assert_eq!(counters.blocks_imported, 1);
        assert_eq!(counters.txs_imported, 1);
        assert_eq!(counters.state_updates_applied, 2);
        assert_eq!(counters.checkpoints_created, 1);

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn pipeline_flush_policy_flushes_group_commit_writes() -> Result<()> {
        let dir = test_dir("flush-policy");
        let backend = NodeBackend::open(
            &dir,
            QmdbOptions {
                sync_batch_size: 64,
                ..QmdbOptions::for_group_commit_blockchain()
            },
        )?;
        let pipeline = BlockImportPipeline::new(
            backend,
            WriteOptions::new()
                .sync_wal(true)
                .sync_value_log(true)
                .sync_batch_size(64),
            None,
        )
        .with_flush_policy(PipelineFlushPolicy {
            flush_on_block_boundary: false,
            flush_pending_writes_threshold: Some(1),
        });

        let result = pipeline.import_block(
            1,
            &[IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"100".to_vec()),
                }],
            }],
        )?;

        assert!(result.trace.flush_performed);
        assert!(result.trace.pending_writes_before_flush >= 1);
        assert_eq!(pipeline.backend().store().db().sync_stats().pending_writes, 0);
        assert_eq!(pipeline.counters().flushes_requested, 1);

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn pipeline_backpressure_policy_forces_flush_when_pending_grows() -> Result<()> {
        let dir = test_dir("backpressure-policy");
        let backend = NodeBackend::open(
            &dir,
            QmdbOptions {
                sync_batch_size: 64,
                ..QmdbOptions::for_group_commit_blockchain()
            },
        )?;
        let store = backend.store();
        store.apply_block(
            1,
            &[IndexedTransaction {
                tx_id: b"seed".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:seed".to_vec(),
                    value: Some(b"1".to_vec()),
                }],
            }],
            WriteOptions::new()
                .sync_wal(true)
                .sync_value_log(true)
                .sync_batch_size(64),
        )?;
        assert!(store.db().sync_stats().pending_writes >= 1);

        let pipeline = BlockImportPipeline::new(
            backend,
            WriteOptions::new()
                .sync_wal(true)
                .sync_value_log(true)
                .sync_batch_size(64),
            None,
        )
        .with_backpressure_policy(PipelineBackpressurePolicy {
            max_pending_writes: Some(1),
            sleep_on_backpressure: Duration::default(),
            force_flush: true,
        });

        let result = pipeline.import_block(
            2,
            &[IndexedTransaction {
                tx_id: b"tx-2".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"100".to_vec()),
                }],
            }],
        )?;

        assert!(result.trace.backpressure_triggered);
        assert!(result.trace.pending_writes_before_backpressure >= 1);
        assert_eq!(pipeline.counters().backpressure_events, 1);

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn pipeline_can_restore_and_replay_from_checkpoint() -> Result<()> {
        let dir = test_dir("replay");
        let checkpoints = dir.join("checkpoints");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let pipeline = BlockImportPipeline::new(
            backend,
            WriteOptions::default(),
            Some(MaintenanceConfig {
                interval: Duration::from_millis(10),
                auto_compact: false,
                checkpoint_dir: Some(checkpoints.clone()),
                prune_undo_keep_recent_blocks: None,
            }),
        );

        let mut overlay = PendingStateOverlay::new();
        overlay.apply_update(StateUpdate {
            key: b"acct:alice".to_vec(),
            value: Some(b"100".to_vec()),
        });
        let tx1 = overlay.materialize_as_tx(b"overlay-1".to_vec());
        pipeline.import_block(1, &[tx1])?;

        let block2 = ReplayBlock {
            height: 2,
            txs: vec![IndexedTransaction {
                tx_id: b"tx-2".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"125".to_vec()),
                }],
            }],
            expected_prior_root: None,
            expected_result_root: None,
        };
        pipeline.import_block(block2.height, &block2.txs)?;

        let block3 = ReplayBlock {
            height: 3,
            txs: vec![IndexedTransaction {
                tx_id: b"tx-3".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:bob".to_vec(),
                    value: Some(b"75".to_vec()),
                }],
            }],
            expected_prior_root: Some(pipeline.backend().store().db().merkle_root()?),
            expected_result_root: None,
        };
        let (restored, results) = BlockImportPipeline::restore_and_replay_from_checkpoint(
            2,
            &checkpoints,
            &[block3],
            QmdbOptions::for_high_throughput_blockchain(),
            WriteOptions::default(),
            None,
        )?;

        assert_eq!(results.len(), 1);
        assert!(results[0].trace.restore_root_verified);
        assert_eq!(restored.backend().store().current_height()?, 3);
        assert_eq!(restored.backend().store().db().get(b"acct:alice")?, b"125");
        assert_eq!(restored.backend().store().db().get(b"acct:bob")?, b"75");

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn replay_detects_root_discontinuity() -> Result<()> {
        let dir = test_dir("root-check");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let pipeline = BlockImportPipeline::new(backend, WriteOptions::default(), None);

        let block = ReplayBlock {
            height: 1,
            txs: vec![IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"1".to_vec()),
                }],
            }],
            expected_prior_root: Some([9u8; 32]),
            expected_result_root: None,
        };
        assert!(pipeline.replay_blocks(&[block]).is_err());

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn traced_import_reports_failure_and_rollback() -> Result<()> {
        let dir = test_dir("failure-trace");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let pipeline = BlockImportPipeline::new(backend, WriteOptions::default(), None);

        pipeline.import_block(
            1,
            &[IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"1".to_vec()),
                }],
            }],
        )?;

        let failure = pipeline
            .import_block_traced(
                3,
                &[IndexedTransaction {
                    tx_id: b"tx-3".to_vec(),
                    updates: vec![StateUpdate {
                        key: b"acct:bob".to_vec(),
                        value: Some(b"2".to_vec()),
                    }],
                }],
            )
            .unwrap_err();
        assert_eq!(failure.height, 3);
        assert_eq!(failure.stage, super::ImportStage::Prepare);
        assert!(failure.message.contains("unexpected block height"));
        assert_eq!(failure.trace.height, 3);
        assert_eq!(failure.trace.tx_count, 1);
        assert!(failure.rollback.is_none());

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn restore_checkpoint_detects_root_mismatch() -> Result<()> {
        let dir = test_dir("restore-mismatch");
        let checkpoints = dir.join("checkpoints");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let pipeline = BlockImportPipeline::new(
            backend,
            WriteOptions::default(),
            Some(MaintenanceConfig {
                interval: Duration::from_millis(10),
                auto_compact: false,
                checkpoint_dir: Some(checkpoints.clone()),
                prune_undo_keep_recent_blocks: None,
            }),
        );

        pipeline.import_block(
            1,
            &[IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"100".to_vec()),
                }],
            }],
        )?;

        let checkpoint_meta = checkpoints
            .join("block-00000000000000000001")
            .join("snapshot.meta");
        let original = std::fs::read_to_string(&checkpoint_meta)?;
        let corrupted = original.replacen("merkle_root=", "merkle_root=00", 1);
        std::fs::write(&checkpoint_meta, corrupted)?;

        let restored = BlockImportPipeline::restore_and_replay_from_checkpoint(
            1,
            &checkpoints,
            &[],
            QmdbOptions::for_high_throughput_blockchain(),
            WriteOptions::default(),
            None,
        );
        assert!(restored.is_err());

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn column_family_checkpoint_and_restore_roundtrip() -> Result<()> {
        let dir = test_dir("cf-restore");
        let checkpoint_dir = dir.join("cf-checkpoint");
        let backend = NodeBackend::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let store = backend.store();
        let accounts = CfHandle::new(store.db(), ColumnFamily::Account);

        accounts.put(b"user-1", b"balance=10")?;
        accounts.put(b"user-2", b"balance=20")?;
        let stats = accounts.checkpoint(&checkpoint_dir)?;
        assert_eq!(stats.entries, 2);

        let restore_dir = test_dir("cf-restore-target");
        let restore_backend =
            NodeBackend::open(&restore_dir, QmdbOptions::for_high_throughput_blockchain())?;
        let restore_store = restore_backend.store();
        let restore_accounts = CfHandle::new(restore_store.db(), ColumnFamily::Account);
        let manifest = restore_accounts.restore_from_checkpoint(&checkpoint_dir)?;
        assert_eq!(manifest.entries, 2);
        assert_eq!(restore_accounts.get(b"user-1")?, b"balance=10");
        assert_eq!(restore_accounts.stats()?.entries, 2);

        std::fs::remove_dir_all(dir).ok();
        std::fs::remove_dir_all(restore_dir).ok();
        Ok(())
    }
}
