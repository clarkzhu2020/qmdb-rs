use std::time::Duration;

#[derive(Debug, Clone, Default)]
pub struct PerfCounters {
    pub blocks_imported: u64,
    pub txs_imported: u64,
    pub state_updates_applied: u64,
    pub checkpoints_created: u64,
    pub undo_entries_pruned: u64,
    pub import_wall_time: Duration,
    pub prepare_time: Duration,
    pub apply_time: Duration,
    pub maintenance_time: Duration,
    pub flush_time: Duration,
    pub flushes_requested: u64,
    pub backpressure_time: Duration,
    pub backpressure_events: u64,
}

impl PerfCounters {
    pub fn avg_txs_per_block(&self) -> f64 {
        if self.blocks_imported == 0 {
            return 0.0;
        }
        self.txs_imported as f64 / self.blocks_imported as f64
    }

    pub fn txs_per_second(&self) -> f64 {
        let secs = self.import_wall_time.as_secs_f64();
        if secs == 0.0 {
            return 0.0;
        }
        self.txs_imported as f64 / secs
    }

    pub fn updates_per_second(&self) -> f64 {
        let secs = self.import_wall_time.as_secs_f64();
        if secs == 0.0 {
            return 0.0;
        }
        self.state_updates_applied as f64 / secs
    }
}
