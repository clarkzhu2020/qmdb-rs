use std::time::Duration;

use qmdb::blockchain::{IndexedTransaction, StateUpdate};
use qmdb::node::{MaintenanceConfig, NodeBackend};
use qmdb::{QmdbOptions, Result, WriteOptions};

fn main() -> Result<()> {
    let _ = std::fs::remove_dir_all("./examples-data/node-worker");
    let _ = std::fs::remove_dir_all("./examples-data/node-worker-checkpoints");

    let backend = NodeBackend::open(
        "./examples-data/node-worker",
        QmdbOptions::for_high_throughput_blockchain(),
    )?;
    let worker = backend.start_maintenance_worker(MaintenanceConfig {
        interval: Duration::from_millis(200),
        auto_compact: true,
        checkpoint_dir: Some("./examples-data/node-worker-checkpoints".into()),
        prune_undo_keep_recent_blocks: Some(1),
    });

    let store = backend.store();
    store.apply_block(
        1,
        &[IndexedTransaction {
            tx_id: b"worker-tx-1".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:worker".to_vec(),
                value: Some(b"balance=500".to_vec()),
            }],
        }],
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;

    std::thread::sleep(Duration::from_millis(500));
    worker.stop();

    let report = backend.run_maintenance_cycle(&MaintenanceConfig {
        interval: Duration::from_millis(200),
        auto_compact: true,
        checkpoint_dir: Some("./examples-data/node-worker-checkpoints".into()),
        prune_undo_keep_recent_blocks: Some(1),
    })?;
    let checkpoint = report.checkpoint.unwrap();
    println!(
        "worker checkpoint height={} path={}",
        checkpoint.height,
        checkpoint.path.display()
    );
    let restored = NodeBackend::restore_checkpoint_at_height(
        "./examples-data/node-worker-checkpoints",
        checkpoint.height,
        QmdbOptions::for_high_throughput_blockchain(),
    )?;
    println!("restored height={}", restored.store().current_height()?);
    println!(
        "maintenance phases={:?}, pruned_undo_entries={}",
        report.phases, report.pruned_undo_entries
    );
    println!("stats={:?}", store.db().stats());
    Ok(())
}
