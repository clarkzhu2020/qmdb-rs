use qmdb::blockchain::{IndexedTransaction, StateUpdate};
use qmdb::column_family::{CfHandle, CfMaintenancePlan, CfMaintenancePolicy, ColumnFamily};
use qmdb::node::{FlushConfig, MaintenanceConfig, NodeBackend};
use qmdb::overlay::{LayeredOverlay, MempoolOverlay};
use qmdb::pipeline::{
    BlockImportPipeline, PipelineBackpressurePolicy, PipelineFlushPolicy,
};
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::time::Duration;

fn main() -> Result<()> {
    let _ = std::fs::remove_dir_all("./examples-data/production-node");
    let _ = std::fs::remove_dir_all("./examples-data/production-node-checkpoints");
    let _ = std::fs::remove_dir_all("./examples-data/production-node-cf");

    let backend = NodeBackend::open(
        "./examples-data/production-node",
        QmdbOptions {
            sync_batch_size: 16,
            ..QmdbOptions::for_group_commit_blockchain()
        },
    )?;
    let flush_worker = backend.start_flush_worker(FlushConfig {
        interval: Duration::from_millis(100),
    });

    let pipeline = BlockImportPipeline::new(
        backend,
        WriteOptions::new().sync_wal(true).sync_value_log(true),
        Some(MaintenanceConfig {
            interval: Duration::from_secs(5),
            auto_compact: true,
            checkpoint_dir: Some("./examples-data/production-node-checkpoints".into()),
            prune_undo_keep_recent_blocks: Some(32),
        }),
    )
    .with_flush_policy(PipelineFlushPolicy {
        ..PipelineFlushPolicy::for_durable_blocks()
    })
    .with_backpressure_policy(PipelineBackpressurePolicy::adaptive_for_group_commit(32));

    let mut mempool = MempoolOverlay::new();
    mempool.push_priced_tx(
        b"acct:alice".to_vec(),
        12,
        90,
        IndexedTransaction {
            tx_id: b"tx-alice-12".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"balance=880".to_vec()),
            }],
        },
    );
    mempool.push_priced_tx(
        b"acct:alice".to_vec(),
        13,
        80,
        IndexedTransaction {
            tx_id: b"tx-alice-13".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"balance=860".to_vec()),
            }],
        },
    );
    mempool.push_priced_tx(
        b"acct:bob".to_vec(),
        3,
        120,
        IndexedTransaction {
            tx_id: b"tx-bob-3".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:bob".to_vec(),
                value: Some(b"balance=310".to_vec()),
            }],
        },
    );

    let mut layered = LayeredOverlay::new();
    layered.mempool = mempool.clone();
    let block_txs = layered.select_mempool_batch(3);
    let import = pipeline.import_block(1, &block_txs)?;

    println!(
        "imported height={} txs={} root={}",
        import.applied.height,
        import.applied.tx_count,
        qmdb::merkle::to_hex(import.applied.state_root)
    );
    println!("trace = {:?}", import.trace);

    let store = pipeline.backend().store();
    let accounts = CfHandle::new(store.db(), ColumnFamily::Account);
    accounts.put(b"alice", b"balance=860")?;
    accounts.put(b"bob", b"balance=310")?;
    let cf_report = accounts.run_maintenance(&CfMaintenancePlan {
        checkpoint_root_dir: Some("./examples-data/production-node-cf".into()),
        policy: CfMaintenancePolicy {
            compact_min_entries: Some(2),
            checkpoint_on_scan: true,
        },
    })?;
    println!("account cf checkpoint stats = {:?}", cf_report);

    let health = store.db().health_check()?;
    println!("engine health = {:?}", health);
    println!("sync stats = {:?}", store.db().sync_stats());
    flush_worker.stop();

    Ok(())
}
