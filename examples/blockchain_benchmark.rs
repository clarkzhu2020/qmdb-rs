use qmdb::blockchain::StateUpdate;
use qmdb::node::{MaintenanceConfig, NodeBackend};
use qmdb::overlay::PendingStateOverlay;
use qmdb::pipeline::BlockImportPipeline;
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::time::Duration;

const BLOCKS: u64 = 50;
const TXS_PER_BLOCK: u64 = 200;
const UPDATES_PER_TX: u64 = 4;

fn main() -> Result<()> {
    let _ = std::fs::remove_dir_all("./examples-data/blockchain-benchmark");
    let _ = std::fs::remove_dir_all("./examples-data/blockchain-benchmark-checkpoints");

    let backend = NodeBackend::open(
        "./examples-data/blockchain-benchmark",
        QmdbOptions::for_high_throughput_blockchain(),
    )?;
    let pipeline = BlockImportPipeline::new(
        backend,
        WriteOptions::new().sync_wal(false).sync_value_log(false),
        Some(MaintenanceConfig {
            interval: Duration::from_secs(60),
            auto_compact: true,
            checkpoint_dir: Some("./examples-data/blockchain-benchmark-checkpoints".into()),
            prune_undo_keep_recent_blocks: Some(16),
        }),
    );

    let mut overlay = PendingStateOverlay::new();
    overlay.apply_updates(&[
        StateUpdate {
            key: b"acct:warmup-a".to_vec(),
            value: Some(b"balance=1000000".to_vec()),
        },
        StateUpdate {
            key: b"acct:warmup-b".to_vec(),
            value: Some(b"balance=1000000".to_vec()),
        },
    ]);
    let warmup_tx = overlay.materialize_as_tx(b"overlay-warmup".to_vec());
    pipeline.import_block(1, &[warmup_tx])?;
    overlay.clear();

    for height in 2..=BLOCKS + 1 {
        let block = build_block(height);
        pipeline.import_block(height, &block)?;
    }

    let counters = pipeline.counters();
    println!("benchmark blocks = {}", counters.blocks_imported);
    println!("benchmark txs = {}", counters.txs_imported);
    println!("benchmark avg_txs_per_block = {:.2}", counters.avg_txs_per_block());
    println!("benchmark txs_per_second = {:.2}", counters.txs_per_second());
    println!(
        "benchmark updates_per_second = {:.2}",
        counters.updates_per_second()
    );
    println!("benchmark checkpoints_created = {}", counters.checkpoints_created);
    println!("benchmark undo_entries_pruned = {}", counters.undo_entries_pruned);
    println!("final_height = {}", pipeline.backend().store().current_height()?);
    println!(
        "final_root = {}",
        qmdb::merkle::to_hex(pipeline.backend().store().db().merkle_root()?)
    );
    println!();
    println!("targeted advantages vs RocksDB in this benchmark shape:");
    println!("1. Built-in state root generation without an extra Merkle layer.");
    println!("2. Built-in block rollback, height checkpoints, and undo pruning.");
    println!("3. Built-in pending overlay and block import pipeline.");
    println!("4. Segment-aware WAL/value-log tuned for append-heavy chain state.");
    println!();
    println!("For an honest raw-performance claim over RocksDB, run both engines on the same machine, dataset, sync policy, and checkpoint cadence.");
    Ok(())
}

fn build_block(height: u64) -> Vec<qmdb::blockchain::IndexedTransaction> {
    let mut txs = Vec::with_capacity(TXS_PER_BLOCK as usize);
    for tx_index in 0..TXS_PER_BLOCK {
        let mut updates = Vec::with_capacity(UPDATES_PER_TX as usize);
        for update_index in 0..UPDATES_PER_TX {
            let account_id = (height * TXS_PER_BLOCK + tx_index + update_index) % 10_000;
            updates.push(StateUpdate {
                key: format!("acct:{account_id:08}").into_bytes(),
                value: Some(
                    format!(
                        "balance={}",
                        1_000_000u64 + height * 10 + tx_index + update_index
                    )
                    .into_bytes(),
                ),
            });
        }
        txs.push(qmdb::blockchain::IndexedTransaction {
            tx_id: format!("tx-{height:08}-{tx_index:08}").into_bytes(),
            updates,
        });
    }
    txs
}
