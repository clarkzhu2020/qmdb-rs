use qmdb::blockchain::{IndexedTransaction, StateUpdate};
use qmdb::node::{FlushConfig, NodeBackend};
use qmdb::pipeline::{BlockImportPipeline, PipelineBackpressurePolicy, PipelineFlushPolicy};
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const BLOCKS: u64 = 24;
const TXS_PER_BLOCK: u64 = 24;
const UPDATES_PER_TX: u64 = 4;
const CHECKPOINT_EVERY: u64 = 6;

fn main() -> Result<()> {
    let root = PathBuf::from("./examples-data/soak-benchmark");
    let checkpoints = PathBuf::from("./examples-data/soak-benchmark-checkpoints");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&checkpoints);

    let backend = NodeBackend::open(&root, QmdbOptions::for_group_commit_blockchain())?;
    let flush_worker = backend.start_flush_worker(FlushConfig {
        interval: Duration::from_millis(20),
    });
    let pipeline = BlockImportPipeline::new(
        backend,
        WriteOptions::new()
            .sync_wal(true)
            .sync_value_log(true)
            .sync_batch_size(16),
        None,
    )
    .with_flush_policy(PipelineFlushPolicy::for_group_commit(16))
    .with_backpressure_policy(PipelineBackpressurePolicy::adaptive_for_group_commit(32));

    let started = Instant::now();
    let mut slowest_block = Duration::default();
    let mut checkpoints_created = 0u64;
    for height in 1..=BLOCKS {
        let block_started = Instant::now();
        let result = pipeline.import_block(height, &build_block(height))?;
        slowest_block = slowest_block.max(block_started.elapsed());

        if height % CHECKPOINT_EVERY == 0 {
            pipeline
                .backend()
                .store()
                .create_height_checkpoint(&checkpoints)?;
            checkpoints_created += 1;
        }

        if result.trace.backpressure_triggered || result.trace.flush_performed {
            println!(
                "block={} backpressure={} flush={} apply_ms={:.2}",
                height,
                result.trace.backpressure_triggered,
                result.trace.flush_performed,
                result.trace.apply_elapsed.as_secs_f64() * 1000.0
            );
        }
    }
    let elapsed = started.elapsed();
    let counters = pipeline.counters();
    let sync_stats = pipeline.backend().store().db().sync_stats();
    let root_hex = qmdb::merkle::to_hex(pipeline.backend().store().db().merkle_root()?);
    flush_worker.stop();

    println!("blocks={BLOCKS}");
    println!("txs={}", BLOCKS * TXS_PER_BLOCK);
    println!("updates={}", BLOCKS * TXS_PER_BLOCK * UPDATES_PER_TX);
    println!("elapsed_secs={:.3}", elapsed.as_secs_f64());
    println!("avg_txs_per_sec={:.2}", counters.txs_per_second());
    println!(
        "slowest_block_ms={:.2}",
        slowest_block.as_secs_f64() * 1000.0
    );
    println!("checkpoints_created={checkpoints_created}");
    println!(
        "backpressure_events={}, flushes_requested={}",
        counters.backpressure_events, counters.flushes_requested
    );
    println!(
        "sync_flush_count={}, sync_flushed_writes={}",
        sync_stats.flush_count, sync_stats.flushed_writes
    );
    println!("final_root={root_hex}");
    Ok(())
}

fn build_block(height: u64) -> Vec<IndexedTransaction> {
    let mut txs = Vec::with_capacity(TXS_PER_BLOCK as usize);
    for tx_index in 0..TXS_PER_BLOCK {
        let mut updates = Vec::with_capacity(UPDATES_PER_TX as usize);
        for update_index in 0..UPDATES_PER_TX {
            let account_id = ((height - 1) * TXS_PER_BLOCK + tx_index + update_index) % 100_000;
            updates.push(StateUpdate {
                key: format!("acct:{account_id:08}").into_bytes(),
                value: Some(
                    format!(
                        "balance={}",
                        5_000_000u64 + height * 100 + tx_index * 10 + update_index
                    )
                    .into_bytes(),
                ),
            });
        }
        txs.push(IndexedTransaction {
            tx_id: format!("soak-{height:08}-{tx_index:08}").into_bytes(),
            updates,
        });
    }
    txs
}
