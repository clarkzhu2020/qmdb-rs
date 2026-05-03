use qmdb::blockchain::{IndexedTransaction, StateUpdate};
use qmdb::node::{FlushConfig, MaintenanceConfig, NodeBackend};
use qmdb::pipeline::{BlockImportPipeline, PipelineBackpressurePolicy, PipelineFlushPolicy};
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const BLOCKS: u64 = 4;
const TXS_PER_BLOCK: u64 = 20;
const UPDATES_PER_TX: u64 = 3;
const POINT_READS: u64 = 500;

fn main() -> Result<()> {
    let profiles = [
        BenchmarkProfile {
            name: "throughput",
            root: PathBuf::from("./examples-data/benchmark-throughput"),
            checkpoints: PathBuf::from("./examples-data/benchmark-throughput-checkpoints"),
            options: QmdbOptions::for_high_throughput_blockchain(),
            write_options: WriteOptions::new().sync_wal(false).sync_value_log(false),
            flush_worker: None,
            flush_policy: PipelineFlushPolicy::default(),
            backpressure_policy: PipelineBackpressurePolicy::default(),
        },
        BenchmarkProfile {
            name: "durable",
            root: PathBuf::from("./examples-data/benchmark-durable"),
            checkpoints: PathBuf::from("./examples-data/benchmark-durable-checkpoints"),
            options: QmdbOptions::for_durable_blockchain(),
            write_options: WriteOptions::new().sync_wal(true).sync_value_log(true),
            flush_worker: None,
            flush_policy: PipelineFlushPolicy::for_durable_blocks(),
            backpressure_policy: PipelineBackpressurePolicy::default(),
        },
        BenchmarkProfile {
            name: "group_commit",
            root: PathBuf::from("./examples-data/benchmark-group-commit"),
            checkpoints: PathBuf::from("./examples-data/benchmark-group-commit-checkpoints"),
            options: QmdbOptions::for_group_commit_blockchain(),
            write_options: WriteOptions::new()
                .sync_wal(true)
                .sync_value_log(true)
                .sync_batch_size(16),
            flush_worker: Some(FlushConfig {
                interval: Duration::from_millis(25),
            }),
            flush_policy: PipelineFlushPolicy::for_group_commit(16),
            backpressure_policy: PipelineBackpressurePolicy::adaptive_for_group_commit(32),
        },
    ];

    println!("name,blocks,txs,updates,import_secs,txs_per_sec,reads_per_sec,checkpoint_ms,backpressure_ms,prepare_ms,apply_ms,maintenance_ms,flush_ms,backpressure_events,flushes,final_root");
    for profile in profiles {
        let report = run_profile(profile)?;
        println!(
            "{},{},{},{},{:.3},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{},{},{}",
            report.name,
            report.blocks,
            report.txs,
            report.updates,
            report.import_secs,
            report.txs_per_sec,
            report.reads_per_sec,
            report.checkpoint_ms,
            report.backpressure_ms,
            report.prepare_ms,
            report.apply_ms,
            report.maintenance_ms,
            report.flush_ms,
            report.backpressure_events,
            report.flushes,
            qmdb::merkle::to_hex(report.final_root)
        );
    }

    println!();
    println!("Use this harness as the shared workload baseline before adding RocksDB side-by-side runs.");
    Ok(())
}

#[derive(Clone)]
struct BenchmarkProfile {
    name: &'static str,
    root: PathBuf,
    checkpoints: PathBuf,
    options: QmdbOptions,
    write_options: WriteOptions,
    flush_worker: Option<FlushConfig>,
    flush_policy: PipelineFlushPolicy,
    backpressure_policy: PipelineBackpressurePolicy,
}

struct BenchmarkReport {
    name: &'static str,
    blocks: u64,
    txs: u64,
    updates: u64,
    import_secs: f64,
    txs_per_sec: f64,
    reads_per_sec: f64,
    checkpoint_ms: f64,
    backpressure_ms: f64,
    prepare_ms: f64,
    apply_ms: f64,
    maintenance_ms: f64,
    flush_ms: f64,
    backpressure_events: u64,
    flushes: u64,
    final_root: [u8; 32],
}

fn run_profile(profile: BenchmarkProfile) -> Result<BenchmarkReport> {
    let _ = std::fs::remove_dir_all(&profile.root);
    let _ = std::fs::remove_dir_all(&profile.checkpoints);

    let backend = NodeBackend::open(&profile.root, profile.options.clone())?;
    let flush_worker = profile
        .flush_worker
        .clone()
        .map(|config| backend.start_flush_worker(config));
    let pipeline = BlockImportPipeline::new(
        backend,
        profile.write_options,
        Some(MaintenanceConfig {
            interval: Duration::from_secs(3600),
            auto_compact: false,
            checkpoint_dir: None,
            prune_undo_keep_recent_blocks: Some(16),
        }),
    )
    .with_flush_policy(profile.flush_policy)
    .with_backpressure_policy(profile.backpressure_policy);

    let import_started = Instant::now();
    for height in 1..=BLOCKS {
        let block = build_block(height);
        pipeline.import_block(height, &block)?;
    }
    let import_elapsed = import_started.elapsed();

    let checkpoint_started = Instant::now();
    let _checkpoint = pipeline
        .backend()
        .store()
        .create_height_checkpoint(&profile.checkpoints)?;
    let checkpoint_elapsed = checkpoint_started.elapsed();

    let store = pipeline.backend().store();
    let db = store.db();
    let read_started = Instant::now();
    for idx in 0..POINT_READS {
        let key = format!("acct:{:08}", idx % (BLOCKS * TXS_PER_BLOCK));
        let _ = db.get(key.as_bytes())?;
    }
    let read_elapsed = read_started.elapsed();
    let final_root = db.merkle_root()?;

    let txs = BLOCKS * TXS_PER_BLOCK;
    let updates = txs * UPDATES_PER_TX;
    let counters = pipeline.counters();
    if let Some(worker) = flush_worker {
        worker.stop();
    }
    Ok(BenchmarkReport {
        name: profile.name,
        blocks: BLOCKS,
        txs,
        updates,
        import_secs: import_elapsed.as_secs_f64(),
        txs_per_sec: txs as f64 / import_elapsed.as_secs_f64(),
        reads_per_sec: POINT_READS as f64 / read_elapsed.as_secs_f64(),
        checkpoint_ms: checkpoint_elapsed.as_secs_f64() * 1000.0,
        backpressure_ms: counters.backpressure_time.as_secs_f64() * 1000.0,
        prepare_ms: counters.prepare_time.as_secs_f64() * 1000.0,
        apply_ms: counters.apply_time.as_secs_f64() * 1000.0,
        maintenance_ms: counters.maintenance_time.as_secs_f64() * 1000.0,
        flush_ms: counters.flush_time.as_secs_f64() * 1000.0,
        backpressure_events: counters.backpressure_events,
        flushes: counters.flushes_requested,
        final_root,
    })
}

fn build_block(height: u64) -> Vec<IndexedTransaction> {
    let mut txs = Vec::with_capacity(TXS_PER_BLOCK as usize);
    for tx_index in 0..TXS_PER_BLOCK {
        let mut updates = Vec::with_capacity(UPDATES_PER_TX as usize);
        for update_index in 0..UPDATES_PER_TX {
            let account_id = ((height - 1) * TXS_PER_BLOCK + tx_index + update_index) % 50_000;
            updates.push(StateUpdate {
                key: format!("acct:{account_id:08}").into_bytes(),
                value: Some(
                    format!(
                        "balance={}",
                        1_000_000u64 + height * 100 + tx_index * 10 + update_index
                    )
                    .into_bytes(),
                ),
            });
        }

        txs.push(IndexedTransaction {
            tx_id: format!("tx-{height:08}-{tx_index:08}").into_bytes(),
            updates,
        });
    }
    txs
}
