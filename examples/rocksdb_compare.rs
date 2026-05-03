use qmdb::blockchain::{IndexedTransaction, StateUpdate};
use qmdb::compare::{EngineBenchmarkRow, EngineComparison};
use qmdb::node::{FlushConfig, MaintenanceConfig, NodeBackend};
use qmdb::pipeline::{
    BlockImportPipeline, PipelineBackpressurePolicy, PipelineFlushPolicy,
};
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const BLOCKS: u64 = 4;
const TXS_PER_BLOCK: u64 = 20;
const UPDATES_PER_TX: u64 = 3;
const POINT_READS: u64 = 500;

fn main() -> Result<()> {
    let qmdb_report = run_qmdb_baseline()?;
    let output_dir = PathBuf::from("./examples-data/rocksdb-compare-report");
    let _ = std::fs::remove_dir_all(&output_dir);
    std::fs::create_dir_all(&output_dir)?;
    let qmdb_row = report_to_row("QMDB", &qmdb_report);
    std::fs::write(
        output_dir.join("qmdb-baseline.csv"),
        format!(
            "{}\n{}\n",
            EngineBenchmarkRow::csv_header(),
            qmdb_row.to_csv_line()
        ),
    )?;

    println!("engine,import_secs,txs_per_sec,reads_per_sec,checkpoint_ms,backpressure_ms,prepare_ms,apply_ms,maintenance_ms,flush_ms,backpressure_events,flushes,root_like");
    println!(
        "QMDB,{:.3},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{},{},{}",
        qmdb_report.import_secs,
        qmdb_report.txs_per_sec,
        qmdb_report.reads_per_sec,
        qmdb_report.checkpoint_ms,
        qmdb_report.backpressure_ms,
        qmdb_report.prepare_ms,
        qmdb_report.apply_ms,
        qmdb_report.maintenance_ms,
        qmdb_report.flush_ms,
        qmdb_report.backpressure_events,
        qmdb_report.flushes,
        qmdb_report.root_like
    );

    println!();
    println!("RocksDB compare hook is scaffolded but not executed in this offline workspace.");
    println!("QMDB baseline CSV written to {}", output_dir.join("qmdb-baseline.csv").display());

    let rocks_manual = output_dir.join("rocksdb-manual.csv");
    if rocks_manual.exists() {
        let manual = std::fs::read_to_string(&rocks_manual)?;
        if let Some(line) = manual.lines().find(|line| !line.starts_with("engine,")) {
            let rocks_row = EngineBenchmarkRow::from_csv_line(line)?;
            let comparison = EngineComparison {
                baseline: qmdb_row,
                candidate: rocks_row,
            };
            let markdown = comparison.to_markdown();
            std::fs::write(output_dir.join("comparison.md"), &markdown)?;
            println!("Loaded RocksDB manual row and wrote markdown report:");
            println!("{}", markdown);
        }
    } else {
        std::fs::write(
            &rocks_manual,
            format!(
                "{}\nRocksDB,0,0,0,0,0,0,0,0,0,0,0,placeholder\n",
                EngineBenchmarkRow::csv_header()
            ),
        )?;
        println!(
            "Fill {} with a real RocksDB benchmark row to generate comparison.md on the next run.",
            rocks_manual.display()
        );
    }
    Ok(())
}

struct CompareReport {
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
    root_like: String,
}

fn run_qmdb_baseline() -> Result<CompareReport> {
    let root = PathBuf::from("./examples-data/rocksdb-compare-qmdb");
    let checkpoints = PathBuf::from("./examples-data/rocksdb-compare-qmdb-checkpoints");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&checkpoints);

    let backend = NodeBackend::open(&root, QmdbOptions::for_group_commit_blockchain())?;
    let flush_worker = backend.start_flush_worker(FlushConfig {
        interval: Duration::from_millis(25),
    });
    let pipeline = BlockImportPipeline::new(
        backend,
        WriteOptions::new()
            .sync_wal(true)
            .sync_value_log(true)
            .sync_batch_size(16),
        Some(MaintenanceConfig {
            interval: Duration::from_secs(3600),
            auto_compact: false,
            checkpoint_dir: None,
            prune_undo_keep_recent_blocks: Some(16),
        }),
    )
    .with_flush_policy(PipelineFlushPolicy::for_group_commit(16))
    .with_backpressure_policy(PipelineBackpressurePolicy::adaptive_for_group_commit(32));

    let import_started = Instant::now();
    for height in 1..=BLOCKS {
        pipeline.import_block(height, &build_block(height))?;
    }
    let import_elapsed = import_started.elapsed();

    let checkpoint_started = Instant::now();
    let checkpoint = pipeline
        .backend()
        .store()
        .create_height_checkpoint(&checkpoints)?;
    let checkpoint_elapsed = checkpoint_started.elapsed();

    let store = pipeline.backend().store();
    let db = store.db();
    let read_started = Instant::now();
    for idx in 0..POINT_READS {
        let key = format!("acct:{:08}", idx % (BLOCKS * TXS_PER_BLOCK));
        let _ = db.get(key.as_bytes())?;
    }
    let read_elapsed = read_started.elapsed();
    let counters = pipeline.counters();
    flush_worker.stop();

    let txs = BLOCKS * TXS_PER_BLOCK;
    Ok(CompareReport {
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
        root_like: qmdb::merkle::to_hex(checkpoint.state_root),
    })
}

fn report_to_row(engine: &str, report: &CompareReport) -> EngineBenchmarkRow {
    EngineBenchmarkRow {
        engine: engine.to_string(),
        import_secs: report.import_secs,
        txs_per_sec: report.txs_per_sec,
        reads_per_sec: report.reads_per_sec,
        checkpoint_ms: report.checkpoint_ms,
        backpressure_ms: report.backpressure_ms,
        prepare_ms: report.prepare_ms,
        apply_ms: report.apply_ms,
        maintenance_ms: report.maintenance_ms,
        flush_ms: report.flush_ms,
        backpressure_events: report.backpressure_events,
        flushes: report.flushes,
        root_like: report.root_like.clone(),
    }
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
