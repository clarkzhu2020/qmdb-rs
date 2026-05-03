use qmdb::blockchain::{IndexedTransaction, StateUpdate};
use qmdb::compare::{EngineBenchmarkRow, EngineComparison};
use qmdb::node::{MaintenanceConfig, NodeBackend};
use qmdb::pipeline::{
    BlockImportPipeline, PipelineBackpressurePolicy, PipelineFlushPolicy,
};
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[cfg(feature = "rocksdb")]
use rocksdb::{
    checkpoint::Checkpoint, IteratorMode, Options, WriteBatch as RocksWriteBatch,
};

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
    println!("QMDB baseline CSV written to {}", output_dir.join("qmdb-baseline.csv").display());
    run_rocksdb_compare_flow(&output_dir, qmdb_row)?;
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

#[cfg(feature = "rocksdb")]
fn run_rocksdb_compare_flow(output_dir: &std::path::Path, qmdb_row: EngineBenchmarkRow) -> Result<()> {
    let rocks_report = run_rocksdb_benchmark()?;
    let rocks_row = report_to_row("RocksDB", &rocks_report);
    std::fs::write(
        output_dir.join("rocksdb-live.csv"),
        format!(
            "{}\n{}\n",
            EngineBenchmarkRow::csv_header(),
            rocks_row.to_csv_line()
        ),
    )?;
    let comparison = EngineComparison {
        baseline: qmdb_row,
        candidate: rocks_row.clone(),
    };
    let markdown = comparison.to_markdown();
    std::fs::write(output_dir.join("comparison.md"), &markdown)?;
    println!(
        "RocksDB,{:.3},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{},{},{}",
        rocks_report.import_secs,
        rocks_report.txs_per_sec,
        rocks_report.reads_per_sec,
        rocks_report.checkpoint_ms,
        rocks_report.backpressure_ms,
        rocks_report.prepare_ms,
        rocks_report.apply_ms,
        rocks_report.maintenance_ms,
        rocks_report.flush_ms,
        rocks_report.backpressure_events,
        rocks_report.flushes,
        rocks_report.root_like
    );
    println!();
    println!("Generated live RocksDB comparison report:");
    println!("{markdown}");
    Ok(())
}

#[cfg(not(feature = "rocksdb"))]
fn run_rocksdb_compare_flow(output_dir: &std::path::Path, qmdb_row: EngineBenchmarkRow) -> Result<()> {
    println!("RocksDB compare hook is scaffolded but not executed because feature `rocksdb` is disabled.");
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
            println!("{markdown}");
            return Ok(());
        }
    }

    std::fs::write(
        &rocks_manual,
        format!(
            "{}\nRocksDB,0,0,0,0,0,0,0,0,0,0,0,placeholder\n",
            EngineBenchmarkRow::csv_header()
        ),
    )?;
    println!(
        "Fill {} with a real RocksDB benchmark row or rerun with `--features rocksdb`.",
        rocks_manual.display()
    );
    Ok(())
}

#[cfg(feature = "rocksdb")]
fn run_rocksdb_benchmark() -> Result<CompareReport> {
    let root = PathBuf::from("./examples-data/rocksdb-compare-live-rocksdb");
    let checkpoints = PathBuf::from("./examples-data/rocksdb-compare-live-rocksdb-checkpoints");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&checkpoints);

    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_max_open_files(256);
    let db = rocksdb::DB::open(&options, &root).map_err(io_err)?;

    let import_started = Instant::now();
    let mut prepare_time = Duration::default();
    let mut apply_time = Duration::default();
    for height in 1..=BLOCKS {
        let block = build_block(height);
        let prepare_started = Instant::now();
        let mut previous_values = collect_previous_values(&db, &block)?;
        prepare_time += prepare_started.elapsed();

        let apply_started = Instant::now();
        let mut batch = RocksWriteBatch::default();
        let mut shadow: std::collections::HashMap<Vec<u8>, Option<Vec<u8>>> =
            std::collections::HashMap::new();
        let mut undo_seq = 0u64;

        for (tx_index, tx) in block.into_iter().enumerate() {
            batch.put(tx_index_key(&tx.tx_id), encode_tx_index(height, tx_index));
            batch.put(block_tx_key(height, tx_index), tx.tx_id);
            for update in tx.updates {
                let previous = match shadow.get(&update.key) {
                    Some(value) => value.clone(),
                    None => previous_values.remove(&update.key).unwrap_or(None),
                };
                batch.put(
                    undo_key(height, undo_seq, &update.key),
                    encode_undo(previous.clone()),
                );
                undo_seq = undo_seq.saturating_add(1);
                match update.value {
                    Some(value) => {
                        shadow.insert(update.key.clone(), Some(value.clone()));
                        batch.put(update.key, value);
                    }
                    None => {
                        shadow.insert(update.key.clone(), None);
                        batch.delete(update.key);
                    }
                }
            }
        }
        db.write(batch).map_err(io_err)?;
        let root_like = digest_rocksdb(&db)?;
        let mut meta_batch = RocksWriteBatch::default();
        meta_batch.put(b"meta:chain:height", height.to_string().into_bytes());
        meta_batch.put(block_root_key(height), root_like.as_bytes());
        meta_batch.put(block_tx_count_key(height), TXS_PER_BLOCK.to_string().into_bytes());
        db.write(meta_batch).map_err(io_err)?;
        apply_time += apply_started.elapsed();
    }
    let import_elapsed = import_started.elapsed();

    let checkpoint_started = Instant::now();
    std::fs::create_dir_all(&checkpoints)?;
    let checkpoint = Checkpoint::new(&db).map_err(io_err)?;
    checkpoint
        .create_checkpoint(checkpoints.join("snapshot"))
        .map_err(io_err)?;
    let checkpoint_elapsed = checkpoint_started.elapsed();

    let read_started = Instant::now();
    for idx in 0..POINT_READS {
        let key = format!("acct:{:08}", idx % (BLOCKS * TXS_PER_BLOCK));
        let _ = db.get(key.as_bytes()).map_err(io_err)?;
    }
    let read_elapsed = read_started.elapsed();

    let root_like = digest_rocksdb(&db)?;
    let txs = BLOCKS * TXS_PER_BLOCK;
    Ok(CompareReport {
        import_secs: import_elapsed.as_secs_f64(),
        txs_per_sec: txs as f64 / import_elapsed.as_secs_f64(),
        reads_per_sec: POINT_READS as f64 / read_elapsed.as_secs_f64(),
        checkpoint_ms: checkpoint_elapsed.as_secs_f64() * 1000.0,
        backpressure_ms: 0.0,
        prepare_ms: prepare_time.as_secs_f64() * 1000.0,
        apply_ms: apply_time.as_secs_f64() * 1000.0,
        maintenance_ms: 0.0,
        flush_ms: 0.0,
        backpressure_events: 0,
        flushes: BLOCKS * 2,
        root_like,
    })
}

#[cfg(feature = "rocksdb")]
fn digest_rocksdb(db: &rocksdb::DB) -> Result<String> {
    let mut hash = 0x811c9dc5u32;
    for item in db.iterator(IteratorMode::Start) {
        let (key, value) = item.map_err(io_err)?;
        for byte in key.iter().chain(value.iter()) {
            hash ^= u32::from(*byte);
            hash = hash.wrapping_mul(0x01000193);
        }
    }
    Ok(format!("{hash:08x}"))
}

#[cfg(feature = "rocksdb")]
fn collect_previous_values(
    db: &rocksdb::DB,
    txs: &[IndexedTransaction],
) -> Result<std::collections::HashMap<Vec<u8>, Option<Vec<u8>>>> {
    let mut previous_values = std::collections::HashMap::new();
    for key in collect_unique_update_keys(txs) {
        let value = db.get(&key).map_err(io_err)?;
        previous_values.insert(key, value.map(|bytes| bytes.to_vec()));
    }
    Ok(previous_values)
}

#[cfg(feature = "rocksdb")]
fn collect_unique_update_keys(txs: &[IndexedTransaction]) -> Vec<Vec<u8>> {
    let mut seen = std::collections::HashSet::new();
    let mut keys = Vec::new();
    for tx in txs {
        for update in &tx.updates {
            if seen.insert(update.key.clone()) {
                keys.push(update.key.clone());
            }
        }
    }
    keys
}

#[cfg(feature = "rocksdb")]
fn tx_index_key(tx_id: &[u8]) -> Vec<u8> {
    let mut key = b"txidx:".to_vec();
    key.extend_from_slice(tx_id);
    key
}

#[cfg(feature = "rocksdb")]
fn block_tx_key(height: u64, tx_index: usize) -> Vec<u8> {
    format!("blocktx:{height:020}:{tx_index:08}").into_bytes()
}

#[cfg(feature = "rocksdb")]
fn block_root_key(height: u64) -> Vec<u8> {
    format!("blockroot:{height:020}").into_bytes()
}

#[cfg(feature = "rocksdb")]
fn block_tx_count_key(height: u64) -> Vec<u8> {
    format!("blocktxcount:{height:020}").into_bytes()
}

#[cfg(feature = "rocksdb")]
fn undo_key(height: u64, seq: u64, key: &[u8]) -> Vec<u8> {
    let mut undo = format!("undo:{height:020}:{seq:020}:").into_bytes();
    undo.extend_from_slice(key);
    undo
}

#[cfg(feature = "rocksdb")]
fn encode_tx_index(height: u64, tx_index: usize) -> Vec<u8> {
    format!("{height:020}:{tx_index:08}").into_bytes()
}

#[cfg(feature = "rocksdb")]
fn encode_undo(previous: Option<Vec<u8>>) -> Vec<u8> {
    match previous {
        Some(value) => {
            let mut encoded = Vec::with_capacity(1 + value.len());
            encoded.push(1);
            encoded.extend_from_slice(&value);
            encoded
        }
        None => vec![0],
    }
}

#[cfg(feature = "rocksdb")]
fn io_err(err: impl std::fmt::Display) -> qmdb::QmdbError {
    qmdb::QmdbError::Io(std::io::Error::other(err.to_string()))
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
