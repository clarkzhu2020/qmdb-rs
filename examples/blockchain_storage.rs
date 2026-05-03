use qmdb::{Qmdb, QmdbOptions, ReadOptions, Result, WriteBatch, WriteOptions};

fn main() -> Result<()> {
    let _ = std::fs::remove_dir_all("./examples-data/blockchain-state");
    let _ = std::fs::remove_dir_all("./examples-data/blockchain-checkpoint");
    let db = Qmdb::open_with_options(
        "./examples-data/blockchain-state",
        QmdbOptions::for_high_throughput_blockchain(),
    )?;

    ingest_genesis(&db)?;
    apply_block(&db, 1)?;
    apply_block(&db, 2)?;

    let alice = db.get(b"acct:alice")?;
    println!("alice balance = {}", String::from_utf8_lossy(&alice));

    let account_prefix = db.prefix_scan(b"acct:")?;
    println!("accounts = {:?}", decode_pairs(&account_prefix));

    let market_window = db.range_scan(b"market:btc:", b"market:eth:")?;
    println!("btc market window = {:?}", decode_pairs(&market_window));

    let mut lazy_cursor = db.lazy_cursor_opt(
        &ReadOptions::new()
            .with_lower_bound(b"acct:".to_vec())
            .with_upper_bound(b"validator;".to_vec()),
    )?;
    println!("lazy account walk:");
    while lazy_cursor.valid() {
        let key = String::from_utf8_lossy(lazy_cursor.key().unwrap()).to_string();
        let value = String::from_utf8_lossy(&lazy_cursor.value()?.unwrap()).to_string();
        println!("  {key} => {value}");
        lazy_cursor.next();
    }

    let state_root = db.merkle_root()?;
    println!("state root = {}", qmdb::merkle::to_hex(state_root));

    let checkpoint = db.checkpoint("./examples-data/blockchain-checkpoint")?;
    println!(
        "checkpoint entries = {}, value_log_size = {}, wal_size = {}",
        checkpoint.entry_count, checkpoint.value_log_size, checkpoint.wal_size
    );

    db.compact()?;
    println!("engine stats after compact = {:?}", db.stats());
    Ok(())
}

fn ingest_genesis(db: &Qmdb) -> Result<()> {
    let mut batch = WriteBatch::new();
    batch.put(b"acct:alice".to_vec(), b"1000000".to_vec());
    batch.put(b"acct:bob".to_vec(), b"500000".to_vec());
    batch.put(b"acct:carol".to_vec(), b"750000".to_vec());
    batch.put(b"market:btc:best_bid".to_vec(), b"67000".to_vec());
    batch.put(b"market:btc:best_ask".to_vec(), b"67010".to_vec());
    batch.put(b"market:eth:best_bid".to_vec(), b"3200".to_vec());
    batch.put(b"validator:01".to_vec(), b"stake=1500000".to_vec());
    batch.put(b"validator:02".to_vec(), b"stake=1450000".to_vec());
    db.write_parallel_opt(
        batch,
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;
    Ok(())
}

fn apply_block(db: &Qmdb, height: u64) -> Result<()> {
    let mut batch = WriteBatch::new();
    match height {
        1 => {
            batch.put(b"acct:alice".to_vec(), b"995000".to_vec());
            batch.put(b"acct:bob".to_vec(), b"505000".to_vec());
            batch.put(b"market:btc:best_bid".to_vec(), b"67120".to_vec());
            batch.put(b"market:btc:best_ask".to_vec(), b"67140".to_vec());
            batch.put(b"tx:000001".to_vec(), b"alice->bob:5000".to_vec());
        }
        2 => {
            batch.put(b"acct:carol".to_vec(), b"749500".to_vec());
            batch.put(b"acct:alice".to_vec(), b"995500".to_vec());
            batch.put(b"market:btc:best_bid".to_vec(), b"67210".to_vec());
            batch.put(b"market:btc:best_ask".to_vec(), b"67230".to_vec());
            batch.put(b"market:btc:last_trade".to_vec(), b"67220".to_vec());
            batch.put(b"block:000002:root".to_vec(), qmdb::merkle::to_hex(db.merkle_root()?).into_bytes());
        }
        _ => {}
    }

    db.write_parallel_opt(
        batch,
        // Hot block ingestion path: avoid fsync on every write, let WAL/value log batch naturally.
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;
    Ok(())
}

fn decode_pairs(entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<(String, String)> {
    entries
        .iter()
        .map(|(key, value)| {
            (
                String::from_utf8_lossy(key).to_string(),
                String::from_utf8_lossy(value).to_string(),
            )
        })
        .collect()
}
