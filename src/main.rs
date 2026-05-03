use qmdb::{Qmdb, QmdbOptions, ReadOptions, Result, WriteBatch, WriteOptions};

fn main() -> Result<()> {
    let db = Qmdb::open_with_options(
        "./data",
        QmdbOptions {
            auto_compact_threshold_bytes: Some(1024 * 1024),
            ..QmdbOptions::default()
        },
    )?;

    db.put_opt(
        b"key1",
        b"value1",
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;
    let value = db.get(b"key1")?;
    println!("key1 = {}", String::from_utf8_lossy(&value));

    let mut batch = WriteBatch::new();
    batch.put(b"k2".to_vec(), b"v2".to_vec());
    batch.put(b"k3".to_vec(), b"v3".to_vec());
    batch.delete(b"key1".to_vec());
    db.write_parallel(batch)?;

    println!("k2 = {}", String::from_utf8_lossy(&db.get(b"k2")?));
    println!("merkle_root = {}", qmdb::merkle::to_hex(db.merkle_root()?));
    println!("prefix scan = {:?}", db.prefix_scan(b"k")?);
    println!("iterator = {:?}", db.iter()?.collect::<Vec<_>>());
    println!(
        "bounded iterator = {:?}",
        db.iter_opt(
            &ReadOptions::new()
                .with_lower_bound(b"k2".to_vec())
                .with_upper_bound(b"k4".to_vec())
        )?
        .collect::<Vec<_>>()
    );
    let mut cursor = db.cursor()?;
    cursor.seek(b"k2");
    println!(
        "cursor at k2 = {:?}",
        cursor
            .key()
            .zip(cursor.value())
            .map(|(key, value)| (
                String::from_utf8_lossy(key).to_string(),
                String::from_utf8_lossy(value).to_string()
            ))
    );

    let snapshot = db.snapshot("./data-snapshot")?;
    println!("snapshot entries = {}", snapshot.entry_count);
    let checkpoint = db.checkpoint("./data-checkpoint")?;
    println!("checkpoint entries = {}", checkpoint.entry_count);
    db.compact()?;
    println!("stats = {:?}", db.stats());
    Ok(())
}
