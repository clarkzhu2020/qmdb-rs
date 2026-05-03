use qmdb::blockchain::{BlockchainStore, IndexedTransaction, StateUpdate};
use qmdb::{QmdbOptions, Result, WriteOptions};

fn main() -> Result<()> {
    let _ = std::fs::remove_dir_all("./examples-data/node-backend");
    let _ = std::fs::remove_dir_all("./examples-data/node-checkpoints");
    let store = BlockchainStore::open(
        "./examples-data/node-backend",
        QmdbOptions::for_high_throughput_blockchain(),
    )?;

    let block1 = vec![
        IndexedTransaction {
            tx_id: b"node-tx-1".to_vec(),
            updates: vec![
                StateUpdate {
                    key: b"acct:validator-1".to_vec(),
                    value: Some(b"stake=1500000".to_vec()),
                },
                StateUpdate {
                    key: b"acct:user-1".to_vec(),
                    value: Some(b"balance=1200".to_vec()),
                },
            ],
        },
        IndexedTransaction {
            tx_id: b"node-tx-2".to_vec(),
            updates: vec![StateUpdate {
                key: b"market:sol:last_trade".to_vec(),
                value: Some(b"188".to_vec()),
            }],
        },
    ];

    let block2 = vec![IndexedTransaction {
        tx_id: b"node-tx-3".to_vec(),
        updates: vec![
            StateUpdate {
                key: b"acct:user-1".to_vec(),
                value: Some(b"balance=1100".to_vec()),
            },
            StateUpdate {
                key: b"acct:user-2".to_vec(),
                value: Some(b"balance=100".to_vec()),
            },
        ],
    }];

    let applied1 = store.apply_block(
        1,
        &block1,
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;
    let applied2 = store.apply_block(
        2,
        &block2,
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;

    println!(
        "head={} root={}",
        store.current_height()?,
        qmdb::merkle::to_hex(applied2.state_root)
    );
    println!(
        "tx node-tx-3 => {}",
        String::from_utf8_lossy(&store.lookup_tx(b"node-tx-3")?)
    );

    let checkpoint = store.create_height_checkpoint("./examples-data/node-checkpoints")?;
    println!(
        "checkpoint block={} path={} root={}",
        checkpoint.height,
        checkpoint.path.display(),
        qmdb::merkle::to_hex(checkpoint.state_root)
    );

    let rolled = store
        .rollback_last_block(WriteOptions::new().sync_wal(false).sync_value_log(false))?
        .unwrap();
    println!(
        "rolled_back={} restored_height={} user-1={}",
        rolled.height,
        store.current_height()?,
        String::from_utf8_lossy(&store.db().get(b"acct:user-1")?)
    );

    println!(
        "block1 root={}",
        qmdb::merkle::to_hex(applied1.state_root)
    );
    println!("engine_stats={:?}", store.db().stats());
    Ok(())
}
