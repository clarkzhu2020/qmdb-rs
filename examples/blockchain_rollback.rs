use qmdb::blockchain::{BlockchainStore, IndexedTransaction, StateUpdate};
use qmdb::{QmdbOptions, Result, WriteOptions};

fn main() -> Result<()> {
    let _ = std::fs::remove_dir_all("./examples-data/blockchain-rollback");
    let store = BlockchainStore::open(
        "./examples-data/blockchain-rollback",
        QmdbOptions::for_high_throughput_blockchain(),
    )?;

    let block1 = vec![
        IndexedTransaction {
            tx_id: b"block1-tx1".to_vec(),
            updates: vec![
                StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"1000".to_vec()),
                },
                StateUpdate {
                    key: b"acct:bob".to_vec(),
                    value: Some(b"400".to_vec()),
                },
            ],
        },
        IndexedTransaction {
            tx_id: b"block1-tx2".to_vec(),
            updates: vec![StateUpdate {
                key: b"market:btc:last_trade".to_vec(),
                value: Some(b"67100".to_vec()),
            }],
        },
    ];

    let block2 = vec![IndexedTransaction {
        tx_id: b"block2-tx1".to_vec(),
        updates: vec![
            StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"950".to_vec()),
            },
            StateUpdate {
                key: b"acct:carol".to_vec(),
                value: Some(b"50".to_vec()),
            },
        ],
    }];

    let applied1 = store.apply_block(
        1,
        &block1,
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;
    println!(
        "applied block {} with {} txs, root={}",
        applied1.height,
        applied1.tx_count,
        qmdb::merkle::to_hex(applied1.state_root)
    );

    let applied2 = store.apply_block(
        2,
        &block2,
        WriteOptions::new().sync_wal(false).sync_value_log(false),
    )?;
    println!(
        "applied block {} with {} txs, root={}",
        applied2.height,
        applied2.tx_count,
        qmdb::merkle::to_hex(applied2.state_root)
    );

    println!(
        "height={}, alice={}, carol={}",
        store.current_height()?,
        String::from_utf8_lossy(&store.db().get(b"acct:alice")?),
        String::from_utf8_lossy(&store.db().get(b"acct:carol")?)
    );
    println!(
        "tx lookup block2-tx1 = {}",
        String::from_utf8_lossy(&store.lookup_tx(b"block2-tx1")?)
    );

    let rolled = store
        .rollback_last_block(WriteOptions::new().sync_wal(false).sync_value_log(false))?
        .unwrap();
    println!(
        "rolled back block {}, restored height={}, root={}",
        rolled.height,
        store.current_height()?,
        qmdb::merkle::to_hex(rolled.state_root)
    );
    println!(
        "post-rollback alice={}, bob={}",
        String::from_utf8_lossy(&store.db().get(b"acct:alice")?),
        String::from_utf8_lossy(&store.db().get(b"acct:bob")?)
    );

    Ok(())
}
