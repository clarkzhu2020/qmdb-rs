use qmdb::blockchain::{IndexedTransaction, StateUpdate};
use qmdb::column_family::{CfHandle, ColumnFamily};
use qmdb::node::{MaintenanceConfig, NodeBackend};
use qmdb::overlay::PendingStateOverlay;
use qmdb::pipeline::{BlockImportPipeline, ReplayBlock};
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::time::Duration;

fn main() -> Result<()> {
    let _ = std::fs::remove_dir_all("./examples-data/node-pipeline");
    let _ = std::fs::remove_dir_all("./examples-data/node-pipeline-checkpoints");

    let backend = NodeBackend::open(
        "./examples-data/node-pipeline",
        QmdbOptions::for_high_throughput_blockchain(),
    )?;

    let pipeline = BlockImportPipeline::new(
        backend,
        WriteOptions::new().sync_wal(false).sync_value_log(false),
        Some(MaintenanceConfig {
            interval: Duration::from_secs(1),
            auto_compact: true,
            checkpoint_dir: Some("./examples-data/node-pipeline-checkpoints".into()),
            prune_undo_keep_recent_blocks: Some(8),
        }),
    );

    let mut overlay = PendingStateOverlay::new();
    overlay.apply_updates(&[
        StateUpdate {
            key: b"acct:alice".to_vec(),
            value: Some(b"balance=1000".to_vec()),
        },
        StateUpdate {
            key: b"acct:bob".to_vec(),
            value: Some(b"balance=250".to_vec()),
        },
    ]);
    println!(
        "pending overlay accounts = {:?}",
        decode_pairs(&overlay.scan_prefix(pipeline.backend().store().db(), b"acct:")?)
    );
    let overlay_preview = overlay.materialize_as_tx(b"overlay-preview".to_vec());
    println!("overlay preview tx updates = {}", overlay_preview.updates.len());

    let block1 = vec![IndexedTransaction {
        tx_id: b"pipe-tx-1".to_vec(),
        updates: vec![
            StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"balance=900".to_vec()),
            },
            StateUpdate {
                key: b"acct:bob".to_vec(),
                value: Some(b"balance=350".to_vec()),
            },
        ],
    }];

    let result1 = pipeline.import_block(1, &block1)?;
    println!(
        "imported block {} txs={} root={}",
        result1.applied.height,
        result1.applied.tx_count,
        qmdb::merkle::to_hex(result1.applied.state_root)
    );
    println!(
        "maintenance = {:?}, trace = {:?}",
        result1.maintenance.as_ref().map(|r| &r.phases),
        result1.trace
    );

    let block2 = vec![IndexedTransaction {
        tx_id: b"pipe-tx-2".to_vec(),
        updates: vec![
            StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"balance=850".to_vec()),
            },
            StateUpdate {
                key: b"acct:carol".to_vec(),
                value: Some(b"balance=50".to_vec()),
            },
        ],
    }];

    let result2 = pipeline.import_block(2, &block2)?;
    println!(
        "imported block {} checkpoint={}",
        result2.applied.height,
        result2
            .checkpoint
            .as_ref()
            .map(|c| c.path.display().to_string())
            .unwrap_or_else(|| "<none>".to_string())
    );
    println!("trace block2 = {:?}", result2.trace);

    let restored = BlockImportPipeline::restore_from_checkpoint(
        2,
        "./examples-data/node-pipeline-checkpoints",
        QmdbOptions::for_high_throughput_blockchain(),
        WriteOptions::new().sync_wal(false).sync_value_log(false),
        None,
    )?;
    println!(
        "restored head={} alice={}",
        restored.backend().store().current_height()?,
        String::from_utf8_lossy(&restored.backend().store().db().get(b"acct:alice")?)
    );

    let replay_block = ReplayBlock {
        height: 3,
        txs: vec![IndexedTransaction {
            tx_id: b"pipe-tx-3".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:dave".to_vec(),
                value: Some(b"balance=70".to_vec()),
            }],
        }],
        expected_prior_root: Some(restored.backend().store().db().merkle_root()?),
        expected_result_root: None,
    };
    let replay_results = restored.replay_blocks(&[replay_block])?;
    println!(
        "replayed blocks = {}, head = {}",
        replay_results.len(),
        restored.backend().store().current_height()?
    );
    println!("pipeline counters = {:?}", restored.counters());

    let restored_store = restored.backend().store();
    let cf_accounts = CfHandle::new(restored_store.db(), ColumnFamily::Account);
    cf_accounts.put(b"user-1", b"balance=11")?;
    cf_accounts.put(b"user-2", b"balance=22")?;
    println!("cf account scan = {:?}", decode_pairs(&cf_accounts.scan()?));
    println!("cf account stats = {:?}", cf_accounts.stats()?);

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
