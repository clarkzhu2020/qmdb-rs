use std::collections::HashMap;
use std::path::Path;

use crate::{Qmdb, QmdbError, QmdbOptions, Result, WriteBatch, WriteOptions};

const CHAIN_HEIGHT_KEY: &[u8] = b"meta:chain:height";

#[derive(Debug, Clone)]
pub struct StateUpdate {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct IndexedTransaction {
    pub tx_id: Vec<u8>,
    pub updates: Vec<StateUpdate>,
}

#[derive(Debug, Clone)]
pub struct AppliedBlock {
    pub height: u64,
    pub tx_count: usize,
    pub state_root: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct HeightCheckpoint {
    pub height: u64,
    pub state_root: [u8; 32],
    pub path: std::path::PathBuf,
}

pub struct BlockchainStore {
    db: Qmdb,
}

impl BlockchainStore {
    pub fn open(path: impl AsRef<Path>, options: QmdbOptions) -> Result<Self> {
        Ok(Self {
            db: Qmdb::open_with_options(path, options)?,
        })
    }

    pub fn db(&self) -> &Qmdb {
        &self.db
    }

    pub fn current_height(&self) -> Result<u64> {
        match self.db.get(CHAIN_HEIGHT_KEY) {
            Ok(bytes) => Ok(parse_u64(&bytes)),
            Err(QmdbError::NotFound) => Ok(0),
            Err(err) => Err(err),
        }
    }

    pub fn apply_block(
        &self,
        height: u64,
        txs: &[IndexedTransaction],
        write_options: WriteOptions,
    ) -> Result<AppliedBlock> {
        let current_height = self.current_height()?;
        if height != current_height.saturating_add(1) {
            return Err(QmdbError::Corruption("unexpected block height"));
        }

        let mut batch = WriteBatch::new();
        let mut shadow: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
        let mut undo_seq = 0u64;

        for (tx_index, tx) in txs.iter().enumerate() {
            batch.put(tx_index_key(&tx.tx_id), encode_tx_index(height, tx_index));
            batch.put(block_tx_key(height, tx_index), tx.tx_id.clone());

            for update in &tx.updates {
                let previous = match shadow.get(&update.key) {
                    Some(value) => value.clone(),
                    None => match self.db.get(&update.key) {
                        Ok(value) => Some(value),
                        Err(QmdbError::NotFound) => None,
                        Err(err) => return Err(err),
                    },
                };

                batch.put(undo_key(height, undo_seq, &update.key), encode_undo(previous.clone()));
                undo_seq = undo_seq.saturating_add(1);

                match &update.value {
                    Some(value) => {
                        batch.put(update.key.clone(), value.clone());
                        shadow.insert(update.key.clone(), Some(value.clone()));
                    }
                    None => {
                        batch.delete(update.key.clone());
                        shadow.insert(update.key.clone(), None);
                    }
                }
            }
        }

        self.db.write_opt(batch, write_options)?;
        let state_root = self.db.merkle_root()?;

        let mut meta_batch = WriteBatch::new();
        meta_batch.put(CHAIN_HEIGHT_KEY.to_vec(), height.to_string().into_bytes());
        meta_batch.put(block_root_key(height), crate::merkle::to_hex(state_root).into_bytes());
        meta_batch.put(block_tx_count_key(height), txs.len().to_string().into_bytes());
        self.db.write_opt(meta_batch, write_options)?;

        Ok(AppliedBlock {
            height,
            tx_count: txs.len(),
            state_root,
        })
    }

    pub fn rollback_last_block(&self, write_options: WriteOptions) -> Result<Option<AppliedBlock>> {
        let height = self.current_height()?;
        if height == 0 {
            return Ok(None);
        }

        let tx_count = parse_u64(&self.db.get(&block_tx_count_key(height))?) as usize;
        let state_root = crate::merkle::from_hex(&String::from_utf8_lossy(&self.db.get(&block_root_key(height))?))
            .ok_or(QmdbError::Corruption("invalid stored block root"))?;

        let mut batch = WriteBatch::new();
        let mut undo_entries = self.db.prefix_scan(&undo_prefix(height))?;
        undo_entries.reverse();

        for (undo_key_bytes, encoded_previous) in undo_entries {
            let restored_key = parse_undo_key_target(&undo_key_bytes)?;
            match decode_undo(&encoded_previous) {
                Some(previous) => batch.put(restored_key.clone(), previous),
                None => batch.delete(restored_key.clone()),
            }
            batch.delete(undo_key_bytes);
        }

        for tx_index in 0..tx_count {
            let block_tx_key = block_tx_key(height, tx_index);
            if let Ok(tx_id) = self.db.get(&block_tx_key) {
                batch.delete(tx_index_key(&tx_id));
            }
            batch.delete(block_tx_key);
        }

        batch.delete(block_root_key(height));
        batch.delete(block_tx_count_key(height));
        if height == 1 {
            batch.delete(CHAIN_HEIGHT_KEY.to_vec());
        } else {
            batch.put(CHAIN_HEIGHT_KEY.to_vec(), (height - 1).to_string().into_bytes());
        }

        self.db.write_opt(batch, write_options)?;

        Ok(Some(AppliedBlock {
            height,
            tx_count,
            state_root,
        }))
    }

    pub fn lookup_tx(&self, tx_id: &[u8]) -> Result<Vec<u8>> {
        self.db.get(&tx_index_key(tx_id))
    }

    pub fn block_root(&self, height: u64) -> Result<Vec<u8>> {
        self.db.get(&block_root_key(height))
    }

    pub fn create_height_checkpoint(
        &self,
        base_dir: impl AsRef<Path>,
    ) -> Result<HeightCheckpoint> {
        let height = self.current_height()?;
        let checkpoint_dir = base_dir.as_ref().join(format!("block-{height:020}"));
        let snapshot = self.db.checkpoint(&checkpoint_dir)?;
        Ok(HeightCheckpoint {
            height,
            state_root: snapshot.merkle_root,
            path: checkpoint_dir,
        })
    }

    pub fn restore_height_checkpoint(
        checkpoint_dir: impl AsRef<Path>,
        options: QmdbOptions,
    ) -> Result<Self> {
        Self::open(checkpoint_dir, options)
    }

    pub fn prune_undo_before(&self, keep_from_height: u64) -> Result<usize> {
        if keep_from_height <= 1 {
            return Ok(0);
        }

        let mut batch = WriteBatch::new();
        let mut removed = 0usize;
        for height in 1..keep_from_height {
            for (undo_key, _) in self.db.prefix_scan(&undo_prefix(height))? {
                batch.delete(undo_key);
                removed += 1;
            }
        }

        if removed > 0 {
            self.db.write_opt(batch, WriteOptions::default())?;
        }
        Ok(removed)
    }
}

fn tx_index_key(tx_id: &[u8]) -> Vec<u8> {
    let mut key = b"txidx:".to_vec();
    key.extend_from_slice(tx_id);
    key
}

fn block_tx_key(height: u64, tx_index: usize) -> Vec<u8> {
    format!("blocktx:{height:020}:{tx_index:08}").into_bytes()
}

fn block_root_key(height: u64) -> Vec<u8> {
    format!("block:{height:020}:root").into_bytes()
}

fn block_tx_count_key(height: u64) -> Vec<u8> {
    format!("block:{height:020}:tx_count").into_bytes()
}

fn undo_prefix(height: u64) -> Vec<u8> {
    format!("undo:{height:020}:").into_bytes()
}

fn undo_key(height: u64, sequence: u64, state_key: &[u8]) -> Vec<u8> {
    let mut key = format!("undo:{height:020}:{sequence:020}:").into_bytes();
    key.extend_from_slice(state_key);
    key
}

fn parse_undo_key_target(key: &[u8]) -> Result<Vec<u8>> {
    let mut colon_count = 0usize;
    for (index, byte) in key.iter().enumerate() {
        if *byte == b':' {
            colon_count += 1;
            if colon_count == 3 {
                return Ok(key[index + 1..].to_vec());
            }
        }
    }
    Err(QmdbError::Corruption("invalid undo key"))
}

fn encode_undo(previous: Option<Vec<u8>>) -> Vec<u8> {
    match previous {
        Some(previous) => {
            let mut encoded = Vec::with_capacity(previous.len() + 1);
            encoded.push(1);
            encoded.extend_from_slice(&previous);
            encoded
        }
        None => vec![0],
    }
}

fn decode_undo(encoded: &[u8]) -> Option<Vec<u8>> {
    match encoded.first().copied() {
        Some(1) => Some(encoded[1..].to_vec()),
        _ => None,
    }
}

fn encode_tx_index(height: u64, tx_index: usize) -> Vec<u8> {
    format!("{height}:{tx_index}").into_bytes()
}

fn parse_u64(bytes: &[u8]) -> u64 {
    String::from_utf8_lossy(bytes).parse::<u64>().unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{BlockchainStore, IndexedTransaction, StateUpdate};
    use crate::column_family::{CfHandle, ColumnFamily};
    use crate::{QmdbOptions, Result, WriteOptions};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("qmdb-chain-{name}-{nanos}"))
    }

    #[test]
    fn blockchain_store_applies_and_rolls_back_blocks() -> Result<()> {
        let dir = test_dir("rollback");
        let store = BlockchainStore::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;

        let block1 = vec![
            IndexedTransaction {
                tx_id: b"tx-1".to_vec(),
                updates: vec![
                    StateUpdate {
                        key: b"acct:alice".to_vec(),
                        value: Some(b"100".to_vec()),
                    },
                    StateUpdate {
                        key: b"acct:bob".to_vec(),
                        value: Some(b"50".to_vec()),
                    },
                ],
            },
            IndexedTransaction {
                tx_id: b"tx-2".to_vec(),
                updates: vec![StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"90".to_vec()),
                }],
            },
        ];

        let applied1 = store.apply_block(1, &block1, WriteOptions::default())?;
        assert_eq!(applied1.height, 1);
        assert_eq!(store.current_height()?, 1);
        assert_eq!(store.db().get(b"acct:alice")?, b"90");
        assert_eq!(store.lookup_tx(b"tx-1")?, b"1:0");

        let block2 = vec![IndexedTransaction {
            tx_id: b"tx-3".to_vec(),
            updates: vec![
                StateUpdate {
                    key: b"acct:bob".to_vec(),
                    value: Some(b"70".to_vec()),
                },
                StateUpdate {
                    key: b"acct:carol".to_vec(),
                    value: Some(b"25".to_vec()),
                },
            ],
        }];

        store.apply_block(2, &block2, WriteOptions::default())?;
        assert_eq!(store.current_height()?, 2);
        assert_eq!(store.db().get(b"acct:bob")?, b"70");

        let rolled = store.rollback_last_block(WriteOptions::default())?.unwrap();
        assert_eq!(rolled.height, 2);
        assert_eq!(store.current_height()?, 1);
        assert_eq!(store.db().get(b"acct:bob")?, b"50");
        assert!(store.db().get(b"acct:carol").is_err());
        assert!(store.lookup_tx(b"tx-3").is_err());

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn blockchain_store_exports_height_checkpoint() -> Result<()> {
        let dir = test_dir("checkpoint");
        let checkpoint_root = dir.join("checkpoints");
        let store = BlockchainStore::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;

        let block = vec![IndexedTransaction {
            tx_id: b"tx-1".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"100".to_vec()),
            }],
        }];
        store.apply_block(1, &block, WriteOptions::default())?;
        let checkpoint = store.create_height_checkpoint(&checkpoint_root)?;

        assert_eq!(checkpoint.height, 1);
        assert!(checkpoint.path.join("value.log").exists());

        let reopened = BlockchainStore::open(
            &checkpoint.path,
            QmdbOptions::for_high_throughput_blockchain(),
        )?;
        assert_eq!(reopened.current_height()?, 1);
        assert_eq!(reopened.db().get(b"acct:alice")?, b"100");

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn blockchain_store_prunes_old_undo_entries() -> Result<()> {
        let dir = test_dir("prune");
        let store = BlockchainStore::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;

        let block1 = vec![IndexedTransaction {
            tx_id: b"tx-1".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"100".to_vec()),
            }],
        }];
        let block2 = vec![IndexedTransaction {
            tx_id: b"tx-2".to_vec(),
            updates: vec![StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"120".to_vec()),
            }],
        }];

        store.apply_block(1, &block1, WriteOptions::default())?;
        store.apply_block(2, &block2, WriteOptions::default())?;
        let removed = store.prune_undo_before(2)?;
        assert!(removed >= 1);
        assert!(store.db().prefix_scan(b"undo:00000000000000000001:")?.is_empty());

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn cf_handles_partition_node_keyspace() -> Result<()> {
        let dir = test_dir("cf");
        let store = BlockchainStore::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let accounts = CfHandle::new(store.db(), ColumnFamily::Account);
        let blocks = CfHandle::new(store.db(), ColumnFamily::Block);

        accounts.put(b"alice", b"100")?;
        blocks.put(b"0001", b"root=abc")?;

        assert_eq!(accounts.get(b"alice")?, b"100");
        assert_eq!(blocks.get(b"0001")?, b"root=abc");
        assert_eq!(accounts.scan()?.len(), 1);
        assert_eq!(blocks.scan()?.len(), 1);

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }
}
