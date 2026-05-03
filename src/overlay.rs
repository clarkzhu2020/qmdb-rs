use std::collections::BTreeMap;

use crate::blockchain::{AppliedBlock, BlockchainStore, IndexedTransaction, StateUpdate};
use crate::{Qmdb, QmdbError, Result};

#[derive(Default, Clone)]
pub struct PendingStateOverlay {
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

#[derive(Default, Clone)]
pub struct MempoolOverlay {
    inner: PendingStateOverlay,
    queue: Vec<MempoolTransaction>,
}

#[derive(Default, Clone)]
pub struct ExecutionOverlay {
    inner: PendingStateOverlay,
}

#[derive(Default, Clone)]
pub struct LayeredOverlay {
    pub mempool: MempoolOverlay,
    pub execution: ExecutionOverlay,
}

#[derive(Debug, Clone)]
pub struct MempoolTransaction {
    pub account: Vec<u8>,
    pub nonce: u64,
    pub fee: u64,
    pub tx: IndexedTransaction,
}

impl PendingStateOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_update(&mut self, update: StateUpdate) {
        self.writes.insert(update.key, update.value);
    }

    pub fn apply_updates(&mut self, updates: &[StateUpdate]) {
        for update in updates {
            self.writes.insert(update.key.clone(), update.value.clone());
        }
    }

    pub fn get(&self, db: &Qmdb, key: &[u8]) -> Result<Vec<u8>> {
        if let Some(value) = self.writes.get(key) {
            return match value {
                Some(value) => Ok(value.clone()),
                None => Err(QmdbError::NotFound),
            };
        }
        db.get(key)
    }

    pub fn scan_prefix(&self, db: &Qmdb, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = db
            .prefix_scan(prefix)?
            .into_iter()
            .collect();

        for (key, value) in &self.writes {
            if !key.starts_with(prefix) {
                continue;
            }
            match value {
                Some(value) => {
                    merged.insert(key.clone(), value.clone());
                }
                None => {
                    merged.remove(key);
                }
            }
        }

        Ok(merged.into_iter().collect())
    }

    pub fn clear(&mut self) {
        self.writes.clear();
    }

    pub fn materialize_as_tx(&self, tx_id: impl Into<Vec<u8>>) -> IndexedTransaction {
        let updates = self
            .writes
            .iter()
            .map(|(key, value)| StateUpdate {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        IndexedTransaction {
            tx_id: tx_id.into(),
            updates,
        }
    }

    pub fn len(&self) -> usize {
        self.writes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub fn commit_as_block(
        &self,
        store: &BlockchainStore,
        height: u64,
        tx_id: impl Into<Vec<u8>>,
        write_options: crate::WriteOptions,
    ) -> Result<AppliedBlock> {
        let tx = self.materialize_as_tx(tx_id);
        store.apply_block(height, &[tx], write_options)
    }
}

impl MempoolOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_updates(&mut self, updates: &[StateUpdate]) {
        self.inner.apply_updates(updates);
    }

    pub fn push_tx(&mut self, tx: IndexedTransaction) {
        self.push_priced_tx(Vec::new(), 0, 0, tx);
    }

    pub fn push_priced_tx(
        &mut self,
        account: Vec<u8>,
        nonce: u64,
        fee: u64,
        tx: IndexedTransaction,
    ) {
        self.inner.apply_updates(&tx.updates);
        self.queue.push(MempoolTransaction {
            account,
            nonce,
            fee,
            tx,
        });
    }

    pub fn materialize_as_tx(&self, tx_id: impl Into<Vec<u8>>) -> IndexedTransaction {
        self.inner.materialize_as_tx(tx_id)
    }

    pub fn select_for_block(&self, max_txs: usize) -> Vec<IndexedTransaction> {
        let mut grouped: BTreeMap<Vec<u8>, Vec<MempoolTransaction>> = BTreeMap::new();
        for tx in &self.queue {
            grouped
                .entry(tx.account.clone())
                .or_default()
                .push(tx.clone());
        }

        for txs in grouped.values_mut() {
            txs.sort_by(|left, right| {
                left.nonce
                    .cmp(&right.nonce)
                    .then_with(|| right.fee.cmp(&left.fee))
                    .then_with(|| left.tx.tx_id.cmp(&right.tx.tx_id))
            });
        }

        let mut selected = Vec::with_capacity(max_txs);
        while selected.len() < max_txs {
            let mut best_account: Option<Vec<u8>> = None;
            let mut best_tx: Option<MempoolTransaction> = None;

            for (account, txs) in &grouped {
                let Some(candidate) = txs.first() else {
                    continue;
                };
                let is_better = match &best_tx {
                    Some(current) => {
                        candidate.fee > current.fee
                            || (candidate.fee == current.fee
                                && account.as_slice() < current.account.as_slice())
                            || (candidate.fee == current.fee
                                && account.as_slice() == current.account.as_slice()
                                && candidate.nonce < current.nonce)
                            || (candidate.fee == current.fee
                                && account.as_slice() == current.account.as_slice()
                                && candidate.nonce == current.nonce
                                && candidate.tx.tx_id < current.tx.tx_id)
                    }
                    None => true,
                };

                if is_better {
                    best_account = Some(account.clone());
                    best_tx = Some(candidate.clone());
                }
            }

            let Some(account) = best_account else {
                break;
            };
            let Some(chosen) = best_tx else {
                break;
            };

            selected.push(chosen.tx.clone());

            if let Some(queue) = grouped.get_mut(&account) {
                queue.remove(0);
                while queue.len() >= 2 && queue[1].nonce < queue[0].nonce {
                    queue.sort_by(|left, right| {
                        left.nonce
                            .cmp(&right.nonce)
                            .then_with(|| right.fee.cmp(&left.fee))
                            .then_with(|| left.tx.tx_id.cmp(&right.tx.tx_id))
                    });
                }
            }
        }

        selected
    }
}

impl ExecutionOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_updates(&mut self, updates: &[StateUpdate]) {
        self.inner.apply_updates(updates);
    }

    pub fn materialize_as_tx(&self, tx_id: impl Into<Vec<u8>>) -> IndexedTransaction {
        self.inner.materialize_as_tx(tx_id)
    }
}

impl LayeredOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, db: &Qmdb, key: &[u8]) -> Result<Vec<u8>> {
        if let Ok(value) = self.execution.inner.get(db, key) {
            return Ok(value);
        }
        if let Ok(value) = self.mempool.inner.get(db, key) {
            return Ok(value);
        }
        db.get(key)
    }

    pub fn scan_prefix(&self, db: &Qmdb, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> =
            self.mempool.inner.scan_prefix(db, prefix)?.into_iter().collect();
        for (key, value) in self.execution.inner.scan_prefix(db, prefix)? {
            merged.insert(key, value);
        }
        Ok(merged.into_iter().collect())
    }

    pub fn promote_mempool_tx_to_execution(&mut self, tx_id: impl Into<Vec<u8>>) -> IndexedTransaction {
        let tx = self.mempool.materialize_as_tx(tx_id);
        self.execution.inner.apply_updates(&tx.updates);
        tx
    }

    pub fn select_mempool_batch(&self, max_txs: usize) -> Vec<IndexedTransaction> {
        self.mempool.select_for_block(max_txs)
    }
}

#[cfg(test)]
mod tests {
    use super::{ExecutionOverlay, LayeredOverlay, MempoolOverlay, PendingStateOverlay};
    use crate::blockchain::{BlockchainStore, IndexedTransaction, StateUpdate};
    use crate::{Qmdb, QmdbOptions, Result, WriteOptions};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("qmdb-overlay-{name}-{nanos}"))
    }

    #[test]
    fn overlay_merges_pending_updates_over_db_state() -> Result<()> {
        let dir = test_dir("merge");
        let db = Qmdb::open(&dir)?;
        db.put(b"acct:alice", b"100")?;
        db.put(b"acct:bob", b"50")?;

        let mut overlay = PendingStateOverlay::new();
        overlay.apply_updates(&[
            StateUpdate {
                key: b"acct:alice".to_vec(),
                value: Some(b"120".to_vec()),
            },
            StateUpdate {
                key: b"acct:carol".to_vec(),
                value: Some(b"25".to_vec()),
            },
            StateUpdate {
                key: b"acct:bob".to_vec(),
                value: None,
            },
        ]);

        assert_eq!(overlay.get(&db, b"acct:alice")?, b"120");
        assert!(overlay.get(&db, b"acct:bob").is_err());
        let merged = overlay.scan_prefix(&db, b"acct:")?;
        assert_eq!(
            merged,
            vec![
                (b"acct:alice".to_vec(), b"120".to_vec()),
                (b"acct:carol".to_vec(), b"25".to_vec())
            ]
        );

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn overlay_can_commit_as_formal_block() -> Result<()> {
        let dir = test_dir("commit");
        let store = BlockchainStore::open(&dir, QmdbOptions::for_high_throughput_blockchain())?;
        let mut overlay = PendingStateOverlay::new();
        overlay.apply_update(StateUpdate {
            key: b"acct:alice".to_vec(),
            value: Some(b"500".to_vec()),
        });

        let applied = overlay.commit_as_block(
            &store,
            1,
            b"overlay-commit".to_vec(),
            WriteOptions::default(),
        )?;
        assert_eq!(applied.height, 1);
        assert_eq!(store.db().get(b"acct:alice")?, b"500");

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn layered_overlay_prioritizes_execution_over_mempool() -> Result<()> {
        let dir = test_dir("layered");
        let db = Qmdb::open(&dir)?;
        db.put(b"acct:alice", b"100")?;

        let mut layered = LayeredOverlay::new();
        layered.mempool = MempoolOverlay::new();
        layered.execution = ExecutionOverlay::new();
        layered.mempool.apply_updates(&[StateUpdate {
            key: b"acct:alice".to_vec(),
            value: Some(b"110".to_vec()),
        }]);
        layered.execution.apply_updates(&[StateUpdate {
            key: b"acct:alice".to_vec(),
            value: Some(b"120".to_vec()),
        }]);

        assert_eq!(layered.get(&db, b"acct:alice")?, b"120");
        let tx = layered.promote_mempool_tx_to_execution(b"mem-tx".to_vec());
        assert_eq!(tx.updates.len(), 1);

        std::fs::remove_dir_all(dir).ok();
        Ok(())
    }

    #[test]
    fn mempool_overlay_selects_fee_nonce_account_batch() {
        let mut mempool = MempoolOverlay::new();
        mempool.push_priced_tx(
            b"acct:bob".to_vec(),
            5,
            10,
            IndexedTransaction {
                tx_id: b"tx-b2".to_vec(),
                updates: vec![],
            },
        );
        mempool.push_priced_tx(
            b"acct:alice".to_vec(),
            1,
            30,
            IndexedTransaction {
                tx_id: b"tx-a1".to_vec(),
                updates: vec![],
            },
        );
        mempool.push_priced_tx(
            b"acct:alice".to_vec(),
            2,
            25,
            IndexedTransaction {
                tx_id: b"tx-a2".to_vec(),
                updates: vec![],
            },
        );
        mempool.push_priced_tx(
            b"acct:bob".to_vec(),
            4,
            40,
            IndexedTransaction {
                tx_id: b"tx-b1".to_vec(),
                updates: vec![],
            },
        );

        let selected = mempool.select_for_block(4);
        assert_eq!(
            selected
                .into_iter()
                .map(|tx| tx.tx_id)
                .collect::<Vec<_>>(),
            vec![
                b"tx-b1".to_vec(),
                b"tx-a1".to_vec(),
                b"tx-a2".to_vec(),
                b"tx-b2".to_vec()
            ]
        );
    }
}
