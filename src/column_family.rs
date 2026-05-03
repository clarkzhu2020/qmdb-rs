use crate::{Qmdb, Result};
use std::path::Path;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ColumnFamily {
    Account,
    Storage,
    Transaction,
    Block,
    Meta,
    Undo,
    Market,
    Validator,
}

impl ColumnFamily {
    pub fn prefix(self) -> &'static [u8] {
        match self {
            Self::Account => b"cf:acct:",
            Self::Storage => b"cf:storage:",
            Self::Transaction => b"cf:tx:",
            Self::Block => b"cf:block:",
            Self::Meta => b"cf:meta:",
            Self::Undo => b"cf:undo:",
            Self::Market => b"cf:market:",
            Self::Validator => b"cf:validator:",
        }
    }

    pub fn qualify(self, key: &[u8]) -> Vec<u8> {
        let mut qualified = self.prefix().to_vec();
        qualified.extend_from_slice(key);
        qualified
    }
}

pub struct CfHandle<'a> {
    db: &'a Qmdb,
    cf: ColumnFamily,
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct CfMaintenancePolicy {
    pub compact_min_entries: Option<usize>,
    pub checkpoint_on_scan: bool,
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct CfMaintenancePlan {
    pub checkpoint_root_dir: Option<std::path::PathBuf>,
    pub policy: CfMaintenancePolicy,
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct CfStats {
    pub entries: usize,
    pub total_key_bytes: usize,
    pub total_value_bytes: usize,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CfCheckpointManifest {
    pub cf: ColumnFamily,
    pub entries: usize,
    pub total_key_bytes: usize,
    pub total_value_bytes: usize,
    pub data_file: String,
}

impl Default for CfCheckpointManifest {
    fn default() -> Self {
        Self {
            cf: ColumnFamily::Meta,
            entries: 0,
            total_key_bytes: 0,
            total_value_bytes: 0,
            data_file: String::new(),
        }
    }
}

impl<'a> CfHandle<'a> {
    pub fn new(db: &'a Qmdb, cf: ColumnFamily) -> Self {
        Self { db, cf }
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.db.put(&self.cf.qualify(key), value)
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.db.get(&self.cf.qualify(key))
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.db.delete(&self.cf.qualify(key))
    }

    pub fn scan(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let prefix = self.cf.prefix();
        let entries = self.db.prefix_scan(prefix)?;
        Ok(entries
            .into_iter()
            .map(|(key, value)| (key[prefix.len()..].to_vec(), value))
            .collect())
    }

    pub fn scan_subprefix(&self, subprefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut qualified = self.cf.prefix().to_vec();
        qualified.extend_from_slice(subprefix);
        let prefix_len = self.cf.prefix().len();
        let entries = self.db.prefix_scan(&qualified)?;
        Ok(entries
            .into_iter()
            .map(|(key, value)| (key[prefix_len..].to_vec(), value))
            .collect())
    }

    pub fn stats(&self) -> Result<CfStats> {
        let entries = self.scan()?;
        let mut stats = CfStats::default();
        for (key, value) in entries {
            stats.entries += 1;
            stats.total_key_bytes += key.len();
            stats.total_value_bytes += value.len();
        }
        Ok(stats)
    }

    pub fn should_compact(&self, policy: &CfMaintenancePolicy) -> Result<bool> {
        let stats = self.stats()?;
        Ok(policy
            .compact_min_entries
            .map(|threshold| stats.entries >= threshold)
            .unwrap_or(false))
    }

    pub fn checkpoint(&self, path: impl AsRef<std::path::Path>) -> Result<CfStats> {
        let path = path.as_ref();
        std::fs::create_dir_all(path)?;
        let entries = self.scan()?;
        let stats = self.stats()?;
        let file_name = format!(
            "{}.cf",
            String::from_utf8_lossy(self.cf.prefix()).replace(':', "_")
        );
        let output = path.join(&file_name);
        let mut content = String::new();
        for (key, value) in entries {
            content.push_str(&format!(
                "{}={}\n",
                String::from_utf8_lossy(&key),
                String::from_utf8_lossy(&value)
            ));
        }
        std::fs::write(output, content)?;
        let manifest = CfCheckpointManifest {
            cf: self.cf,
            entries: stats.entries,
            total_key_bytes: stats.total_key_bytes,
            total_value_bytes: stats.total_value_bytes,
            data_file: file_name,
        };
        let manifest_path = path.join(format!(
            "{}.manifest",
            String::from_utf8_lossy(self.cf.prefix()).replace(':', "_")
        ));
        std::fs::write(
            manifest_path,
            format!(
                "cf={:?}\nentries={}\ntotal_key_bytes={}\ntotal_value_bytes={}\ndata_file={}\n",
                manifest.cf,
                manifest.entries,
                manifest.total_key_bytes,
                manifest.total_value_bytes,
                manifest.data_file
            ),
        )?;
        Ok(stats)
    }

    pub fn run_maintenance(&self, plan: &CfMaintenancePlan) -> Result<Option<CfStats>> {
        let should_checkpoint = plan.policy.checkpoint_on_scan;
        let should_compact = self.should_compact(&plan.policy)?;

        if should_compact {
            self.db.compact()?;
        }
        if should_checkpoint {
            if let Some(root) = &plan.checkpoint_root_dir {
                let cf_dir = root.join(
                    String::from_utf8_lossy(self.cf.prefix())
                        .replace(':', "_")
                        .replace("cf_", "cf"),
                );
                return Ok(Some(self.checkpoint(cf_dir)?));
            }
        }
        Ok(None)
    }

    pub fn restore_from_checkpoint(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<CfCheckpointManifest> {
        let path = path.as_ref();
        let manifest_path = path.join(format!(
            "{}.manifest",
            String::from_utf8_lossy(self.cf.prefix()).replace(':', "_")
        ));
        let manifest_text = std::fs::read_to_string(&manifest_path)?;
        let mut manifest = CfCheckpointManifest {
            cf: self.cf,
            ..CfCheckpointManifest::default()
        };
        for line in manifest_text.lines() {
            if let Some((key, value)) = line.split_once('=') {
                match key {
                    "entries" => manifest.entries = value.parse().unwrap_or(0),
                    "total_key_bytes" => manifest.total_key_bytes = value.parse().unwrap_or(0),
                    "total_value_bytes" => manifest.total_value_bytes = value.parse().unwrap_or(0),
                    "data_file" => manifest.data_file = value.to_string(),
                    _ => {}
                }
            }
        }

        let data_path = path.join(&manifest.data_file);
        let data = std::fs::read_to_string(data_path)?;
        for line in data.lines() {
            if let Some((key, value)) = line.split_once('=') {
                self.put(key.as_bytes(), value.as_bytes())?;
            }
        }
        Ok(manifest)
    }
}
