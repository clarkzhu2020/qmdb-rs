#[derive(Debug, Clone, Copy, Default)]
pub struct WriteOptions {
    pub sync_wal: Option<bool>,
    pub sync_value_log: Option<bool>,
    pub sync_batch_size: Option<usize>,
}

impl WriteOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn sync_wal(mut self, sync: bool) -> Self {
        self.sync_wal = Some(sync);
        self
    }

    pub fn sync_value_log(mut self, sync: bool) -> Self {
        self.sync_value_log = Some(sync);
        self
    }

    pub fn sync_batch_size(mut self, size: usize) -> Self {
        self.sync_batch_size = Some(size.max(1));
        self
    }
}
