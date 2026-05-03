use std::collections::HashMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ValuePtr {
    pub segment_id: u64,
    pub offset: u64,
    pub len: u32,
    pub checksum: u32,
}

#[derive(Default)]
pub struct Index {
    map: HashMap<Vec<u8>, ValuePtr>,
}

impl Index {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, key: Vec<u8>, ptr: ValuePtr) {
        self.map.insert(key, ptr);
    }

    pub fn get(&self, key: &[u8]) -> Option<ValuePtr> {
        self.map.get(key).copied()
    }

    pub fn delete(&mut self, key: &[u8]) {
        self.map.remove(key);
    }

    pub fn entries(&self) -> Vec<(Vec<u8>, ValuePtr)> {
        self.map.iter().map(|(key, ptr)| (key.clone(), *ptr)).collect()
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }
}
