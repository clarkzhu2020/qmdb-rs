#[derive(Debug, Clone, Default)]
pub struct ReadOptions {
    pub lower_bound: Option<Vec<u8>>,
    pub upper_bound: Option<Vec<u8>>,
}

impl ReadOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_lower_bound(mut self, bound: impl Into<Vec<u8>>) -> Self {
        self.lower_bound = Some(bound.into());
        self
    }

    pub fn with_upper_bound(mut self, bound: impl Into<Vec<u8>>) -> Self {
        self.upper_bound = Some(bound.into());
        self
    }

    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        if let Some(lower) = &self.lower_bound {
            if key < lower.as_slice() {
                return false;
            }
        }
        if let Some(upper) = &self.upper_bound {
            if key >= upper.as_slice() {
                return false;
            }
        }
        true
    }
}
