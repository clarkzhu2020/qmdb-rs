use std::fmt::{self, Display};

#[derive(Debug)]
pub enum QmdbError {
    Io(std::io::Error),
    Corruption(&'static str),
    NotFound,
}

impl Display for QmdbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "io error: {err}"),
            Self::Corruption(msg) => write!(f, "data corruption: {msg}"),
            Self::NotFound => write!(f, "key not found"),
        }
    }
}

impl std::error::Error for QmdbError {}

impl From<std::io::Error> for QmdbError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

pub type Result<T> = std::result::Result<T, QmdbError>;
