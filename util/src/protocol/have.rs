use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Have {
    path: String,
    hash: [u8; 20],
}

impl Have {
    pub fn new(path: impl Into<String>, hash: [u8; 20]) -> Self {
        Self {
            path: path.into(),
            hash,
        }
    }
}
