use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub path: String,
    pub start: u64,
    pub end: u64,
}

impl Request {
    pub fn new(path: impl Into<String>, start: u64, end: u64) -> Self {
        Self {
            path: path.into(),
            start,
            end,
        }
    }
}
