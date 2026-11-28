use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]

pub struct File {
    pub path: String,
    pub file_size: u64,
    pub start: u64,
    pub end: u64,
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
    pub done: bool,
}

impl File {
    pub fn new(
        path: impl Into<String>,
        bytes: Vec<u8>,
        file_size: u64,
        start: u64,
        end: u64,
        done: bool,
    ) -> Self {
        Self {
            path: path.into(),
            file_size,
            start,
            end,
            bytes,
            done,
        }
    }
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("File")
            .field("path", &self.path)
            .field("file_size", &self.file_size)
            .field("range", &(self.start..self.end))
            .field("len", &self.bytes.len())
            .field("done", &self.done)
            .finish()
    }
}
