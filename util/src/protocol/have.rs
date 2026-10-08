use std::fmt;

use serde::{Deserialize, Serialize};

use crate::protocol::Message;

#[derive(Clone, Serialize, Deserialize)]
pub struct Have {
    pub path: String,
    pub file_size: u64,
    pub start: u64,
    pub end: u64,
    pub hash: [u8; 20],
    pub done: bool,
}

impl Have {
    pub fn new(
        path: impl Into<String>,
        file_size: u64,
        start: u64,
        end: u64,
        hash: [u8; 20],
        done: bool,
    ) -> Self {
        Self {
            path: path.into(),
            file_size,
            start,
            end,
            hash,
            done,
        }
    }
}

impl fmt::Debug for Have {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hash: String = self.hash.iter().map(|b| format!("{b:02x}")).collect();
        f.debug_struct("Have")
            .field("path", &self.path)
            .field("file_size", &self.file_size)
            .field("range", &(self.start..self.end))
            .field("hash", &format_args!("{hash}"))
            .field("done", &self.done)
            .finish()
    }
}

impl From<Have> for Message {
    fn from(have: Have) -> Self {
        Message::Have(have)
    }
}
