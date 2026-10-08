use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub struct Have {
    pub path: String,
    pub hash: [u8; 20],
}

impl Have {
    pub fn new(path: impl Into<String>, hash: [u8; 20]) -> Self {
        Self {
            path: path.into(),
            hash,
        }
    }
}

impl fmt::Debug for Have {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hash: String = self.hash.iter().map(|b| format!("{b:02x}")).collect();
        f.debug_struct("Have")
            .field("path", &self.path)
            .field("hash", &format_args!("{hash}"))
            .finish()
    }
}
