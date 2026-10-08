mod file;
mod have;
mod request;

pub use file::File;
pub use have::Have;
pub use request::Request;

use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 1;

/// Every message either side can send. Add variants as the sync protocol grows.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    Hello { version: u32 },
    Have(Have),
    Request(Request),
    File(File),
    Done,
}
