use std::{io::Read, path::Path};

use sha1::{Digest, Sha1};

pub mod connection;
pub mod protocol;

pub fn file_hash(path: impl AsRef<Path>) -> [u8; 20] {
    let mut f = std::fs::File::open(path).unwrap();
    let mut hasher = Sha1::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }

    hasher.finalize().into()
}
