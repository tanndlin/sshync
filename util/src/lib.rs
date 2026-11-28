use std::{
    env,
    fs::{File, Metadata},
    io::{ErrorKind, Read},
    path::Path,
    time::UNIX_EPOCH,
};

use gxhash::gxhash128;

pub mod connection;
pub mod protocol;

use crate::protocol::Have;

pub const MAX_FILE_CHUNK_SIZE: u64 = 1024 * 1024; // 1MB

pub fn get_hashes(
    absolute_path: impl AsRef<Path>,
) -> Result<Option<impl Iterator<Item = Result<Have, String>>>, String> {
    let absolute_path = absolute_path.as_ref();
    let path = relative_path(absolute_path);

    let mut file = match File::open(absolute_path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(format!("Failed to open file: {path}")),
    };
    let file_size = file
        .metadata()
        .map_err(|_| format!("Couldn't open file metadata: {path}"))?
        .len();

    let mut buf = vec![0u8; MAX_FILE_CHUNK_SIZE.min(file_size) as usize];
    let haves = chunk_ranges(file_size).map(move |range| {
        let chunk = &mut buf[..(range.end - range.start) as usize];
        file.read_exact(chunk)
            .map_err(|_| format!("Failed to read file: {path}"))?;
        Ok(Have {
            path: path.clone(),
            file_size,
            start: range.start,
            end: range.end,
            hash: gxhash128(chunk, 0),
            done: range.end == file_size,
        })
    });

    Ok(Some(haves))
}

pub fn relative_path(absolute_path: &Path) -> String {
    let root = env::current_dir().unwrap();
    absolute_path
        .strip_prefix(&root)
        .unwrap()
        .to_string_lossy()
        .replace('\\', "/")
}

pub fn mtime_secs(metadata: &Metadata) -> u64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |duration| duration.as_secs())
}

pub fn chunk_ranges(file_size: u64) -> impl Iterator<Item = std::ops::Range<u64>> {
    (0..file_size.max(1))
        .step_by(MAX_FILE_CHUNK_SIZE as usize)
        .map(move |start| start..(start + MAX_FILE_CHUNK_SIZE).min(file_size))
}
