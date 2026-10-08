use std::{
    env,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

use rayon::iter::{IntoParallelIterator, ParallelIterator};
use sha1::{Digest, Sha1};

pub mod connection;
pub mod protocol;

use crate::protocol::Have;

pub const MAX_FILE_CHUNK_SIZE: u64 = 1024 * 1024; // 1MB

pub fn get_hashes(
    absolute_path: impl AsRef<Path>,
) -> Result<Option<impl Iterator<Item = Have>>, String> {
    let absolute_path = absolute_path.as_ref();
    if !std::fs::exists(absolute_path).unwrap() {
        return Ok(None);
    }

    let root = env::current_dir().unwrap();
    let path = absolute_path
        .strip_prefix(&root)
        .unwrap()
        .to_string_lossy()
        .replace('\\', "/");

    let file_size = std::fs::metadata(absolute_path)
        .map_err(|_| format!("Couldn't open file metadata: {path}"))?
        .len();
    let ranges: Vec<_> = chunk_ranges(file_size).collect();
    let haves: Vec<Have> = ranges
        .into_par_iter()
        .map_init(
            || std::fs::File::open(absolute_path),
            |file, range| {
                let file = file
                    .as_mut()
                    .map_err(|_| format!("Failed to open file: {path}"))?;
                let mut buf = vec![0u8; (range.end - range.start) as usize];
                file.seek(SeekFrom::Start(range.start))
                    .and_then(|_| file.read_exact(&mut buf))
                    .map_err(|_| format!("Failed to read file: {path}"))?;
                Ok(Have {
                    path: path.clone(),
                    file_size,
                    start: range.start,
                    end: range.end,
                    hash: Sha1::digest(&buf).into(),
                    done: range.end == file_size,
                })
            },
        )
        .collect::<Result<_, String>>()?;

    Ok(Some(haves.into_iter()))
}

pub fn chunk_ranges(file_size: u64) -> impl Iterator<Item = std::ops::Range<u64>> {
    (0..file_size.max(1))
        .step_by(MAX_FILE_CHUNK_SIZE as usize)
        .map(move |start| start..(start + MAX_FILE_CHUNK_SIZE).min(file_size))
}
