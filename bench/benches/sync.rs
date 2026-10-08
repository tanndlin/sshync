use std::{
    env,
    env::consts::EXE_SUFFIX,
    fs,
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use util::chunk_ranges;
use walkdir::WalkDir;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const PORT: u16 = 2222;
const STALL_TIMEOUT: Duration = Duration::from_secs(10);

struct Dataset {
    name: &'static str,
    files: usize,
    file_size: u64,
}

const DATASETS: &[Dataset] = &[
    Dataset {
        name: "large",
        files: 4,
        file_size: 64 * MIB,
    },
    Dataset {
        name: "small",
        files: 2000,
        file_size: 16 * KIB,
    },
];

#[derive(Clone, Copy)]
enum Scenario {
    Fresh,
    Unchanged,
    Partial,
}

impl Scenario {
    const ALL: [Scenario; 3] = [Scenario::Fresh, Scenario::Unchanged, Scenario::Partial];

    fn name(self) -> &'static str {
        match self {
            Scenario::Fresh => "fresh",
            Scenario::Unchanged => "unchanged",
            Scenario::Partial => "partial",
        }
    }
}

struct Options {
    iters: usize,
    warmup: usize,
    filters: Vec<String>,
}

struct ServerGuard(Child);

impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn main() {
    let opts = parse_args();
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf();
    let target_dir = env::var_os("CARGO_TARGET_DIR").map_or_else(|| root.join("target"), PathBuf::from);
    let (server_bin, client_bin) = build_binaries(&root, &target_dir);
    let data_dir = target_dir.join("bench-data");
    let addr = SocketAddr::from(([127, 0, 0, 1], PORT));

    assert!(
        TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_err(),
        "Port {PORT} is already in use; stop any running server first"
    );

    println!(
        "{:<18} {:>10} {:>12} {:>10} {:>10} {:>10} {:>10}",
        "benchmark", "data", "transferred", "min", "median", "mean", "MB/s"
    );

    for dataset in DATASETS {
        let ids: Vec<_> = Scenario::ALL
            .into_iter()
            .filter(|s| opts.selects(&format!("{}/{}", dataset.name, s.name())))
            .collect();
        if ids.is_empty() {
            continue;
        }

        let src = data_dir.join(dataset.name).join("src");
        let dst = data_dir.join(dataset.name).join("dst");
        let data_bytes = generate(dataset, &src);
        let _server = start_server(&server_bin, &src, addr);

        for scenario in ids {
            let id = format!("{}/{}", dataset.name, scenario.name());
            let mut times = Vec::with_capacity(opts.iters);
            let mut transferred = 0;
            for i in 0..opts.warmup + opts.iters {
                transferred = prepare_dest(scenario, &src, &dst, data_bytes);
                match run_client(&client_bin, &dst) {
                    Ok(elapsed) => {
                        verify(&src, &dst);
                        if i >= opts.warmup {
                            times.push(elapsed);
                        }
                    }
                    Err(e) => {
                        println!("{id:<18} FAILED: {e}");
                        break;
                    }
                }
            }
            if times.len() == opts.iters {
                report(&id, data_bytes, transferred, &mut times);
            }
        }
    }
}

fn parse_args() -> Options {
    let mut opts = Options {
        iters: 5,
        warmup: 1,
        filters: Vec::new(),
    };
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--iters" => opts.iters = parse_num(args.next(), "--iters"),
            "--warmup" => opts.warmup = parse_num(args.next(), "--warmup"),
            flag if flag.starts_with('-') => {}
            filter => opts.filters.push(filter.to_string()),
        }
    }
    assert!(opts.iters > 0, "--iters must be at least 1");
    opts
}

fn parse_num(value: Option<String>, flag: &str) -> usize {
    value
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("{flag} expects a number"))
}

impl Options {
    fn selects(&self, id: &str) -> bool {
        self.filters.is_empty() || self.filters.iter().any(|f| id.contains(f.as_str()))
    }
}

fn build_binaries(root: &Path, target_dir: &Path) -> (PathBuf, PathBuf) {
    let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let status = Command::new(cargo)
        .args(["build", "--release", "-p", "server", "-p", "client"])
        .current_dir(root)
        .status()
        .expect("Failed to run cargo build");
    assert!(status.success(), "Building server and client failed");

    let release = target_dir.join("release");
    (
        release.join(format!("server{EXE_SUFFIX}")),
        release.join(format!("client{EXE_SUFFIX}")),
    )
}

fn generate(dataset: &Dataset, src: &Path) -> u64 {
    if src.exists() {
        fs::remove_dir_all(src).unwrap();
    }
    fs::create_dir_all(src).unwrap();

    let mut buf = vec![0u8; dataset.file_size as usize];
    for i in 0..dataset.files {
        fill(&mut buf, i as u64 + 1);
        let path = if dataset.files > 20 {
            src.join(format!("dir{}", i % 20)).join(format!("file{i}.bin"))
        } else {
            src.join(format!("file{i}.bin"))
        };
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, &buf).unwrap();
    }

    dataset.files as u64 * dataset.file_size
}

fn fill(buf: &mut [u8], seed: u64) {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for chunk in buf.chunks_mut(8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        chunk.copy_from_slice(&x.to_le_bytes()[..chunk.len()]);
    }
}

fn start_server(server_bin: &Path, src: &Path, addr: SocketAddr) -> ServerGuard {
    let child = Command::new(server_bin)
        .current_dir(src)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("Failed to start server");
    let guard = ServerGuard(child);

    let deadline = Instant::now() + Duration::from_secs(30);
    while TcpStream::connect_timeout(&addr, Duration::from_millis(100)).is_err() {
        assert!(Instant::now() < deadline, "Server did not start listening");
        thread::sleep(Duration::from_millis(50));
    }

    guard
}

fn prepare_dest(scenario: Scenario, src: &Path, dst: &Path, data_bytes: u64) -> u64 {
    if dst.exists() {
        fs::remove_dir_all(dst).unwrap();
    }
    fs::create_dir_all(dst).unwrap();

    match scenario {
        Scenario::Fresh => data_bytes,
        Scenario::Unchanged => {
            copy_tree(src, dst);
            0
        }
        Scenario::Partial => {
            copy_tree(src, dst);
            corrupt_every_nth_chunk(dst, 10)
        }
    }
}

fn copy_tree(src: &Path, dst: &Path) {
    for entry in WalkDir::new(src).into_iter().map(Result::unwrap) {
        let target = dst.join(entry.path().strip_prefix(src).unwrap());
        if entry.file_type().is_dir() {
            fs::create_dir_all(target).unwrap();
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn corrupt_every_nth_chunk(dir: &Path, n: usize) -> u64 {
    let mut index = 0;
    let mut changed = 0;
    for entry in WalkDir::new(dir)
        .sort_by_file_name()
        .into_iter()
        .map(Result::unwrap)
        .filter(|e| e.file_type().is_file())
    {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(entry.path())
            .unwrap();
        let size = file.metadata().unwrap().len();
        for range in chunk_ranges(size) {
            if index % n == 0 && range.end > range.start {
                let mut byte = [0u8];
                file.seek(SeekFrom::Start(range.start)).unwrap();
                file.read_exact(&mut byte).unwrap();
                file.seek(SeekFrom::Start(range.start)).unwrap();
                file.write_all(&[!byte[0]]).unwrap();
                changed += range.end - range.start;
            }
            index += 1;
        }
    }
    changed
}

fn run_client(client_bin: &Path, dst: &Path) -> Result<Duration, String> {
    let start = Instant::now();
    let mut child = Command::new(client_bin)
        .arg("bench@127.0.0.1")
        .current_dir(dst)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("Failed to start client");

    let stdout = child.stdout.take().unwrap();
    let (line_tx, line_rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });

    let mut completed = false;
    loop {
        match line_rx.recv_timeout(STALL_TIMEOUT) {
            Ok(line) => completed |= line == "Sync complete",
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("client produced no output for {STALL_TIMEOUT:?}"));
            }
        }
    }

    let status = child.wait().unwrap();
    let elapsed = start.elapsed();
    if status.success() && completed {
        Ok(elapsed)
    } else {
        Err(format!("client exited with {status} before sync completed"))
    }
}

fn verify(src: &Path, dst: &Path) {
    for entry in WalkDir::new(src)
        .into_iter()
        .map(Result::unwrap)
        .filter(|e| e.file_type().is_file())
    {
        let rel = entry.path().strip_prefix(src).unwrap();
        let expected = fs::read(entry.path()).unwrap();
        let actual = fs::read(dst.join(rel))
            .unwrap_or_else(|_| panic!("Missing file after sync: {}", rel.display()));
        assert!(
            expected == actual,
            "Content mismatch after sync: {}",
            rel.display()
        );
    }
}

fn report(id: &str, data_bytes: u64, transferred: u64, times: &mut [Duration]) {
    times.sort();
    let min = times[0];
    let median = times[times.len() / 2];
    let mean = times.iter().sum::<Duration>() / times.len() as u32;
    let mbps = data_bytes as f64 / 1e6 / median.as_secs_f64();

    println!(
        "{:<18} {:>10} {:>12} {:>10} {:>10} {:>10} {:>10.1}",
        id,
        format_mb(data_bytes),
        format_mb(transferred),
        format_ms(min),
        format_ms(median),
        format_ms(mean),
        mbps
    );
}

fn format_mb(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / 1e6)
}

fn format_ms(d: Duration) -> String {
    format!("{:.1} ms", d.as_secs_f64() * 1e3)
}
