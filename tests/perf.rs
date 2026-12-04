//! Performance harness for `ChunkStreamer::open`.
//!
//! Ignored by default. Run with:
//! `cargo test --release --test perf -- --ignored --nocapture --test-threads=1`
//!
//! Chunks come from memory with a simulated network latency, so timings reflect fetch
//! scheduling (concurrency, ordering, stalls) rather than real network throughput.

use ant_core::data::error::Result;
use ant_core::data::{DataChunk, XorName};
use async_trait::async_trait;
use bytes::Bytes;
use chunk_streamer::chunk_streamer::{ChunkGetter, ChunkStreamer};
use futures::StreamExt;
use self_encryption::{encrypt, hash::content_hash, MAX_CHUNK_SIZE};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Stats {
    fetches: AtomicUsize,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    /// (chunk address, start, end) relative to `epoch`
    timeline: Mutex<Vec<(XorName, Duration, Duration)>>,
}

#[derive(Clone)]
struct LatencyChunkGetter {
    chunks: Arc<HashMap<XorName, Bytes>>,
    latency: Duration,
    /// chunks that take `slow_latency` instead of `latency`
    slow: Arc<HashSet<XorName>>,
    slow_latency: Duration,
    stats: Arc<Stats>,
    epoch: Instant,
}

#[async_trait]
impl ChunkGetter for LatencyChunkGetter {
    async fn chunk_get(&self, address: &XorName) -> Result<Option<DataChunk>> {
        let start = self.epoch.elapsed();
        self.stats.fetches.fetch_add(1, Ordering::SeqCst);
        let now = self.stats.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.stats.peak_in_flight.fetch_max(now, Ordering::SeqCst);
        let delay = if self.slow.contains(address) { self.slow_latency } else { self.latency };
        tokio::time::sleep(delay).await;
        self.stats.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.stats.timeline.lock().unwrap().push((*address, start, self.epoch.elapsed()));
        Ok(self.chunks.get(address).map(|content| DataChunk::new(*address, content.clone())))
    }
}

struct Fixture {
    data: Bytes,
    data_map_bytes: Bytes,
    chunks: Arc<HashMap<XorName, Bytes>>,
    /// content chunk addresses in file order
    content_addrs: Vec<XorName>,
}

fn fixture(size: usize) -> Fixture {
    let data = Bytes::from((0..size).map(|i| (i * 31 % 251) as u8).collect::<Vec<u8>>());
    let (data_map, encrypted) = encrypt(data.clone()).expect("encrypt");
    let chunks: HashMap<XorName, Bytes> = encrypted.into_iter()
        .map(|c| (content_hash(&c.content).0, c.content)).collect();
    // content chunks = all chunks minus those of the (possibly shrunk) data map chain
    let mut root = data_map.clone();
    let mut map_addrs = HashSet::new();
    while root.is_child() {
        for info in root.infos() { map_addrs.insert(info.dst_hash.0); }
        let getter = |hashes: &[(usize, self_encryption::XorName)]| {
            Ok(hashes.iter().map(|(i, h)| (*i, chunks[&h.0].clone())).collect())
        };
        root = self_encryption::get_root_data_map_parallel(root, &getter).unwrap();
    }
    let mut infos = root.infos().to_vec();
    infos.sort_by_key(|i| i.index);
    let content_addrs = infos.iter().map(|i| i.dst_hash.0).collect();
    Fixture {
        data,
        data_map_bytes: Bytes::from(rmp_serde::to_vec(&data_map).unwrap()),
        chunks: Arc::new(chunks),
        content_addrs,
    }
}

struct Run {
    elapsed: Duration,
    first_byte: Duration,
    bytes: usize,
    items: usize,
    fetches: usize,
    peak: usize,
    stats: Arc<Stats>,
    epoch: Instant,
}

async fn run(fx: &Fixture, threads: usize, latency_ms: u64, slow: &[usize], slow_ms: u64,
             from: u64, to: u64) -> Run {
    let stats = Arc::new(Stats::default());
    let epoch = Instant::now();
    let getter = LatencyChunkGetter {
        chunks: fx.chunks.clone(),
        latency: Duration::from_millis(latency_ms),
        slow: Arc::new(slow.iter().map(|&i| fx.content_addrs[i]).collect()),
        slow_latency: Duration::from_millis(slow_ms),
        stats: stats.clone(),
        epoch,
    };
    let streamer = ChunkStreamer::new("perf".into(), fx.data_map_bytes.clone(), getter, threads);
    let mut receiver = streamer.open(from, to).await.expect("open");
    let mut out = Vec::new();
    let mut first_byte = None;
    let mut items = 0;
    while let Some(item) = receiver.next().await {
        let bytes = item.expect("stream item");
        first_byte.get_or_insert_with(|| epoch.elapsed());
        items += 1;
        out.extend_from_slice(&bytes);
    }
    let elapsed = epoch.elapsed();
    let expected = &fx.data[from as usize..=(to as usize).min(fx.data.len() - 1)];
    let correct = out.as_slice() == expected;
    if !correct {
        println!("    !! WRONG BYTES: wanted {} got {}", expected.len(), out.len());
    }
    Run {
        elapsed,
        first_byte: first_byte.unwrap_or(elapsed),
        bytes: out.len(),
        items,
        fetches: stats.fetches.load(Ordering::SeqCst),
        peak: stats.peak_in_flight.load(Ordering::SeqCst),
        stats,
        epoch,
    }
}

fn print_run(label: &str, r: &Run) {
    println!("  {label:<34} {:>7.0}ms  ttfb {:>6.0}ms  bytes {:>9}  items {:>3}  fetches {:>3}  peak {:>2}",
             r.elapsed.as_secs_f64() * 1000.0, r.first_byte.as_secs_f64() * 1000.0,
             r.bytes, r.items, r.fetches, r.peak);
}

/// ASCII timeline of content chunk fetches, one row per fetch, 1 char = `ms_per_col` ms.
fn print_timeline(fx: &Fixture, r: &Run, ms_per_col: u64) {
    let pos: HashMap<XorName, usize> = fx.content_addrs.iter().enumerate().map(|(i, a)| (*a, i)).collect();
    let mut tl = r.stats.timeline.lock().unwrap().clone();
    tl.sort_by_key(|(_, s, _)| *s);
    let total = r.elapsed.as_millis() as u64;
    for (addr, s, e) in tl {
        let label = pos.get(&addr).map(|i| format!("c{i:<3}")).unwrap_or_else(|| "map ".into());
        let (s, e) = (s.as_millis() as u64 / ms_per_col, e.as_millis() as u64 / ms_per_col);
        let line: String = (0..=total / ms_per_col)
            .map(|c| if c >= s && c < e.max(s + 1) { '#' } else { '.' }).collect();
        println!("    {label} {line}");
    }
    let _ = r.epoch;
}

const M: usize = MAX_CHUNK_SIZE;

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn perf() {
    let latency = 100;
    let small = fixture(3 * M); // 3 chunks, root data map
    let large = fixture(32 * M + 5); // 33 chunks, child data map
    println!("\nlatency {latency}ms per fetch, large file = {} bytes, {} content chunks",
             large.data.len(), large.content_addrs.len());
    let end = large.data.len() as u64 - 1;

    for threads in [4, 8, 16] {
        println!("\n== download_threads = {threads}");
        print_run("small full read", &run(&small, threads, latency, &[], 0, 0, small.data.len() as u64 - 1).await);
        print_run("large full read", &run(&large, threads, latency, &[], 0, 0, end).await);
        print_run("large 0..=4194304 (2 chunks)", &run(&large, threads, latency, &[], 0, 0, 4194304).await);
        print_run("large 1M..=6M", &run(&large, threads, latency, &[], 0, 1_000_000, 6_000_000).await);
        print_run("large 100..=200", &run(&large, threads, latency, &[], 0, 100, 200).await);
        print_run("large mid 40MB", &run(&large, threads, latency, &[], 0, 50_000_000, 90_000_000).await);
        print_run("large full, c5 slow (1s)", &run(&large, threads, latency, &[5], 1000, 0, end).await);
    }

    println!("\n== timeline: large full read, 8 threads, 1 col = 50ms");
    let r = run(&large, 8, latency, &[], 0, 0, end).await;
    print_run("large full read", &r);
    print_timeline(&large, &r, 50);

    println!("\n== timeline: large full read, 8 threads, c5 slow (1s), 1 col = 50ms");
    let r = run(&large, 8, latency, &[5], 1000, 0, end).await;
    print_run("large full, c5 slow", &r);
    print_timeline(&large, &r, 50);
}
