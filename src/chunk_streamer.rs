use ant_core::data::{DataChunk, XorName};
use crate::chunk_receiver::ChunkReceiver;
use crate::chunk_sender::ChunkSender;
use async_trait::async_trait;
use crate::error::{Error, Result};
use bytes::Bytes;
use self_encryption::{get_root_data_map_parallel, DataMapIndex};
use std::ops::Range;
use std::sync::Arc;
use tokio::sync::mpsc::channel;
use crate::chunk_getter::{blocking_chunk_getter, FetchFailure};
use crate::data_map_builder::DataMapBuilder;

#[async_trait]
pub trait ChunkGetter: Clone + Send + Sync + 'static {
    async fn chunk_get(&self, address: &XorName) -> ant_core::data::error::Result<Option<DataChunk>>;
}

pub struct ChunkStreamer<T> {
    id: String,
    data_map_chunk_bytes: Bytes,
    chunk_getter: T,
    download_threads: usize,
}

impl<T: ChunkGetter> ChunkStreamer<T> {
    pub fn new(id: String, data_map_chunk_bytes: Bytes, chunk_getter: T, download_threads: usize) -> ChunkStreamer<T> {
        ChunkStreamer { id, data_map_chunk_bytes, chunk_getter, download_threads }
    }
    
    pub async fn open(&self, range_from: u64, range_to: u64) -> Result<ChunkReceiver> {
        let (sender, receiver) = channel(self.download_threads.max(1));
        match self.resolve_index().await? {
            Some(index) => {
                let chunk_sender = ChunkSender::new(sender, self.id.clone(), self.chunk_getter.clone(), index);
                tokio::spawn(Box::pin(async move { chunk_sender.send(range_from, range_to).await }));
            },
            None => {
                // if not a datamap, return the raw chunk bytes
                let raw_chunk = self.data_map_chunk_bytes.clone();
                let join_handle = tokio::task::spawn_blocking(move || { Ok(raw_chunk) });
                tokio::spawn(Box::pin(async move { sender.send(join_handle).await }));
            }
        }
        Ok(ChunkReceiver::new(receiver, self.id.clone()))
    }

    /// Returns the size in bytes of the data. If the data map chunk is not a data map, it is
    /// treated as raw data and its length is returned. Child (shrunk) data maps are resolved to
    /// their root data map first, which may fetch chunks.
    pub async fn get_stream_size(&self) -> Result<u64> {
        match self.resolve_index().await? {
            Some(index) => Ok(index.file_size()),
            None => Ok(self.data_map_chunk_bytes.len() as u64),
        }
    }

    /// Returns the half-open source byte range of each chunk, in order, covering `0..file_size`.
    ///
    /// Any read within a chunk fetches and decrypts the whole chunk, so callers can use these
    /// ranges to read whole chunks without wasted fetches. Child (shrunk) data maps are resolved
    /// to their root data map first, which may fetch chunks. If the data map chunk is not a data
    /// map, it is treated as raw data and a single range covering its bytes is returned.
    pub async fn get_chunk_ranges(&self) -> Result<Vec<Range<u64>>> {
        match self.resolve_index().await? {
            Some(index) => Ok((0..index.infos().len()).map(|i| index.chunk_range(i)).collect()),
            None => Ok(vec![0..self.data_map_chunk_bytes.len() as u64]),
        }
    }

    /// Indexes the root data map, resolving a child (shrunk) data map first, which fetches its
    /// chunks. Returns `None` if the data map chunk is not a data map (i.e. it is raw data).
    async fn resolve_index(&self) -> Result<Option<Arc<DataMapIndex>>> {
        let data_map_builder = DataMapBuilder::new(self.chunk_getter.clone(), self.download_threads);
        let data_map = match data_map_builder.get_data_map_from_bytes(&self.data_map_chunk_bytes).await {
            Ok(data_map) => data_map,
            Err(_) => return Ok(None),
        };
        let local_chunk_getter = self.chunk_getter.clone();
        let download_threads = self.download_threads;
        let failure = FetchFailure::default();
        let local_failure = failure.clone();

        let result = tokio::task::spawn_blocking(move || {
            let root_data_map = if data_map.is_child() {
                let get_chunk_functor = blocking_chunk_getter(local_chunk_getter, download_threads, local_failure);
                get_root_data_map_parallel(data_map, &get_chunk_functor)?
            } else {
                data_map
            };
            DataMapIndex::new(&root_data_map)
        }).await?;
        match result {
            Ok(index) => Ok(Some(Arc::new(index))),
            // report the typed fetch error rather than self_encryption's flattened copy of it
            Err(e) => Err(failure.lock().unwrap().take()
                .unwrap_or_else(|| Error::DataMap(format!("failed to resolve data map: {e}")))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use self_encryption::{encrypt, hash::content_hash, MAX_CHUNK_SIZE};

    #[derive(Clone)]
    struct MemoryChunkGetter {
        chunks: Arc<HashMap<[u8; 32], Bytes>>,
        /// chunks whose fetch returns an error
        failing: Arc<HashSet<[u8; 32]>>,
        fetches: Arc<AtomicUsize>,
    }

    impl MemoryChunkGetter {
        fn new(chunks: HashMap<[u8; 32], Bytes>) -> Self {
            Self::with_failing(chunks, HashSet::new())
        }

        fn with_failing(chunks: HashMap<[u8; 32], Bytes>, failing: HashSet<[u8; 32]>) -> Self {
            MemoryChunkGetter { chunks: Arc::new(chunks), failing: Arc::new(failing), fetches: Arc::new(AtomicUsize::new(0)) }
        }

        fn take_fetches(&self) -> usize {
            self.fetches.swap(0, Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl ChunkGetter for MemoryChunkGetter {
        async fn chunk_get(&self, address: &XorName) -> ant_core::data::error::Result<Option<DataChunk>> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            if self.failing.contains(address) {
                return Err(ant_core::data::error::Error::Network("connection reset".to_string()));
            }
            Ok(self.chunks.get(address).map(|content| DataChunk::new(*address, content.clone())))
        }
    }

    fn test_bytes(size: usize) -> Bytes {
        Bytes::from((0..size).map(|i| (i * 31 % 251) as u8).collect::<Vec<u8>>())
    }

    fn streamer_for(data: Bytes) -> ChunkStreamer<MemoryChunkGetter> {
        let (data_map, encrypted_chunks) = encrypt(data).expect("encrypt failed");
        let chunks = encrypted_chunks.into_iter()
            .map(|chunk| (content_hash(&chunk.content).0, chunk.content))
            .collect::<HashMap<_, _>>();
        let data_map_bytes = Bytes::from(rmp_serde::to_vec(&data_map).expect("serialise data map failed"));
        ChunkStreamer::new("test".to_string(), data_map_bytes, MemoryChunkGetter::new(chunks), 4)
    }

    async fn read_items(streamer: &ChunkStreamer<MemoryChunkGetter>, from: u64, to: u64) -> Vec<Result<Bytes>> {
        let mut receiver = streamer.open(from, to).await.unwrap();
        let mut items = Vec::new();
        while let Some(item) = futures::StreamExt::next(&mut receiver).await {
            items.push(item);
        }
        items
    }

    async fn read_range(streamer: &ChunkStreamer<MemoryChunkGetter>, from: u64, to: u64) -> Vec<Bytes> {
        read_items(streamer, from, to).await.into_iter().map(|item| item.unwrap()).collect()
    }

    fn concat(items: &[Bytes]) -> Bytes {
        Bytes::from(items.concat())
    }

    fn assert_contiguous(ranges: &[Range<u64>], file_size: u64) {
        assert_eq!(ranges.first().map(|r| r.start), Some(0));
        assert_eq!(ranges.last().map(|r| r.end), Some(file_size));
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_chunk_ranges_small_file() {
        let data = test_bytes(3000);
        let ranges = streamer_for(data).get_chunk_ranges().await.unwrap();
        assert_eq!(ranges, vec![0..1000, 1000..2000, 2000..3000]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_chunk_ranges_resolves_child_data_map() {
        // more than 3 chunks, so encrypt shrinks the data map into a child data map
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let streamer = streamer_for(test_bytes(file_size));
        let data_map = rmp_serde::from_slice::<self_encryption::DataMap>(&streamer.data_map_chunk_bytes).unwrap();
        assert!(data_map.is_child());

        let ranges = streamer.get_chunk_ranges().await.unwrap();
        assert_eq!(ranges.len(), 4);
        assert_contiguous(&ranges, file_size as u64);
        // the last chunk holds only the remainder, so a fixed-size tail read would straddle two chunks
        let last = ranges.last().unwrap();
        assert_eq!(last.end - last.start, 5);
        assert_eq!(streamer.get_stream_size().await.unwrap(), ranges.last().unwrap().end);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_chunk_ranges_match_decrypted_bytes() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let data = test_bytes(file_size);
        let streamer = streamer_for(data.clone());
        let ranges = streamer.get_chunk_ranges().await.unwrap();
        let last = ranges.last().unwrap().clone();

        let mut receiver = streamer.open(last.start, last.end - 1).await.unwrap();
        let mut bytes = Vec::new();
        while let Some(item) = futures::StreamExt::next(&mut receiver).await {
            bytes.extend_from_slice(&item.unwrap());
        }
        assert_eq!(Bytes::from(bytes), data.slice(last.start as usize..last.end as usize));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_chunk_ranges_raw_chunk() {
        let raw = Bytes::from_static(b"not a data map");
        let getter = MemoryChunkGetter::new(HashMap::new());
        let streamer = ChunkStreamer::new("raw".to_string(), raw.clone(), getter, 4);
        assert_eq!(streamer.get_chunk_ranges().await.unwrap(), vec![0..raw.len() as u64]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_chunk_ranges_missing_chunk_errors() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let (data_map, _) = encrypt(test_bytes(file_size)).unwrap();
        let data_map_bytes = Bytes::from(rmp_serde::to_vec(&data_map).unwrap());
        let getter = MemoryChunkGetter::new(HashMap::new());
        let streamer = ChunkStreamer::new("missing".to_string(), data_map_bytes, getter, 4);
        assert!(streamer.get_chunk_ranges().await.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_returns_exact_range() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let data = test_bytes(file_size);
        let streamer = streamer_for(data.clone());
        let last = file_size as u64 - 1;
        let m = MAX_CHUNK_SIZE as u64;
        // includes the ranges from issue #7, which overshot range_to with fixed 4 MiB windows
        for (from, to) in [(0, 4_194_304), (1_000_000, 6_000_000), (100, 200), (0, last), (0, m - 1),
                           (m - 1, m), (m, 2 * m - 1), (5, 2 * m + 7), (last, last), (3 * m, last)] {
            let bytes = concat(&read_range(&streamer, from, to).await);
            assert_eq!(bytes.len() as u64, to - from + 1, "length for {from}..={to}");
            assert_eq!(bytes, data.slice(from as usize..=to as usize), "bytes for {from}..={to}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_clamps_range_to_end_of_file() {
        let data = test_bytes(3000);
        let streamer = streamer_for(data.clone());
        assert_eq!(concat(&read_range(&streamer, 2500, 10_000).await), data.slice(2500..));
        assert_eq!(concat(&read_range(&streamer, 0, u64::MAX).await), data);
        assert!(read_range(&streamer, 3000, 4000).await.is_empty());
        assert!(read_range(&streamer, 200, 100).await.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_items_follow_chunk_boundaries() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let streamer = streamer_for(test_bytes(file_size));
        let ranges = streamer.get_chunk_ranges().await.unwrap();

        let items = read_range(&streamer, 0, file_size as u64 - 1).await;
        let lens: Vec<u64> = items.iter().map(|b| b.len() as u64).collect();
        assert_eq!(lens, ranges.iter().map(|r| r.end - r.start).collect::<Vec<_>>());

        // a range part way into the first and last chunks is trimmed at both ends only
        let (from, to) = (ranges[0].start + 100, ranges[2].start + 10);
        let lens: Vec<u64> = read_range(&streamer, from, to).await.iter().map(|b| b.len() as u64).collect();
        assert_eq!(lens, vec![ranges[0].end - from, ranges[1].end - ranges[1].start, 11]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_fetches_each_chunk_once() {
        let streamer = streamer_for(test_bytes(3 * MAX_CHUNK_SIZE));
        read_range(&streamer, 0, 3 * MAX_CHUNK_SIZE as u64 - 1).await;
        assert_eq!(streamer.chunk_getter.take_fetches(), 3);

        // only the chunks overlapping the range are fetched
        read_range(&streamer, MAX_CHUNK_SIZE as u64 + 10, MAX_CHUNK_SIZE as u64 + 20).await;
        assert_eq!(streamer.chunk_getter.take_fetches(), 1);
        read_range(&streamer, MAX_CHUNK_SIZE as u64 - 1, MAX_CHUNK_SIZE as u64).await;
        assert_eq!(streamer.chunk_getter.take_fetches(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_resolves_child_data_map_once() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let streamer = streamer_for(test_bytes(file_size));
        // fetches needed to resolve the child data map alone
        streamer.get_chunk_ranges().await.unwrap();
        let resolve_fetches = streamer.chunk_getter.take_fetches();
        assert!(resolve_fetches > 0);

        read_range(&streamer, 0, file_size as u64 - 1).await;
        assert_eq!(streamer.chunk_getter.take_fetches(), resolve_fetches + 4);
    }

    /// Encrypts a 4 chunk file (so its data map is a child data map), returning its data map
    /// bytes, its chunks and the address of a content (non data map) chunk.
    fn child_map_fixture(file_size: usize) -> (Bytes, HashMap<[u8; 32], Bytes>, [u8; 32]) {
        let (data_map, encrypted_chunks) = encrypt(test_bytes(file_size)).unwrap();
        assert!(data_map.is_child());
        let map_chunks: Vec<_> = data_map.infos().iter().map(|info| info.dst_hash.0).collect();
        let chunks = encrypted_chunks.into_iter()
            .map(|chunk| (content_hash(&chunk.content).0, chunk.content))
            .collect::<HashMap<_, _>>();
        let content_chunk = *chunks.keys().find(|addr| !map_chunks.contains(addr)).unwrap();
        let data_map_bytes = Bytes::from(rmp_serde::to_vec(&data_map).unwrap());
        (data_map_bytes, chunks, content_chunk)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_missing_content_chunk_errors() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let (data_map_bytes, mut chunks, content_chunk) = child_map_fixture(file_size);
        chunks.remove(&content_chunk);
        let streamer = ChunkStreamer::new("missing".to_string(), data_map_bytes, MemoryChunkGetter::new(chunks), 4);

        let items = read_items(&streamer, 0, file_size as u64 - 1).await;
        // the error ends the stream
        assert_eq!(items.iter().filter(|item| item.is_err()).count(), 1);
        match items.last().unwrap() {
            Err(Error::ChunkNotFound { address }) => assert_eq!(*address, content_chunk),
            other => panic!("expected ChunkNotFound, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_failed_content_chunk_fetch_errors() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let (data_map_bytes, chunks, content_chunk) = child_map_fixture(file_size);
        let getter = MemoryChunkGetter::with_failing(chunks, HashSet::from([content_chunk]));
        let streamer = ChunkStreamer::new("failing".to_string(), data_map_bytes, getter, 4);

        let items = read_items(&streamer, 0, file_size as u64 - 1).await;
        // the error ends the stream
        assert_eq!(items.iter().filter(|item| item.is_err()).count(), 1);
        match items.last().unwrap() {
            Err(error @ Error::ChunkFetch { address, source }) => {
                assert_eq!(*address, content_chunk);
                assert!(matches!(source, ant_core::data::error::Error::Network(m) if m == "connection reset"));
                assert!(std::error::Error::source(error).is_some());
            }
            other => panic!("expected ChunkFetch, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_stream_size_raw_chunk() {
        let raw = Bytes::from_static(b"not a data map");
        let streamer = ChunkStreamer::new("raw".to_string(), raw.clone(), MemoryChunkGetter::new(HashMap::new()), 4);
        assert_eq!(streamer.get_stream_size().await.unwrap(), raw.len() as u64);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_stream_size_small_file() {
        let streamer = streamer_for(test_bytes(3000));
        assert_eq!(streamer.get_stream_size().await.unwrap(), 3000);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_stream_size_unresolvable_data_map_errors() {
        let (data_map_bytes, _, _) = child_map_fixture(3 * MAX_CHUNK_SIZE + 5);
        let streamer = ChunkStreamer::new("missing".to_string(), data_map_bytes, MemoryChunkGetter::new(HashMap::new()), 4);
        assert!(matches!(streamer.get_stream_size().await, Err(Error::ChunkNotFound { .. })));
        assert!(matches!(streamer.get_chunk_ranges().await, Err(Error::ChunkNotFound { .. })));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_stream_size_failed_data_map_fetch_errors() {
        let (data_map_bytes, chunks, _) = child_map_fixture(3 * MAX_CHUNK_SIZE + 5);
        let failing = chunks.keys().copied().collect();
        let getter = MemoryChunkGetter::with_failing(chunks, failing);
        let streamer = ChunkStreamer::new("failing".to_string(), data_map_bytes, getter, 4);
        assert!(matches!(streamer.get_stream_size().await, Err(Error::ChunkFetch { .. })));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_open_missing_child_map_chunk_errors() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let (data_map, _) = encrypt(test_bytes(file_size)).unwrap();
        let data_map_bytes = Bytes::from(rmp_serde::to_vec(&data_map).unwrap());
        let streamer = ChunkStreamer::new("missing".to_string(), data_map_bytes, MemoryChunkGetter::new(HashMap::new()), 4);
        assert!(streamer.open(0, 10).await.is_err());
    }
}
