use ant_core::data::{DataChunk, XorName};
use crate::chunk_receiver::ChunkReceiver;
use crate::chunk_sender::ChunkSender;
use async_trait::async_trait;
use ant_core::data::error::{Result};
use bytes::Bytes;
use log::warn;
use self_encryption::{get_root_data_map_parallel, streaming_decrypt, DataMapIndex};
use ant_core::data::error::Error;
use std::ops::Range;
use tokio::sync::mpsc::channel;
use crate::chunk_getter::blocking_chunk_getter;
use crate::data_map_builder::DataMapBuilder;

#[async_trait]
pub trait ChunkGetter: Clone + Send + Sync + 'static {
    async fn chunk_get(&self, address: &XorName) -> Result<Option<DataChunk>>;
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
        let data_map_builder = DataMapBuilder::new(self.chunk_getter.clone(), self.download_threads);
        match data_map_builder.get_data_map_from_bytes(&self.data_map_chunk_bytes).await {
            Ok(data_map) => {
                let (sender, receiver) = channel(self.download_threads);
                let chunk_sender = ChunkSender::new(sender, self.id.clone(), self.chunk_getter.clone(), data_map);
                tokio::spawn(Box::pin(async move { chunk_sender.send(range_from, range_to).await }));
                Ok(ChunkReceiver::new(receiver, self.id.clone()))
            },
            Err(_) => {
                // if not a datamap, return the raw chunk bytes
                let (sender, receiver) = channel(self.download_threads);
                let raw_chunk = self.data_map_chunk_bytes.clone();
                let join_handle = tokio::task::spawn_blocking(move || { Ok(raw_chunk) });
                tokio::spawn(Box::pin(async move { sender.send(join_handle).await }));
                Ok(ChunkReceiver::new(receiver, self.id.clone()))
            }
        }
    }

    pub async fn get_stream_size(&self) -> usize {
        let data_map_builder = DataMapBuilder::new(self.chunk_getter.clone(), self.download_threads);
        let data_map = match data_map_builder.get_data_map_from_bytes(&self.data_map_chunk_bytes).await {
            Ok(data_map) => data_map,
            Err(e) => {
                warn!("failed to build data map from chunk: {}", e);
                return 0;
            }
        };
        let local_chunk_getter = self.chunk_getter.clone();

        let join_handle = tokio::task::spawn_blocking(move || {
            let get_chunk_functor = blocking_chunk_getter(local_chunk_getter);
            match streaming_decrypt(&data_map, get_chunk_functor) {
                Ok(stream) => stream.file_size(),
                Err(e) => {
                    warn!("failed to call streaming_decrypt: {}", e);
                    0
                }
            }
        });
        join_handle.await.unwrap_or(0)
    }

    /// Returns the half-open source byte range of each chunk, in order, covering `0..file_size`.
    ///
    /// Any read within a chunk fetches and decrypts the whole chunk, so callers can use these
    /// ranges to read whole chunks without wasted fetches. Child (shrunk) data maps are resolved
    /// to their root data map first, which may fetch chunks. If the data map chunk is not a data
    /// map, it is treated as raw data and a single range covering its bytes is returned.
    pub async fn get_chunk_ranges(&self) -> Result<Vec<Range<u64>>> {
        let data_map_builder = DataMapBuilder::new(self.chunk_getter.clone(), self.download_threads);
        let data_map = match data_map_builder.get_data_map_from_bytes(&self.data_map_chunk_bytes).await {
            Ok(data_map) => data_map,
            Err(_) => return Ok(vec![0..self.data_map_chunk_bytes.len() as u64]),
        };
        let local_chunk_getter = self.chunk_getter.clone();

        let join_handle = tokio::task::spawn_blocking(move || {
            let root_data_map = if data_map.is_child() {
                let get_chunk_functor = blocking_chunk_getter(local_chunk_getter);
                get_root_data_map_parallel(data_map, &get_chunk_functor)?
            } else {
                data_map
            };
            let index = DataMapIndex::new(&root_data_map)?;
            Ok::<_, self_encryption::Error>((0..index.infos().len()).map(|i| index.chunk_range(i)).collect())
        });
        match join_handle.await {
            Ok(Ok(ranges)) => Ok(ranges),
            Ok(Err(e)) => Err(Error::InvalidData(format!("failed to get chunk ranges: {e}"))),
            Err(e) => Err(Error::InvalidData(format!("failed to join chunk ranges task: {e}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;
    use self_encryption::{encrypt, hash::content_hash, MAX_CHUNK_SIZE};

    #[derive(Clone)]
    struct MemoryChunkGetter {
        chunks: Arc<HashMap<[u8; 32], Bytes>>,
    }

    #[async_trait]
    impl ChunkGetter for MemoryChunkGetter {
        async fn chunk_get(&self, address: &XorName) -> Result<Option<DataChunk>> {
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
        ChunkStreamer::new("test".to_string(), data_map_bytes, MemoryChunkGetter { chunks: Arc::new(chunks) }, 4)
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
        assert_eq!(streamer.get_stream_size().await as u64, ranges.last().unwrap().end);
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
        let getter = MemoryChunkGetter { chunks: Arc::new(HashMap::new()) };
        let streamer = ChunkStreamer::new("raw".to_string(), raw.clone(), getter, 4);
        assert_eq!(streamer.get_chunk_ranges().await.unwrap(), vec![0..raw.len() as u64]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_chunk_ranges_missing_chunk_errors() {
        let file_size = 3 * MAX_CHUNK_SIZE + 5;
        let (data_map, _) = encrypt(test_bytes(file_size)).unwrap();
        let data_map_bytes = Bytes::from(rmp_serde::to_vec(&data_map).unwrap());
        let getter = MemoryChunkGetter { chunks: Arc::new(HashMap::new()) };
        let streamer = ChunkStreamer::new("missing".to_string(), data_map_bytes, getter, 4);
        assert!(streamer.get_chunk_ranges().await.is_err());
    }
}
