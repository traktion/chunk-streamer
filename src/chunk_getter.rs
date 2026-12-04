use crate::chunk_streamer::ChunkGetter;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use self_encryption::XorName;

/// Adapts a `ChunkGetter` to self_encryption's blocking batch callback.
///
/// Each batch is fetched with up to `download_threads` requests in flight, and results are
/// returned in request order. Must be called from a blocking context inside a tokio runtime.
pub fn blocking_chunk_getter<T: ChunkGetter>(chunk_getter: T, download_threads: usize) -> impl Fn(&[(usize, XorName)]) -> self_encryption::Result<Vec<(usize, Bytes)>> {
    move |hashes| {
        let fetches = futures::stream::iter(hashes.iter().copied())
            .map(|(index, hash)| {
                let chunk_getter = &chunk_getter;
                async move {
                    match chunk_getter.chunk_get(&hash.0).await {
                        Ok(Some(chunk)) => Ok((index, chunk.content)),
                        Ok(None) => Err(self_encryption::Error::Generic("chunk not found".to_string())),
                        Err(error) => Err(self_encryption::Error::Generic(error.to_string())),
                    }
                }
            })
            .buffered(download_threads.max(1))
            .try_collect::<Vec<_>>();
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(fetches))
    }
}
