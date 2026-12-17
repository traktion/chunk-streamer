use crate::chunk_streamer::ChunkGetter;
use crate::error::Error;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use self_encryption::XorName;
use std::sync::{Arc, Mutex};

/// Holds the first typed fetch error seen by a [`blocking_chunk_getter`].
///
/// self_encryption's callback can only return `self_encryption::Error`, so the typed error is
/// kept here for the caller to report instead of the flattened one.
pub type FetchFailure = Arc<Mutex<Option<Error>>>;

/// Adapts a `ChunkGetter` to self_encryption's blocking batch callback.
///
/// Each batch is fetched with up to `download_threads` requests in flight, and results are
/// returned in request order. The first fetch error is stored in `failure`. Must be called from
/// a blocking context inside a tokio runtime.
pub fn blocking_chunk_getter<T: ChunkGetter>(chunk_getter: T, download_threads: usize, failure: FetchFailure) -> impl Fn(&[(usize, XorName)]) -> self_encryption::Result<Vec<(usize, Bytes)>> {
    move |hashes| {
        let fetches = futures::stream::iter(hashes.iter().copied())
            .map(|(index, hash)| {
                let chunk_getter = &chunk_getter;
                async move {
                    let result = chunk_getter.chunk_get(&hash.0).await;
                    Error::from_chunk_get(hash.0, result).map(|content| (index, content))
                }
            })
            .buffered(download_threads.max(1))
            .try_collect::<Vec<_>>();
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(fetches))
            .map_err(|error| {
                let message = error.to_string();
                failure.lock().unwrap().get_or_insert(error);
                self_encryption::Error::Generic(message)
            })
    }
}
