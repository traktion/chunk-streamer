use std::sync::Arc;
use crate::chunk_streamer::ChunkGetter;
use bytes::Bytes;
use log::{debug, info, warn};
use self_encryption::{DataMapIndex, Error};
use tokio::sync::mpsc::Sender;
use tokio::task::JoinHandle;

pub struct ChunkSender<T> {
    sender: Sender<JoinHandle<Result<Bytes, Error>>>,
    id: String,
    chunk_getter: T,
    index: Arc<DataMapIndex>,
}

impl<T: ChunkGetter> ChunkSender<T> {
    pub fn new(sender: Sender<JoinHandle<Result<Bytes, Error>>>, id: String, chunk_getter: T, index: Arc<DataMapIndex>) -> ChunkSender<T> {
        ChunkSender { sender, id, chunk_getter, index }
    }

    /// Sends one task per chunk overlapping the inclusive range `range_from..=range_to`, in order.
    ///
    /// Each task fetches and decrypts its chunk once, then trims it to the requested bytes. The
    /// range is clamped to the end of the file; a range starting at or past the end sends nothing.
    /// The channel capacity bounds how many tasks run ahead of the receiver.
    pub async fn send(&self, range_from: u64, range_to: u64) {
        let end = range_to.saturating_add(1).min(self.index.file_size());
        if range_from >= end {
            debug!("Nothing to send for range_from [{}] to range_to [{}] for ID [{}]", range_from, range_to, self.id);
            return;
        }

        for chunk_index in self.index.chunks_overlapping(range_from..end) {
            let span = self.index.chunk_range(chunk_index);
            let from = usize::try_from(range_from.max(span.start) - span.start).expect("chunk offset fits usize");
            let to = usize::try_from(end.min(span.end) - span.start).expect("chunk offset fits usize");
            let address = self.index.infos()[chunk_index].dst_hash;
            info!("Async fetch chunk [{}] holding [{:?}], sending [{}..{}] for ID [{}], channel capacity [{}] of [{}]",
                chunk_index, span, from, to, self.id, self.sender.capacity(), self.sender.max_capacity());

            let local_index = self.index.clone();
            let local_chunk_getter = self.chunk_getter.clone();
            let join_handle = tokio::spawn(async move {
                let content = match local_chunk_getter.chunk_get(&address.0).await {
                    Ok(Some(chunk)) => chunk.content,
                    Ok(None) => return Err(Error::Generic(format!("chunk not found: {address:?}"))),
                    Err(e) => return Err(Error::Generic(e.to_string())),
                };
                let plaintext = tokio::task::spawn_blocking(move || local_index.decrypt_chunk(chunk_index, &content))
                    .await
                    .map_err(|e| Error::Generic(format!("decrypt task failed: {e}")))??;
                Ok(plaintext.slice(from..to))
            });
            if let Err(e) = self.sender.send(join_handle).await {
                warn!("Send aborted: {}", e);
                break;
            }
        }
    }
}
