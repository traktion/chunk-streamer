use std::time::Instant;
use ant_core::data::error::{Error, Result};
use ant_core::data::{DataMap};
use bytes::Bytes;
use log::debug;
use self_encryption::{encrypt, EncryptedChunk};

pub struct ChunkEncrypter {
}

impl ChunkEncrypter {
    pub fn new() -> Self {
        Self {}
    }

    /// Self-encrypts `bytes`, returning the encrypted chunks and the data map.
    ///
    /// Encryption is CPU-bound, so it runs on tokio's blocking thread pool rather than
    /// the calling async executor thread. Must be called from within a tokio runtime.
    ///
    /// `is_public` is currently ignored: the data map chunk is never added to the
    /// returned chunks. It is kept for API compatibility.
    pub async fn encrypt(
        &self,
        is_public: bool,
        bytes: Bytes
    ) -> Result<(Vec<EncryptedChunk>, DataMap)> {
        tokio::task::spawn_blocking(move || Self::encrypt_bytes(is_public, bytes))
            .await
            .map_err(|error| Error::Encryption(format!("encryption task failed: {error}")))?
    }

    /// Synchronous variant of [`ChunkEncrypter::encrypt`]. Blocks the current thread for
    /// the whole encryption, so do not call it directly on an async executor thread.
    pub fn encrypt_blocking(
        &self,
        is_public: bool,
        bytes: Bytes
    ) -> Result<(Vec<EncryptedChunk>, DataMap)> {
        Self::encrypt_bytes(is_public, bytes)
    }

    fn encrypt_bytes(
        _is_public: bool,
        bytes: Bytes
    ) -> Result<(Vec<EncryptedChunk>, DataMap)> {
        let start = Instant::now();
        let (data_map_chunk, chunks) = encrypt(bytes)
            .map_err(|error| Error::Encryption(error.to_string()))?;
        debug!("Encryption took: {:.2?}", start.elapsed());
        Ok((chunks, data_map_chunk))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn test_bytes() -> Bytes {
        Bytes::from((0..3 * 1024 * 1024).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
    }

    #[tokio::test]
    async fn encrypt_matches_encrypt_blocking() {
        let encrypter = ChunkEncrypter::new();
        let (async_chunks, async_map) = encrypter.encrypt(true, test_bytes()).await.unwrap();
        let (sync_chunks, sync_map) = encrypter.encrypt_blocking(true, test_bytes()).unwrap();
        assert_eq!(async_map, sync_map);
        assert_eq!(
            async_chunks.iter().map(|c| c.content.clone()).collect::<Vec<_>>(),
            sync_chunks.iter().map(|c| c.content.clone()).collect::<Vec<_>>()
        );
    }

    /// On a single-threaded runtime, a ticking task can only make progress during
    /// encryption if `encrypt` does not occupy the executor thread.
    #[tokio::test(flavor = "current_thread")]
    async fn encrypt_does_not_block_executor() {
        let ticks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ticker_ticks = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(1)).await;
                ticker_ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
        let bytes = Bytes::from(vec![7u8; 32 * 1024 * 1024]);
        ChunkEncrypter::new().encrypt(false, bytes).await.unwrap();
        ticker.abort();
        assert!(ticks.load(std::sync::atomic::Ordering::Relaxed) > 0);
    }
}
