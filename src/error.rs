use ant_core::data::XorName;
use std::fmt;

/// Errors from resolving, fetching and decrypting streamed data.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// `ChunkGetter::chunk_get` returned `Ok(None)`: the chunk does not exist.
    #[error("chunk not found: {}", Address(.address))]
    ChunkNotFound { address: XorName },

    /// `ChunkGetter::chunk_get` returned an error.
    #[error("chunk fetch failed for {}: {source}", Address(.address))]
    ChunkFetch {
        address: XorName,
        #[source]
        source: ant_core::data::error::Error,
    },

    /// A chunk or data map could not be decrypted.
    #[error("decryption failed: {0}")]
    Decryption(#[source] self_encryption::Error),

    /// The data map could not be deserialised, resolved or indexed.
    #[error("invalid data map: {0}")]
    DataMap(String),

    /// A background task panicked or was cancelled.
    #[error("task failed: {0}")]
    Task(String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(crate) fn from_chunk_get(address: XorName, result: ant_core::data::error::Result<Option<ant_core::data::DataChunk>>) -> Result<bytes::Bytes> {
        match result {
            Ok(Some(chunk)) => Ok(chunk.content),
            Ok(None) => Err(Error::ChunkNotFound { address }),
            Err(source) => Err(Error::ChunkFetch { address, source }),
        }
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Error::Task(error.to_string())
    }
}

/// Formats a chunk address as hex.
struct Address<'a>(&'a XorName);

impl fmt::Display for Address<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}
