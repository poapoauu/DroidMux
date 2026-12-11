use crate::{AdbStreamError, native_stream::NativeStream, server::ServerStream};
use bytes::Bytes;

/// A service byte stream over a native session or an existing ADB server.
#[derive(Debug, Clone)]
pub struct AdbStream {
    pub(crate) backend: Backend,
}
#[derive(Debug, Clone)]
pub(crate) enum Backend {
    Native(NativeStream),
    Server(ServerStream),
}
impl AdbStream {
    pub(crate) fn native(stream: NativeStream) -> Self {
        Self {
            backend: Backend::Native(stream),
        }
    }
    /// Returns the service name.
    #[must_use]
    pub fn service(&self) -> &str {
        match &self.backend {
            Backend::Native(s) => s.service(),
            Backend::Server(s) => &s.service,
        }
    }
    /// Returns the native local ID, or zero for a server stream.
    #[must_use]
    pub fn local_id(&self) -> u32 {
        match &self.backend {
            Backend::Native(s) => s.local_id(),
            Backend::Server(_) => 0,
        }
    }
    /// Returns the native remote ID, or zero for a server stream.
    #[must_use]
    pub fn remote_id(&self) -> u32 {
        match &self.backend {
            Backend::Native(s) => s.remote_id(),
            Backend::Server(_) => 0,
        }
    }
    /// Maximum size of one write.
    #[must_use]
    pub fn max_payload(&self) -> usize {
        match &self.backend {
            Backend::Native(s) => s.max_payload(),
            Backend::Server(_) => 1024 * 1024,
        }
    }
    /// Reads the next bounded chunk; EOF returns None.
    ///
    /// # Errors
    /// Returns an error when the stream/session fails or a write exceeds its limit.
    pub async fn read(&self) -> Result<Option<Bytes>, AdbStreamError> {
        match &self.backend {
            Backend::Native(s) => s.read().await,
            Backend::Server(s) => s.read().await,
        }
    }
    /// Writes bytes with backpressure.
    ///
    /// # Errors
    /// Returns an error when the stream/session fails or a write exceeds its limit.
    pub async fn write(&self, payload: impl Into<Bytes>) -> Result<(), AdbStreamError> {
        let payload = payload.into();
        if payload.len() > self.max_payload() {
            return Err(AdbStreamError::PayloadTooLarge {
                limit: self.max_payload(),
                actual: payload.len(),
            });
        }
        match &self.backend {
            Backend::Native(s) => s.write(payload).await,
            Backend::Server(s) => s.write(payload).await,
        }
    }
    /// Closes only this service stream.
    ///
    /// # Errors
    /// Returns an error when the stream/session fails or a write exceeds its limit.
    pub async fn close(&self) -> Result<(), AdbStreamError> {
        match &self.backend {
            Backend::Native(s) => s.close().await,
            Backend::Server(s) => {
                s.close();
                Ok(())
            }
        }
    }
    /// Whether the stream has closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        match &self.backend {
            Backend::Native(s) => s.is_closed(),
            Backend::Server(s) => s.is_closed(),
        }
    }
}
