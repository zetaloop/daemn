use daemn::tokio as ipc;
use napi::{Result, bindgen_prelude::Buffer};
use napi_derive::napi;
use std::sync::Arc;
use tokio::sync::Notify;

pub mod process;

#[napi]
#[derive(Clone, Default)]
pub struct Cancellation(Arc<Notify>);

#[napi]
impl Cancellation {
    #[napi(constructor)]
    pub fn new() -> Self {
        Self::default()
    }

    #[napi]
    pub fn cancel(&self) {
        self.0.notify_one();
    }
}

async fn cancellable<T>(
    cancel: Option<&Cancellation>,
    operation: impl Future<Output = std::io::Result<T>>,
) -> Result<T> {
    let Some(cancel) = cancel else {
        return Ok(operation.await?);
    };
    tokio::select! {
        biased;
        _ = cancel.0.notified() => Err(napi::Error::from_reason("Operation aborted")),
        result = operation => Ok(result?),
    }
}

#[napi]
pub struct Connection(daemn_bindings::Connection);

impl From<ipc::Stream> for Connection {
    fn from(stream: ipc::Stream) -> Self {
        Self(stream.into())
    }
}

#[napi]
impl Connection {
    #[napi]
    pub fn peer_pid(&self) -> Result<u32> {
        self.0
            .pid
            .as_ref()
            .copied()
            .map_err(|e| napi::Error::from_reason(e.to_string()))
    }

    #[napi]
    pub fn peer_user(&self) -> Result<String> {
        self.0
            .user
            .as_ref()
            .map(ToString::to_string)
            .map_err(|e| napi::Error::from_reason(e.to_string()))
    }

    #[napi]
    pub async fn read(&self, size: u32) -> Result<Buffer> {
        Ok(self.0.read(size as usize).await?.into())
    }

    #[napi]
    pub async fn write(&self, data: Buffer) -> Result<()> {
        Ok(self.0.write(&data).await?)
    }

    #[napi]
    pub async fn shutdown(&self) -> Result<()> {
        Ok(self.0.shutdown().await?)
    }

    #[napi]
    pub fn abort(&self) -> Result<()> {
        Ok(self.0.abort()?)
    }
}

#[napi]
pub async fn connect(name: String, cancel: Option<&Cancellation>) -> Result<Connection> {
    cancellable(cancel, ipc::connect(&name))
        .await
        .map(Into::into)
}

#[napi]
pub struct Listener(ipc::Listener);

#[napi]
impl Listener {
    #[napi(constructor, async_runtime)]
    pub fn new(name: String) -> Result<Self> {
        Ok(Self(ipc::listen(&name)?))
    }

    #[napi]
    pub async fn accept(&self, cancel: Option<&Cancellation>) -> Result<Option<Connection>> {
        cancellable(cancel, async {
            match self.0.accept().await {
                Ok(stream) => Ok(Some(stream.into())),
                Err(e) if e.kind() == std::io::ErrorKind::NotConnected => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await
    }

    #[napi]
    pub fn close(&self) -> Result<()> {
        Ok(self.0.shutdown()?)
    }
}

#[napi]
pub fn current_user() -> Result<String> {
    Ok(daemn::User::current()?.to_string())
}
