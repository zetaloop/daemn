use std::{future::poll_fn, io, sync::Mutex};

use ::tokio::sync::{Mutex as AsyncMutex, Notify};

use super::Stream;
use crate::sys::asynchronous as sys;

#[derive(Debug)]
pub struct Listener {
    inner: Mutex<Option<sys::Listener>>,
    accepting: AsyncMutex<()>,
    closed: Notify,
}

pub fn listen(name: &str) -> io::Result<Listener> {
    crate::listen(name)?.into_async()
}

pub async fn connect(name: &str) -> io::Result<Stream> {
    crate::validate_name(name)?;
    sys::connect(name).await
}

impl crate::Listener {
    /// Registers the existing endpoint with Tokio, including connections already waiting on it.
    pub fn into_async(self) -> io::Result<Listener> {
        Ok(Listener {
            inner: Mutex::new(Some(sys::Listener::new(self.inner)?)),
            accepting: AsyncMutex::new(()),
            closed: Notify::new(),
        })
    }
}

impl Listener {
    /// Cancelling the wait leaves the next connection available to another call.
    /// Shutting down the listener wakes pending calls with [`io::ErrorKind::NotConnected`].
    pub async fn accept(&self) -> io::Result<Stream> {
        let closed = self.closed.notified();
        if self.inner.lock().unwrap().is_none() {
            return Err(io::ErrorKind::NotConnected.into());
        }
        ::tokio::select! {
            biased;
            _ = closed => Err(io::ErrorKind::NotConnected.into()),
            result = async {
                let _accepting = self.accepting.lock().await;
                poll_fn(|cx| {
                    let mut inner = self.inner.lock().unwrap();
                    inner.as_mut().ok_or(io::ErrorKind::NotConnected)?.poll_accept(cx)
                }).await
            } => result,
        }
    }

    /// Accepted streams remain usable after the listener closes.
    pub fn shutdown(&self) -> io::Result<()> {
        self.inner.lock().unwrap().take();
        self.closed.notify_waiters();
        Ok(())
    }
}
