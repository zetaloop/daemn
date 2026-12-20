//! Enable the `tokio` feature for asynchronous I/O. Connecting to a busy endpoint can require both I/O and timer support from the runtime.
//!
//! Synchronous and asynchronous callers share endpoint names and startup reservations.
//! Existing streams and listeners can join the runtime with [`crate::Stream::into_async`] and [`crate::Listener::into_async`].

use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll, Waker, ready},
};

use ::tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::{User, copy_error};

mod endpoint;
pub use crate::service::asynchronous::{activate, activate_with, coordinate, wait_for_service};
pub use endpoint::{Listener, connect, listen};

pub(crate) const RETRY: std::time::Duration =
    std::time::Duration::from_millis(crate::service::RETRY_MS as u64);

#[cfg(unix)]
pub(crate) mod unix;
#[cfg(windows)]
use crate::sys::asynchronous::Socket;
#[cfg(unix)]
use unix::Socket;

/// `flush` waits for local writes to complete. `shutdown` flushes and closes both directions, including any outstanding read.
/// To read a reply, delimit the request in the protocol and use `flush` instead of `shutdown`.
///
/// If a shutdown is cancelled while flushing, new writes remain disabled. Resume shutdown or call [`Stream::abort`].
#[derive(Debug)]
pub struct Stream {
    inner: Arc<Connection>,
}

#[derive(Debug)]
struct Connection {
    io: Mutex<Io>,
    pid: io::Result<u32>,
    user: io::Result<User>,
}

#[derive(Debug)]
enum State {
    Connected { socket: Socket, closing: bool },
    Closed,
    Aborted,
}

#[derive(Debug)]
struct Io {
    state: State,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

#[derive(Debug)]
pub struct ReadHalf(Stream);
#[derive(Debug)]
pub struct WriteHalf(Stream);

/// Permission to interrupt a connection without keeping it open.
#[derive(Clone, Debug)]
pub struct AbortHandle(Weak<Connection>);

impl AbortHandle {
    pub fn abort(&self) -> io::Result<()> {
        match self.0.upgrade() {
            Some(inner) => Stream { inner }.abort(),
            None => Ok(()),
        }
    }
}

impl crate::Stream {
    /// Transfers the connection and its peer identity to the asynchronous stream.
    pub fn into_async(self) -> io::Result<Stream> {
        let crate::Connection { socket, pid, user } =
            Arc::into_inner(self.inner).expect("whole stream has both halves");
        Ok(Stream::new(Socket::new(socket)?, pid, user))
    }
}

impl Stream {
    pub(crate) fn new(socket: Socket, pid: io::Result<u32>, user: io::Result<User>) -> Self {
        Self {
            inner: Arc::new(Connection {
                io: Mutex::new(Io {
                    state: State::Connected {
                        socket,
                        closing: false,
                    },
                    reader: None,
                    writer: None,
                }),
                pid,
                user,
            }),
        }
    }

    pub fn peer_pid(&self) -> io::Result<u32> {
        self.inner.pid.as_ref().copied().map_err(copy_error)
    }

    /// Reports the same connection-time account as [`crate::Stream::peer_user`], with the same platform limitations.
    pub fn peer_user(&self) -> io::Result<User> {
        self.inner.user.as_ref().cloned().map_err(copy_error)
    }

    /// Dropping one half leaves the other usable and sends no EOF.
    pub fn split(self) -> (ReadHalf, WriteHalf) {
        (
            ReadHalf(Self {
                inner: self.inner.clone(),
            }),
            WriteHalf(self),
        )
    }

    pub fn abort_handle(&self) -> AbortHandle {
        AbortHandle(Arc::downgrade(&self.inner))
    }

    /// Interrupts local reads, writes and pending shutdown with [`io::ErrorKind::ConnectionAborted`].
    pub fn abort(&self) -> io::Result<()> {
        let mut io = self.inner.io.lock().unwrap();
        let State::Connected { socket, .. } = &mut io.state else {
            return Ok(());
        };
        let result = socket.abort();
        io.state = State::Aborted;
        let (reader, writer) = (io.reader.take(), io.writer.take());
        drop(io);
        if let Some(w) = reader {
            w.wake();
        }
        if let Some(w) = writer {
            w.wake();
        }
        result
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut io = self.inner.io.lock().unwrap();
        let result = match &mut io.state {
            State::Connected { socket, .. } => socket.poll_read(cx, buf),
            State::Closed => return Poll::Ready(Ok(())),
            State::Aborted => return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into())),
        };
        io.reader = result.is_pending().then(|| cx.waker().clone());
        result
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut io = self.inner.io.lock().unwrap();
        let result = match &mut io.state {
            State::Connected {
                socket,
                closing: false,
            } => socket.poll_write(cx, buf),
            State::Aborted => return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into())),
            _ => return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
        };
        io.writer = result.is_pending().then(|| cx.waker().clone());
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.finish(cx, false)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.finish(cx, true)
    }
}

impl Stream {
    fn finish(&self, cx: &mut Context<'_>, shutdown: bool) -> Poll<io::Result<()>> {
        let mut io = self.inner.io.lock().unwrap();
        let result = match &mut io.state {
            State::Closed => return Poll::Ready(Ok(())),
            State::Aborted => return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into())),
            State::Connected { socket, closing } => {
                *closing |= shutdown;
                socket.poll_flush(cx)
            }
        };
        io.writer = result.is_pending().then(|| cx.waker().clone());
        ready!(result)?;
        if shutdown {
            io.state = State::Closed;
            let reader = io.reader.take();
            drop(io);
            if let Some(w) = reader {
                w.wake();
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl ReadHalf {
    pub fn reunite(self, writer: WriteHalf) -> Result<Stream, (Self, WriteHalf)> {
        if Arc::ptr_eq(&self.0.inner, &writer.0.inner) {
            Ok(self.0)
        } else {
            Err((self, writer))
        }
    }
}

macro_rules! half {
    ($ty:ty) => {
        impl $ty {
            pub fn peer_pid(&self) -> io::Result<u32> {
                self.0.peer_pid()
            }
            pub fn peer_user(&self) -> io::Result<User> {
                self.0.peer_user()
            }
            pub fn abort_handle(&self) -> AbortHandle {
                self.0.abort_handle()
            }
            pub fn abort(&self) -> io::Result<()> {
                self.0.abort()
            }
        }
    };
}
half!(ReadHalf);
half!(WriteHalf);

impl AsyncRead for ReadHalf {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for WriteHalf {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
