//! Connect to local services by name and start them on demand.
//!
//! Use [`connect`] for a running service or [`activate`] to start one if needed. Concurrent callers share one startup attempt and get separate connections.
//!
//! Each platform resolves names without socket files or fixed ports:
//!
//! | Platform | Namespace | Transport |
//! |---|---|---|
//! | macOS | Mach bootstrap domain | Unix socket pair |
//! | Linux | Network namespace | Abstract Unix socket |
//! | Windows | Local machine | Named pipe in byte mode |
//!
//! On Linux and Windows, different accounts can share a namespace. On macOS, each account has its own Mach names, shared between its user and GUI domains. System services are visible across accounts.

use std::{
    io::{self, IoSlice, IoSliceMut, Read, Write},
    sync::Arc,
};

mod process;
mod service;
#[cfg(feature = "tokio")]
pub mod tokio;
mod user;

pub use process::{Daemon, Process, Stdio};
pub use service::{Activation, activate, activate_with, coordinate, wait_for_service};
pub use user::User;

#[cfg(target_os = "linux")]
#[path = "linux.rs"]
mod sys;
#[cfg(target_os = "macos")]
#[path = "macos.rs"]
mod sys;
#[cfg(windows)]
#[path = "windows.rs"]
mod sys;

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
compile_error!("daemn supports Linux, macOS, and Windows");

#[derive(Debug)]
pub struct Listener {
    inner: sys::Listener,
}

#[derive(Debug)]
pub struct Stream {
    inner: Arc<Connection>,
}

#[derive(Debug)]
struct Connection {
    socket: sys::Stream,
    pid: io::Result<u32>,
    user: io::Result<User>,
}

#[derive(Debug)]
pub struct ReadHalf(Stream);

#[derive(Debug)]
pub struct WriteHalf(Stream);

/// Listens under the exact name supplied by the caller.
///
/// On Windows, existing connections keep the name in use even after the listener closes.
pub fn listen(name: &str) -> io::Result<Listener> {
    validate_name(name)?;
    Ok(Listener {
        inner: sys::listen(name)?,
    })
}

/// Connects to an existing endpoint without starting a process.
pub fn connect(name: &str) -> io::Result<Stream> {
    validate_name(name)?;
    sys::connect(name)
}

fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "endpoint names must be nonempty and contain no NUL bytes",
        ));
    }
    Ok(())
}

impl Listener {
    /// Returns [`io::ErrorKind::NotConnected`] when the listener is shut down.
    pub fn accept(&self) -> io::Result<Stream> {
        self.inner.accept()
    }

    /// Ends when the listener is shut down.
    pub fn incoming(&self) -> impl Iterator<Item = io::Result<Stream>> + '_ {
        std::iter::from_fn(|| match self.accept() {
            Err(error) if error.kind() == io::ErrorKind::NotConnected => None,
            result => Some(result),
        })
    }

    /// Wakes callers blocked in [`Self::accept`] and ends [`Self::incoming`]. Existing connections stay open.
    pub fn shutdown(&self) -> io::Result<()> {
        self.inner.shutdown()
    }
}

impl Stream {
    fn new(socket: sys::Stream, pid: io::Result<u32>, user: io::Result<User>) -> Self {
        Self {
            inner: Arc::new(Connection { socket, pid, user }),
        }
    }

    /// Returns the peer's process ID at connection time.
    ///
    /// On Linux this returns [`io::ErrorKind::Unsupported`] if the peer has no PID in the caller's PID namespace.
    pub fn peer_pid(&self) -> io::Result<u32> {
        self.inner.pid.as_ref().copied().map_err(copy_error)
    }

    /// Returns the peer's OS account at connection time.
    ///
    /// On Windows, the server can identify clients that provide a static security context, as [`connect`] does. On the client, this returns [`io::ErrorKind::Unsupported`].
    pub fn peer_user(&self) -> io::Result<User> {
        self.inner.user.as_ref().cloned().map_err(copy_error)
    }

    /// Dropping one half leaves the other usable. Dropping the writer alone does not signal EOF to the peer.
    pub fn split(self) -> (ReadHalf, WriteHalf) {
        let reader = Self {
            inner: Arc::clone(&self.inner),
        };
        (ReadHalf(reader), WriteHalf(self))
    }

    /// Closes both directions of the connection and wakes blocked reads and writes.
    pub fn shutdown(&self) -> io::Result<()> {
        #[cfg(unix)]
        {
            self.inner.socket.shutdown(std::net::Shutdown::Both)
        }
        #[cfg(windows)]
        {
            self.inner.socket.shutdown()
        }
    }
}

impl ReadHalf {
    pub fn peer_pid(&self) -> io::Result<u32> {
        self.0.peer_pid()
    }

    pub fn peer_user(&self) -> io::Result<User> {
        self.0.peer_user()
    }

    pub fn reunite(self, writer: WriteHalf) -> Result<Stream, (Self, WriteHalf)> {
        if Arc::ptr_eq(&self.0.inner, &writer.0.inner) {
            Ok(self.0)
        } else {
            Err((self, writer))
        }
    }

    /// Closes both directions of the underlying connection.
    pub fn shutdown(&self) -> io::Result<()> {
        self.0.shutdown()
    }
}

impl WriteHalf {
    pub fn peer_pid(&self) -> io::Result<u32> {
        self.0.peer_pid()
    }

    pub fn peer_user(&self) -> io::Result<User> {
        self.0.peer_user()
    }

    /// Closes both directions of the underlying connection.
    pub fn shutdown(&self) -> io::Result<()> {
        self.0.shutdown()
    }
}

fn copy_error(error: &io::Error) -> io::Error {
    error
        .raw_os_error()
        .map_or_else(|| error.kind().into(), io::Error::from_raw_os_error)
}

impl Read for &Stream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        (&self.inner.socket).read(buffer)
    }

    fn read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        (&self.inner.socket).read_vectored(buffers)
    }
}

impl Read for Stream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        (&*self).read(buffer)
    }

    fn read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        (&*self).read_vectored(buffers)
    }
}

impl Write for &Stream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        (&self.inner.socket).write(buffer)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        (&self.inner.socket).write_vectored(buffers)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&self.inner.socket).flush()
    }
}

impl Write for Stream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        (&*self).write(buffer)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        (&*self).write_vectored(buffers)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self).flush()
    }
}

impl Read for &ReadHalf {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        (&self.0).read(buffer)
    }

    fn read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        (&self.0).read_vectored(buffers)
    }
}

impl Read for ReadHalf {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.read(buffer)
    }

    fn read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        self.0.read_vectored(buffers)
    }
}

impl Write for &WriteHalf {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        (&self.0).write(buffer)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        (&self.0).write_vectored(buffers)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&self.0).flush()
    }
}

impl Write for WriteHalf {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0.write(buffer)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        self.0.write_vectored(buffers)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
