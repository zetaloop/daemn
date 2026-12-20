//! Local named IPC and detached background processes.
//!
//! Endpoints are addressed by name in each platform's native namespace without
//! socket files or reserved ports:
//!
//! | Platform | Namespace | Transport |
//! |---|---|---|
//! | macOS | Mach bootstrap domain | Unix socket pair transferred over `fileport` |
//! | Linux | Network namespace | Abstract Unix stream |
//! | Windows | Local named-pipe namespace | Overlapped byte-mode pipe |
//!
//! Local processes in the same native namespace can connect to each other's
//! endpoints. On macOS, user and GUI domains share Mach names within an account
//! while separate accounts have separate domains; system daemons are visible
//! across user domains.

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

/// Binds `name` verbatim in the platform's native namespace.
///
/// Dropping the returned [`Listener`] leaves accepted streams usable. On
/// Windows, existing pipe instances keep `name` occupied until their handles
/// close.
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

    /// Stops listening and wakes blocked accepts. Accepted streams remain usable.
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

    /// Returns the peer's process ID at the time the connection was established.
    pub fn peer_pid(&self) -> io::Result<u32> {
        self.inner.pid.as_ref().copied().map_err(copy_error)
    }

    /// Returns the peer's OS account at the time the connection was established.
    ///
    /// On Windows, this is available only on accepted server streams when the
    /// client supplies a static security context (as [`connect`] does), and
    /// returns [`io::ErrorKind::Unsupported`] on client streams.
    pub fn peer_user(&self) -> io::Result<User> {
        self.inner.user.as_ref().cloned().map_err(copy_error)
    }

    /// Splits the stream into owned read and write halves sharing the connection.
    ///
    /// Dropping one half does not close that direction or send EOF; the
    /// connection stays open until all halves are dropped or [`Stream::shutdown`]
    /// is called.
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
