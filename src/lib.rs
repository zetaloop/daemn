#![doc = include_str!("../README.md")]

use std::{
    io::{self, IoSlice, IoSliceMut, Read, Write},
    sync::Arc,
};

mod process;
mod service;
mod user;

pub use process::{Daemon, Process, Stdio};
pub use service::{activate, activate_with, wait_for_service};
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

pub fn listen(name: &str) -> io::Result<Listener> {
    validate_name(name)?;
    Ok(Listener {
        inner: sys::listen(name)?,
    })
}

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
    pub fn accept(&mut self) -> io::Result<Stream> {
        self.inner.accept()
    }

    pub fn incoming(&mut self) -> impl Iterator<Item = io::Result<Stream>> + '_ {
        std::iter::repeat_with(|| self.accept())
    }
}

impl Stream {
    fn new(socket: sys::Stream, pid: io::Result<u32>, user: io::Result<User>) -> Self {
        Self {
            inner: Arc::new(Connection { socket, pid, user }),
        }
    }

    pub fn peer_pid(&self) -> io::Result<u32> {
        self.inner.pid.as_ref().copied().map_err(copy_error)
    }

    pub fn peer_user(&self) -> io::Result<User> {
        self.inner.user.as_ref().cloned().map_err(copy_error)
    }

    /// The connection stays open until both halves are dropped or shutdown is called.
    pub fn split(self) -> (ReadHalf, WriteHalf) {
        let reader = Self {
            inner: Arc::clone(&self.inner),
        };
        (ReadHalf(reader), WriteHalf(self))
    }

    /// Shuts down both directions and wakes blocked reads and writes.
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

    /// Shuts down the entire connection, including its writing side.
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

    /// Shuts down the entire connection, including its reading side.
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
