#![doc = include_str!("../README.md")]

use std::{
    io::{self, IoSlice, IoSliceMut, Read, Write},
    sync::Arc,
};

mod process;
mod service;

pub use process::spawn;
pub use service::connect_or_spawn;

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

/// A named local endpoint that accepts independent connections.
#[derive(Debug)]
pub struct Listener {
    inner: sys::Listener,
}

/// A full-duplex local byte stream.
#[derive(Debug)]
pub struct Stream {
    inner: Arc<sys::Stream>,
}

/// The reading side of a shared connection.
#[derive(Debug)]
pub struct ReadHalf(Stream);

/// The writing side of a shared connection.
#[derive(Debug)]
pub struct WriteHalf(Stream);

/// Binds a name in the platform's local IPC namespace.
pub fn listen(name: &str) -> io::Result<Listener> {
    validate_name(name)?;
    Ok(Listener {
        inner: sys::listen(name)?,
    })
}

/// Connects to a named local endpoint.
pub fn connect(name: &str) -> io::Result<Stream> {
    validate_name(name)?;
    sys::connect(name).map(Stream::new)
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
    /// Accepts a connection from an independent client.
    pub fn accept(&mut self) -> io::Result<Stream> {
        self.inner.accept().map(Stream::new)
    }

    /// Repeatedly accepts connections.
    pub fn incoming(&mut self) -> impl Iterator<Item = io::Result<Stream>> + '_ {
        std::iter::repeat_with(|| self.accept())
    }
}

impl Stream {
    fn new(inner: sys::Stream) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Splits the connection without duplicating its underlying handle.
    ///
    /// Both halves keep the connection alive. Dropping a half does not send a write-side EOF; the last owner closes the underlying handle.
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
            self.inner.shutdown(std::net::Shutdown::Both)
        }
        #[cfg(windows)]
        {
            self.inner.shutdown()
        }
    }
}

impl ReadHalf {
    /// Shuts down the entire connection, including its writing side.
    pub fn shutdown(&self) -> io::Result<()> {
        self.0.shutdown()
    }
}

impl WriteHalf {
    /// Shuts down the entire connection, including its reading side.
    pub fn shutdown(&self) -> io::Result<()> {
        self.0.shutdown()
    }
}

impl Read for &Stream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.inner.as_ref().read(buffer)
    }

    fn read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        self.inner.as_ref().read_vectored(buffers)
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
        self.inner.as_ref().write(buffer)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        self.inner.as_ref().write_vectored(buffers)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.as_ref().flush()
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
