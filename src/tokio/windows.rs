use std::{
    ffi::c_void,
    future::Future,
    io,
    os::windows::io::{AsRawHandle, OwnedHandle},
    pin::Pin,
    ptr,
    sync::Arc,
    task::{Context, Poll, ready},
};

use ::tokio::{io::ReadBuf, sync::oneshot};
use windows_sys::Win32::{
    Foundation::{
        ERROR_BROKEN_PIPE, ERROR_IO_PENDING, ERROR_PIPE_BUSY, ERROR_PIPE_NOT_CONNECTED, HANDLE,
    },
    Storage::FileSystem::{ReadFile, WriteFile},
    System::{
        IO::OVERLAPPED,
        Pipes::ConnectNamedPipe,
        Threading::{
            CancelThreadpoolIo, CloseThreadpoolIo, CreateThreadpoolIo, PTP_CALLBACK_INSTANCE,
            PTP_IO, StartThreadpoolIo,
        },
    },
};

use super::{Security, cancel, connected, create_pipe, open, peer, wide};
use crate::tokio::{RETRY, Stream};

#[derive(Debug)]
struct CompletionPort(PTP_IO);

impl Drop for CompletionPort {
    fn drop(&mut self) {
        unsafe { CloseThreadpoolIo(self.0) }
    }
}

#[derive(Debug)]
struct Pipe {
    handle: OwnedHandle,
    port: Arc<CompletionPort>,
}

#[repr(C)]
struct Operation {
    overlapped: OVERLAPPED,
    data: Vec<u8>,
    sender: oneshot::Sender<Completion>,
    _port: Arc<CompletionPort>,
}

type Completion = io::Result<(Vec<u8>, usize)>;
type Pending = oneshot::Receiver<Completion>;

unsafe extern "system" fn completed(
    _: PTP_CALLBACK_INSTANCE,
    _: *mut c_void,
    op: *mut c_void,
    error: u32,
    bytes: usize,
    _: PTP_IO,
) {
    // The completion owns the allocation from the moment the OS accepts this operation.
    let op = unsafe { Box::from_raw(op.cast::<Operation>()) };
    let result = if error == 0 {
        Ok((op.data, bytes))
    } else {
        Err(io::Error::from_raw_os_error(error as i32))
    };
    let _ = op.sender.send(result);
}

impl Pipe {
    fn new(handle: OwnedHandle) -> io::Result<Self> {
        let port = unsafe {
            CreateThreadpoolIo(
                handle.as_raw_handle(),
                Some(completed),
                ptr::null_mut(),
                ptr::null(),
            )
        };
        if port == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            handle,
            port: Arc::new(CompletionPort(port)),
        })
    }

    fn start(
        &self,
        data: Vec<u8>,
        offset: usize,
        submit: impl FnOnce(HANDLE, *mut u8, u32, *mut OVERLAPPED) -> i32,
    ) -> io::Result<Pending> {
        let (sender, pending) = oneshot::channel();
        let mut op = Box::new(Operation {
            overlapped: OVERLAPPED::default(),
            data,
            sender,
            _port: self.port.clone(),
        });
        let buf = op.data[offset..].as_mut_ptr();
        let len = (op.data.len() - offset) as u32;
        let op = Box::into_raw(op);
        unsafe { StartThreadpoolIo(self.port.0) };
        if submit(self.handle.as_raw_handle(), buf, len, op.cast()) == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                // No callback is scheduled for a synchronous failure.
                unsafe {
                    CancelThreadpoolIo(self.port.0);
                    drop(Box::from_raw(op));
                }
                return Err(error);
            }
        }
        Ok(pending)
    }

    fn write(&self, bytes: Vec<u8>, offset: usize) -> io::Result<Pending> {
        self.start(bytes, offset, |h, buf, len, op| unsafe {
            WriteFile(h, buf.cast(), len, ptr::null_mut(), op)
        })
    }
}

fn result(pending: &mut Pending, cx: &mut Context<'_>) -> Poll<Completion> {
    Pin::new(pending)
        .poll(cx)
        .map(|r| r.expect("missing I/O completion"))
}

#[derive(Debug)]
enum Write {
    Idle,
    Pending(Pending, usize),
    Failed(io::Error),
}

#[derive(Debug)]
pub(crate) struct Socket {
    pipe: Pipe,
    reading: Option<Pending>,
    buffered: io::Cursor<Vec<u8>>,
    write: Write,
}

impl Socket {
    fn from_pipe(pipe: Pipe) -> Self {
        Self {
            pipe,
            reading: None,
            buffered: io::Cursor::default(),
            write: Write::Idle,
        }
    }

    pub(crate) fn new(stream: super::Stream) -> io::Result<Self> {
        let handle = stream
            .handle
            .into_inner()
            .unwrap()
            .ok_or(io::ErrorKind::NotConnected)?;
        Pipe::new(handle).map(Self::from_pipe)
    }

    pub(crate) fn abort(&mut self) -> io::Result<()> {
        cancel(self.pipe.handle.as_raw_handle())?;
        self.reading = None;
        self.write = Write::Idle;
        Ok(())
    }

    pub(crate) fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            let start = self.buffered.position() as usize;
            let available = &self.buffered.get_ref()[start..];
            if !available.is_empty() {
                let n = buf.remaining().min(available.len());
                buf.put_slice(&available[..n]);
                self.buffered.set_position((start + n) as u64);
                return Poll::Ready(Ok(()));
            }
            let received = if let Some(op) = &mut self.reading {
                let r = ready!(result(op, cx));
                self.reading = None;
                r
            } else {
                let mut data = std::mem::take(self.buffered.get_mut());
                self.buffered.set_position(0);
                data.resize(buf.remaining().min(u32::MAX as usize), 0);
                match self.pipe.start(data, 0, |h, p, n, op| unsafe {
                    ReadFile(h, p.cast(), n, ptr::null_mut(), op)
                }) {
                    Ok(op) => {
                        self.reading = Some(op);
                        continue;
                    }
                    Err(error) => Err(error),
                }
            };
            match received {
                Ok((_, 0)) => return Poll::Ready(Ok(())),
                Ok((mut data, n)) => {
                    data.truncate(n);
                    self.buffered = io::Cursor::new(data);
                }
                Err(error) if matches!(error.raw_os_error(), Some(code) if code == ERROR_BROKEN_PIPE as i32 || code == ERROR_PIPE_NOT_CONNECTED as i32) =>
                {
                    return Poll::Ready(Ok(()));
                }
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }

    pub(crate) fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        ready!(self.poll_flush(cx))?;
        let len = buf.len().min(u32::MAX as usize);
        self.write = Write::Pending(self.pipe.write(buf[..len].to_vec(), 0)?, 0);
        Poll::Ready(Ok(len))
    }

    pub(crate) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            self.write = match &mut self.write {
                Write::Idle => return Poll::Ready(Ok(())),
                Write::Failed(error) => return Poll::Ready(Err(crate::copy_error(error))),
                Write::Pending(op, pos) => match ready!(result(op, cx)) {
                    Err(error) => Write::Failed(error),
                    Ok((_, 0)) => Write::Failed(io::ErrorKind::WriteZero.into()),
                    Ok((data, n)) if *pos + n < data.len() => match self.pipe.write(data, *pos + n)
                    {
                        Ok(op) => Write::Pending(op, *pos + n),
                        Err(error) => Write::Failed(error),
                    },
                    Ok(_) => Write::Idle,
                },
            };
        }
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        if self.reading.is_some() || matches!(self.write, Write::Pending(..)) {
            let _ = cancel(self.pipe.handle.as_raw_handle());
        }
    }
}

#[derive(Debug)]
pub(crate) struct Listener {
    name: Vec<u16>,
    security: Security,
    pipe: Pipe,
    connecting: Option<Pending>,
}

impl Listener {
    pub(crate) fn new(listener: super::Listener) -> io::Result<Self> {
        let handle = listener
            .state
            .into_inner()
            .unwrap()
            .pending
            .ok_or(io::ErrorKind::NotConnected)?;
        Ok(Self {
            name: listener.name,
            security: listener.security,
            pipe: Pipe::new(handle)?,
            connecting: None,
        })
    }

    pub(crate) fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Stream>> {
        loop {
            let completion = if let Some(op) = &mut self.connecting {
                let result = ready!(result(op, cx));
                self.connecting = None;
                result.map(|_| ())
            } else {
                match self.pipe.start(Vec::new(), 0, |h, _, _, op| unsafe {
                    ConnectNamedPipe(h, op)
                }) {
                    Ok(op) => {
                        self.connecting = Some(op);
                        continue;
                    }
                    Err(error) => Err(error),
                }
            };
            let accepted = connected(self.pipe.handle.as_raw_handle(), completion)?;
            let next = Pipe::new(create_pipe(&self.name, &self.security, false)?)?;
            let pipe = std::mem::replace(&mut self.pipe, next);
            if accepted {
                return Poll::Ready(Ok(stream(pipe, true)));
            }
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if self.connecting.is_some() {
            let _ = cancel(self.pipe.handle.as_raw_handle());
        }
    }
}

pub(crate) async fn connect(name: &str) -> io::Result<Stream> {
    let name = wide(&format!(r"\\.\pipe\{name}"));
    loop {
        match open(&name) {
            Ok(handle) => return Ok(stream(Pipe::new(handle)?, false)),
            Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                ::tokio::time::sleep(RETRY).await
            }
            Err(error) => return Err(error),
        }
    }
}

fn stream(pipe: Pipe, server: bool) -> Stream {
    let (pid, user) = peer(pipe.handle.as_raw_handle(), server);
    Stream::new(Socket::from_pipe(pipe), pid, user)
}
