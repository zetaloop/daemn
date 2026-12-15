use std::{
    io::{self, Read, Write},
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    ptr::{self, NonNull},
    sync::Mutex,
};

use windows_sys::Win32::{
    Foundation::{
        ERROR_BROKEN_PIPE, ERROR_IO_PENDING, ERROR_NO_DATA, ERROR_NOT_FOUND,
        ERROR_OPERATION_ABORTED, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED, ERROR_PIPE_NOT_CONNECTED,
        HANDLE, INVALID_HANDLE_VALUE, LocalFree,
    },
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1},
        SECURITY_ATTRIBUTES,
    },
    Storage::FileSystem::{
        CreateFileW, FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ,
        FILE_WRITE_ATTRIBUTES, FILE_WRITE_DATA, OPEN_EXISTING, PIPE_ACCESS_DUPLEX, ReadFile,
        SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT, WriteFile,
    },
    System::{
        IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED},
        Pipes::{
            ConnectNamedPipe, CreateNamedPipeW, GetNamedPipeClientProcessId,
            GetNamedPipeServerProcessId, NMPWAIT_WAIT_FOREVER, PIPE_READMODE_BYTE,
            PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_UNLIMITED_INSTANCES, PIPE_WAIT,
            PeekNamedPipe, WaitNamedPipeW,
        },
        Threading::CreateEventW,
    },
};

const CLIENT_ACCESS: u32 = FILE_GENERIC_READ | FILE_WRITE_DATA | FILE_WRITE_ATTRIBUTES;

#[cfg(feature = "tokio")]
#[path = "tokio/windows.rs"]
pub(crate) mod asynchronous;

#[derive(Debug)]
struct Security(NonNull<std::ffi::c_void>);

// The descriptor is immutable, owns its allocation, and is independent of the creating thread.
unsafe impl Send for Security {}
unsafe impl Sync for Security {}

impl Security {
    fn new() -> io::Result<Self> {
        let text = format!("D:(A;;GA;;;SY)(A;;GA;;;BA)(A;;GA;;;OW)(A;;{CLIENT_ACCESS:#x};;;AU)");
        let text = wide(&text);
        let mut descriptor = ptr::null_mut();
        let success = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                text.as_ptr(),
                SDDL_REVISION_1,
                &raw mut descriptor,
                ptr::null_mut(),
            )
        };
        if success == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(
            NonNull::new(descriptor).expect("security descriptor is null"),
        ))
    }
}

impl Drop for Security {
    fn drop(&mut self) {
        unsafe { LocalFree(self.0.as_ptr()) };
    }
}

#[derive(Debug)]
pub(crate) struct Listener {
    name: Vec<u16>,
    security: Security,
    state: Mutex<ListenerState>,
    event: Mutex<OwnedHandle>,
}

#[derive(Debug)]
struct ListenerState {
    pending: Option<OwnedHandle>,
    closed: bool,
}

#[derive(Debug)]
pub(crate) struct Stream {
    handle: Mutex<Option<OwnedHandle>>,
    reader: Mutex<OwnedHandle>,
    writer: Mutex<OwnedHandle>,
}

pub(crate) fn listen(name: &str) -> io::Result<Listener> {
    let name = wide(&format!(r"\\.\pipe\{name}"));
    let security = Security::new()?;
    let pending = create_pipe(&name, &security, true)?;
    Ok(Listener {
        name,
        security,
        state: Mutex::new(ListenerState {
            pending: Some(pending),
            closed: false,
        }),
        event: Mutex::new(create_event()?),
    })
}

pub(crate) fn connect(name: &str) -> io::Result<crate::Stream> {
    let name = wide(&format!(r"\\.\pipe\{name}"));
    loop {
        match open(&name) {
            Ok(handle) => return stream(handle, false),
            Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {}
            Err(error) => return Err(error),
        }
        if unsafe { WaitNamedPipeW(name.as_ptr(), NMPWAIT_WAIT_FOREVER) } == 0 {
            return Err(io::Error::last_os_error());
        }
    }
}

fn open(name: &[u16]) -> io::Result<OwnedHandle> {
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            CLIENT_ACCESS,
            0,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
            ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

impl Listener {
    pub(crate) fn accept(&self) -> io::Result<crate::Stream> {
        let event = self.event.lock().expect("listener event mutex poisoned");
        loop {
            let mut overlapped = OVERLAPPED {
                hEvent: event.as_raw_handle(),
                ..Default::default()
            };
            let (handle, result) = {
                let state = self.state.lock().expect("listener state mutex poisoned");
                if state.closed {
                    return Err(io::ErrorKind::NotConnected.into());
                }
                let handle = state.pending.as_ref().unwrap().as_raw_handle();
                let result = if unsafe { ConnectNamedPipe(handle, &raw mut overlapped) } == 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                };
                (handle, result)
            };
            let result = result.or_else(|error| match error.raw_os_error() {
                Some(code) if code == ERROR_IO_PENDING as i32 => {
                    finish(handle, &mut overlapped).map(|_| ())
                }
                _ => Err(error),
            });
            let mut state = self.state.lock().expect("listener state mutex poisoned");
            if state.closed {
                return Err(io::ErrorKind::NotConnected.into());
            }
            let accepted = connected(handle, result)?;
            let next = create_pipe(&self.name, &self.security, false)?;
            let pipe = state.pending.replace(next).unwrap();
            if accepted {
                return stream(pipe, true);
            }
        }
    }

    pub(crate) fn shutdown(&self) -> io::Result<()> {
        {
            let mut state = self.state.lock().expect("listener state mutex poisoned");
            if !state.closed {
                cancel(state.pending.as_ref().unwrap().as_raw_handle())?;
                state.closed = true;
            }
        }
        // The accept guard keeps the handle and OVERLAPPED alive through cancellation.
        let _event = self.event.lock().expect("listener event mutex poisoned");
        self.state
            .lock()
            .expect("listener state mutex poisoned")
            .pending
            .take();
        Ok(())
    }
}

fn stream(handle: OwnedHandle, server: bool) -> io::Result<crate::Stream> {
    let (pid, user) = peer(handle.as_raw_handle(), server);
    Ok(crate::Stream::new(
        Stream {
            handle: Mutex::new(Some(handle)),
            reader: Mutex::new(create_event()?),
            writer: Mutex::new(create_event()?),
        },
        pid,
        user,
    ))
}

fn peer(raw: HANDLE, server: bool) -> (io::Result<u32>, io::Result<crate::User>) {
    let mut pid = 0;
    let success = unsafe {
        if server {
            GetNamedPipeClientProcessId(raw, &raw mut pid)
        } else {
            GetNamedPipeServerProcessId(raw, &raw mut pid)
        }
    };
    let pid = if success == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(pid)
    };
    let user = if server {
        crate::User::pipe_client(raw)
    } else {
        Err(io::ErrorKind::Unsupported.into())
    };
    (pid, user)
}

impl Stream {
    fn transfer(
        &self,
        event: &Mutex<OwnedHandle>,
        start: impl FnOnce(HANDLE, *mut OVERLAPPED) -> i32,
    ) -> io::Result<usize> {
        let event = event.lock().expect("stream event mutex poisoned");
        let mut overlapped = OVERLAPPED {
            hEvent: event.as_raw_handle(),
            ..Default::default()
        };
        let handle = {
            let handle = self.handle.lock().expect("stream handle mutex poisoned");
            let handle = handle.as_ref().ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "connection is shut down")
            })?;
            let handle = handle.as_raw_handle();
            if start(handle, &raw mut overlapped) == 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                    return Err(error);
                }
            }
            handle
        };
        finish(handle, &mut overlapped)
    }

    pub(crate) fn shutdown(&self) -> io::Result<()> {
        let handle = self
            .handle
            .lock()
            .expect("stream handle mutex poisoned")
            .take();
        let Some(handle) = handle else {
            return Ok(());
        };
        let result = cancel(handle.as_raw_handle());
        // Each I/O guard keeps its OVERLAPPED alive until the kernel reports completion.
        let _reader = self.reader.lock().expect("stream event mutex poisoned");
        let _writer = self.writer.lock().expect("stream event mutex poisoned");
        drop(handle);
        result
    }
}

impl Read for &Stream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let length = buffer.len().min(u32::MAX as usize) as u32;
        self.transfer(&self.reader, |handle, overlapped| unsafe {
            ReadFile(
                handle,
                buffer.as_mut_ptr(),
                length,
                ptr::null_mut(),
                overlapped,
            )
        })
        .or_else(|error| match error.raw_os_error() {
            Some(code)
                if code == ERROR_BROKEN_PIPE as i32 || code == ERROR_PIPE_NOT_CONNECTED as i32 =>
            {
                Ok(0)
            }
            Some(code)
                if code == ERROR_OPERATION_ABORTED as i32
                    && self
                        .handle
                        .lock()
                        .expect("stream handle mutex poisoned")
                        .is_none() =>
            {
                Ok(0)
            }
            _ if error.kind() == io::ErrorKind::NotConnected => Ok(0),
            _ => Err(error),
        })
    }
}

impl Write for &Stream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let length = buffer.len().min(u32::MAX as usize) as u32;
        self.transfer(&self.writer, |handle, overlapped| unsafe {
            WriteFile(handle, buffer.as_ptr(), length, ptr::null_mut(), overlapped)
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn connected(handle: HANDLE, result: io::Result<()>) -> io::Result<bool> {
    match result {
        Ok(()) => return Ok(true),
        Err(error) if error.raw_os_error() == Some(ERROR_PIPE_CONNECTED as i32) => return Ok(true),
        Err(error) if error.raw_os_error() == Some(ERROR_NO_DATA as i32) => {}
        Err(error) => return Err(error),
    }
    // A client can write and close before the server calls ConnectNamedPipe.
    let mut available = 0;
    if unsafe {
        PeekNamedPipe(
            handle,
            ptr::null_mut(),
            0,
            ptr::null_mut(),
            &raw mut available,
            ptr::null_mut(),
        )
    } == 0
    {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) {
            return Ok(false);
        }
        return Err(error);
    }
    Ok(available != 0)
}

fn cancel(handle: HANDLE) -> io::Result<()> {
    if unsafe { CancelIoEx(handle, ptr::null()) } == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_NOT_FOUND as i32) {
            return Err(error);
        }
    }
    Ok(())
}

fn finish(handle: HANDLE, overlapped: &mut OVERLAPPED) -> io::Result<usize> {
    let mut transferred = 0;
    if unsafe { GetOverlappedResult(handle, overlapped, &raw mut transferred, 1) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(transferred as usize)
}

fn create_pipe(name: &[u16], security: &Security, first: bool) -> io::Result<OwnedHandle> {
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: security.0.as_ptr(),
        bInheritHandle: 0,
    };
    let flags = if first {
        FILE_FLAG_FIRST_PIPE_INSTANCE
    } else {
        0
    };
    let handle = unsafe {
        CreateNamedPipeW(
            name.as_ptr(),
            PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED | flags,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
            PIPE_UNLIMITED_INSTANCES,
            65_536,
            65_536,
            0,
            &attributes,
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

fn create_event() -> io::Result<OwnedHandle> {
    let handle = unsafe { CreateEventW(ptr::null(), 1, 0, ptr::null()) };
    if handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

fn wide(value: &str) -> Vec<u16> {
    value.encode_utf16().chain([0]).collect()
}
