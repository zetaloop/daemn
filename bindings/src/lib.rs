use std::{io, process::ExitStatus};

use daemn::Stdio;

mod connection;
pub use connection::Connection;

// Both runtimes use file descriptors, including CRT descriptors on Windows.
#[cfg(unix)]
pub fn duplicate(fd: i32) -> io::Result<Stdio> {
    use std::os::fd::{FromRawFd, OwnedFd};

    let copy = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
    if copy == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(copy) }.into())
}

#[cfg(windows)]
pub fn duplicate(fd: i32) -> io::Result<Stdio> {
    use std::os::windows::io::{FromRawHandle, OwnedHandle};
    use windows_sys::Win32::{
        Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle},
        System::Threading::GetCurrentProcess,
    };

    let source = unsafe { libc::get_osfhandle(fd) };
    if source == -1 || source == -2 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let process = unsafe { GetCurrentProcess() };
    let mut copy = std::ptr::null_mut();
    if unsafe {
        DuplicateHandle(
            process,
            source as _,
            process,
            &mut copy,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(copy) }.into())
}

pub fn exit_code(status: ExitStatus) -> i64 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status
            .code()
            .unwrap_or_else(|| -status.signal().unwrap())
            .into()
    }
    #[cfg(windows)]
    {
        i64::from(status.code().unwrap() as u32)
    }
}
