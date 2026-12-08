use std::{
    ffi::OsStr,
    io,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    ptr, slice,
    str::FromStr,
};

use windows_sys::Win32::{
    Foundation::{ERROR_INSUFFICIENT_BUFFER, ERROR_NO_TOKEN, HANDLE, LocalFree},
    Security::{
        Authorization::{ConvertSidToStringSidW, ConvertStringSidToSidW},
        GetTokenInformation, LookupAccountNameW, PSID, TOKEN_IMPERSONATE, TOKEN_QUERY, TOKEN_USER,
        TokenUser,
    },
    System::Pipes::ImpersonateNamedPipeClient,
    System::Threading::{
        GetCurrentProcess, GetCurrentThread, OpenProcessToken, OpenThreadToken, SetThreadToken,
    },
};

use super::User;

fn wide(value: &OsStr) -> io::Result<Vec<u16>> {
    let mut value: Vec<_> = value.encode_wide().collect();
    if value.contains(&0) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    value.push(0);
    Ok(value)
}

fn thread_token(access: u32) -> io::Result<OwnedHandle> {
    let mut handle = ptr::null_mut();
    if unsafe { OpenThreadToken(GetCurrentThread(), access, 1, &raw mut handle) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

impl User {
    fn from_sid(sid: PSID) -> io::Result<Self> {
        let mut string = ptr::null_mut();
        if unsafe { ConvertSidToStringSidW(sid, &raw mut string) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut len = 0;
        unsafe {
            while *string.add(len) != 0 {
                len += 1;
            }
            let user = Self(String::from_utf16_lossy(slice::from_raw_parts(string, len)));
            LocalFree(string.cast());
            Ok(user)
        }
    }

    fn from_token(token: OwnedHandle) -> io::Result<Self> {
        let mut size = 0;
        unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                ptr::null_mut(),
                0,
                &raw mut size,
            )
        };
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(error);
        }
        let mut info = vec![0usize; (size as usize).div_ceil(size_of::<usize>())];
        if unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                info.as_mut_ptr().cast(),
                size,
                &raw mut size,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Self::from_sid(unsafe { (*info.as_ptr().cast::<TOKEN_USER>()).User.Sid })
    }

    pub fn current() -> io::Result<Self> {
        match thread_token(TOKEN_QUERY) {
            Ok(token) => return Self::from_token(token),
            Err(error) if error.raw_os_error() == Some(ERROR_NO_TOKEN as i32) => {}
            Err(error) => return Err(error),
        }
        let mut handle = ptr::null_mut();
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &raw mut handle) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Self::from_token(unsafe { OwnedHandle::from_raw_handle(handle) })
    }

    pub fn from_name(name: impl AsRef<OsStr>) -> io::Result<Self> {
        let name = wide(name.as_ref())?;
        let (mut bytes, mut chars, mut kind) = (0, 0, 0);
        unsafe {
            LookupAccountNameW(
                ptr::null(),
                name.as_ptr(),
                ptr::null_mut(),
                &raw mut bytes,
                ptr::null_mut(),
                &raw mut chars,
                &raw mut kind,
            )
        };
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(error);
        }
        let mut sid = vec![0u32; (bytes as usize).div_ceil(size_of::<u32>())];
        let mut domain = vec![0u16; chars as usize];
        if unsafe {
            LookupAccountNameW(
                ptr::null(),
                name.as_ptr(),
                sid.as_mut_ptr().cast(),
                &raw mut bytes,
                domain.as_mut_ptr(),
                &raw mut chars,
                &raw mut kind,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Self::from_sid(sid.as_mut_ptr().cast())
    }

    pub(crate) fn pipe_client(pipe: HANDLE) -> io::Result<Self> {
        let previous = match thread_token(TOKEN_IMPERSONATE) {
            Ok(token) => Some(token),
            Err(error) if error.raw_os_error() == Some(ERROR_NO_TOKEN as i32) => None,
            Err(error) => return Err(error),
        };
        if unsafe { ImpersonateNamedPipeClient(pipe) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = thread_token(TOKEN_QUERY);
        // Restore the caller's effective identity before inspecting the captured token.
        let previous = previous
            .as_ref()
            .map_or(ptr::null_mut(), AsRawHandle::as_raw_handle);
        if unsafe { SetThreadToken(ptr::null(), previous) } == 0 {
            std::process::abort();
        }
        Self::from_token(token?)
    }
}

impl FromStr for User {
    type Err = io::Error;

    fn from_str(id: &str) -> io::Result<Self> {
        let id = wide(id.as_ref())?;
        let mut sid = ptr::null_mut();
        if unsafe { ConvertStringSidToSidW(id.as_ptr(), &raw mut sid) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let user = Self::from_sid(sid);
        unsafe { LocalFree(sid) };
        user
    }
}
