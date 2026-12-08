use std::fmt;

/// An operating system account, formatted as a decimal UID on Unix or a string SID on Windows.
///
/// Parsing via [`FromStr`](std::str::FromStr) does not query account directories or require the
/// account to be logged in; use [`User::from_name`] to resolve an account name.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct User(#[cfg(unix)] pub(crate) libc::uid_t, #[cfg(windows)] String);

impl fmt::Display for User {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

#[cfg(windows)]
mod windows;

#[cfg(unix)]
mod unix {
    use std::{
        ffi::{CString, OsStr},
        io,
        mem::MaybeUninit,
        os::unix::ffi::OsStrExt,
        ptr,
        str::FromStr,
    };

    use super::User;

    impl User {
        pub fn current() -> io::Result<Self> {
            Ok(Self(unsafe { libc::geteuid() }))
        }

        pub fn from_name(name: impl AsRef<OsStr>) -> io::Result<Self> {
            let name = CString::new(name.as_ref().as_bytes())?;
            let mut entry = MaybeUninit::<libc::passwd>::uninit();
            let initial = unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) };
            let mut buffer = vec![0; usize::try_from(initial).unwrap_or(1024).max(1)];
            loop {
                let mut result = ptr::null_mut();
                let code = unsafe {
                    libc::getpwnam_r(
                        name.as_ptr(),
                        entry.as_mut_ptr(),
                        buffer.as_mut_ptr(),
                        buffer.len(),
                        &raw mut result,
                    )
                };
                match code {
                    0 if result.is_null() => return Err(io::ErrorKind::NotFound.into()),
                    0 => return Ok(Self(unsafe { (*result).pw_uid })),
                    libc::ERANGE => buffer.resize(buffer.len() * 2, 0),
                    _ => return Err(io::Error::from_raw_os_error(code)),
                }
            }
        }
    }

    impl FromStr for User {
        type Err = io::Error;

        fn from_str(id: &str) -> io::Result<Self> {
            id.parse()
                .map(User)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
        }
    }
}
