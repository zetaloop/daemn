use std::{
    ffi::OsStr,
    fs::File,
    io::{self, PipeReader, PipeWriter},
    path::Path,
    process::{Command, ExitStatus},
};

#[cfg(windows)]
use std::os::windows::io::OwnedHandle as OwnedResource;
#[cfg(unix)]
use std::os::{fd::OwnedFd as OwnedResource, unix::process::CommandExt};

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[derive(Debug)]
pub struct Stdio(Input);

#[derive(Debug)]
enum Input {
    Null,
    Inherit,
    Handle(OwnedResource),
}

impl Stdio {
    pub fn null() -> Self {
        Self(Input::Null)
    }

    /// Inherits the corresponding standard stream from the caller.
    ///
    /// On Windows, only redirectable handles such as files and pipes can be
    /// inherited across detached creation; raw console handles return an error.
    pub fn inherit() -> Self {
        Self(Input::Inherit)
    }
}

impl From<File> for Stdio {
    fn from(file: File) -> Self {
        Self(Input::Handle(file.into()))
    }
}
impl From<PipeReader> for Stdio {
    fn from(pipe: PipeReader) -> Self {
        Self(Input::Handle(pipe.into()))
    }
}
impl From<PipeWriter> for Stdio {
    fn from(pipe: PipeWriter) -> Self {
        Self(Input::Handle(pipe.into()))
    }
}
impl From<OwnedResource> for Stdio {
    fn from(handle: OwnedResource) -> Self {
        Self(Input::Handle(handle))
    }
}

/// Builder for a detached background process.
///
/// Inherits the caller's environment and working directory by default, while
/// connecting standard input, output, and error to the null device. The spawned
/// process is detached from the caller's terminal session and any inherited
/// Windows Jobs; [`Daemon::spawn`] returns an error if detachment is blocked.
#[derive(Debug)]
pub struct Daemon {
    command: Command,
    stdio: [Stdio; 3],
    #[cfg(windows)]
    clear_env: bool,
}

impl Daemon {
    pub fn new(program: impl AsRef<OsStr>) -> Self {
        Self {
            command: Command::new(program),
            stdio: std::array::from_fn(|_| Stdio::null()),
            #[cfg(windows)]
            clear_env: false,
        }
    }
    pub fn arg(mut self, arg: impl AsRef<OsStr>) -> Self {
        self.command.arg(arg);
        self
    }
    pub fn args(mut self, args: impl IntoIterator<Item = impl AsRef<OsStr>>) -> Self {
        self.command.args(args);
        self
    }
    pub fn current_dir(mut self, dir: impl AsRef<Path>) -> Self {
        self.command.current_dir(dir);
        self
    }
    pub fn env(mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> Self {
        self.command.env(key, value);
        self
    }
    pub fn envs(
        mut self,
        vars: impl IntoIterator<Item = (impl AsRef<OsStr>, impl AsRef<OsStr>)>,
    ) -> Self {
        self.command.envs(vars);
        self
    }
    pub fn env_remove(mut self, key: impl AsRef<OsStr>) -> Self {
        self.command.env_remove(key);
        self
    }
    pub fn env_clear(mut self) -> Self {
        self.command.env_clear();
        #[cfg(windows)]
        {
            self.clear_env = true;
        }
        self
    }
    pub fn stdin(mut self, input: impl Into<Stdio>) -> Self {
        self.stdio[0] = input.into();
        self
    }
    pub fn stdout(mut self, output: impl Into<Stdio>) -> Self {
        self.stdio[1] = output.into();
        self
    }
    pub fn stderr(mut self, output: impl Into<Stdio>) -> Self {
        self.stdio[2] = output.into();
        self
    }
    pub fn spawn(self) -> io::Result<Process> {
        #[cfg(unix)]
        {
            let mut command = self.command;
            let [stdin, stdout, stderr] = self.stdio.map(|stdio| match stdio.0 {
                Input::Null => std::process::Stdio::null(),
                Input::Inherit => std::process::Stdio::inherit(),
                Input::Handle(handle) => handle.into(),
            });
            command.stdin(stdin).stdout(stdout).stderr(stderr);
            unsafe {
                command.pre_exec(|| {
                    if libc::setsid() < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            Ok(Process {
                inner: unix::Process::new(command.spawn()?)?,
            })
        }
        #[cfg(windows)]
        {
            windows::spawn(self).map(|inner| Process { inner })
        }
    }
}

/// Dropping the handle leaves the process running. On Unix, daemn reaps it automatically.
///
/// Multiple callers can wait for the same exit status. Another thread can call [`Self::kill`] while they wait.
#[derive(Debug)]
pub struct Process {
    #[cfg(unix)]
    inner: unix::Process,
    #[cfg(windows)]
    inner: windows::Process,
}

impl Process {
    pub fn id(&self) -> u32 {
        self.inner.id()
    }
    pub fn try_wait(&self) -> io::Result<Option<ExitStatus>> {
        self.inner.try_wait()
    }
    pub(crate) fn wait_for_exit(&self, timeout_ms: u16) -> io::Result<Option<ExitStatus>> {
        self.inner.poll(timeout_ms.into())
    }
    pub fn wait(&self) -> io::Result<ExitStatus> {
        self.inner.wait()
    }

    /// Cancelling this wait leaves the process running and its exit status available.
    #[cfg(feature = "tokio")]
    pub async fn wait_async(&self) -> io::Result<ExitStatus> {
        if let Some(status) = self.try_wait()? {
            return Ok(status);
        }
        self.inner.wait_async().await
    }

    pub fn kill(&self) -> io::Result<()> {
        self.inner.kill()
    }
}
