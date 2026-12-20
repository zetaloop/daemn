use std::{
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::net::UnixStream,
    },
    process::{Child, ExitStatus},
    sync::Mutex,
    thread,
};

#[derive(Debug)]
pub(super) struct Process {
    child: Option<Mutex<Child>>,
    event: Option<OwnedFd>,
}

impl Process {
    pub(super) fn new(mut child: Child) -> io::Result<Self> {
        let event = match watch(child.id()) {
            Ok(event) => Some(event),
            Err(error) => {
                // A process that has already exited needs reaping, not an event registration.
                if child.try_wait()?.is_none() {
                    child.kill()?;
                    child.wait()?;
                    return Err(error);
                }
                None
            }
        };
        Ok(Self {
            child: Some(Mutex::new(child)),
            event,
        })
    }

    fn child(&self) -> std::sync::MutexGuard<'_, Child> {
        self.child.as_ref().unwrap().lock().unwrap()
    }
    pub(super) fn id(&self) -> u32 {
        self.child().id()
    }
    pub(super) fn try_wait(&self) -> io::Result<Option<ExitStatus>> {
        self.child().try_wait()
    }
    pub(super) fn poll(&self, timeout_ms: i32) -> io::Result<Option<ExitStatus>> {
        if let Some(event) = &self.event {
            let mut fd = libc::pollfd {
                fd: event.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            if unsafe { libc::poll(&raw mut fd, 1, timeout_ms) } < 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
        self.try_wait()
    }
    pub(super) fn wait(&self) -> io::Result<ExitStatus> {
        // Only lock the child to collect its status, so kill can run during the wait.
        loop {
            if let Some(status) = self.poll(-1)? {
                return Ok(status);
            }
        }
    }

    #[cfg(feature = "tokio")]
    pub(super) async fn wait_async(&self) -> io::Result<ExitStatus> {
        let event = self
            .event
            .as_ref()
            .expect("running process has no exit event");
        let fd = crate::tokio::unix::readable(event.try_clone()?)?;
        loop {
            let mut ready = fd.readable().await?;
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            ready.clear_ready();
        }
    }

    pub(super) fn kill(&self) -> io::Result<()> {
        self.child().kill()
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let mut child = self.child.take().unwrap().into_inner().unwrap();
        match child.try_wait() {
            Ok(Some(_)) => return,
            Err(error) if error.raw_os_error() == Some(libc::ECHILD) => return,
            _ => {}
        }
        let event = self
            .event
            .take()
            .expect("running process has no exit event");
        let mut worker = WORKER.lock().expect("reaper mutex poisoned");
        if let Some(worker) = worker.as_mut() {
            worker.children.push((child, event));
            match worker.wake.write(&[1]) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("cannot wake process reaper: {error}"),
            }
        } else {
            let (reader, writer) = UnixStream::pair().expect("cannot create reaper wakeup");
            writer
                .set_nonblocking(true)
                .expect("cannot configure reaper wakeup");
            reader
                .set_nonblocking(true)
                .expect("cannot configure reaper wakeup");
            *worker = Some(Worker {
                wake: writer,
                children: vec![(child, event)],
            });
            thread::Builder::new()
                .name("daemn-reaper".into())
                .spawn(move || reap(reader))
                .expect("cannot start process reaper");
        }
    }
}

struct Worker {
    wake: UnixStream,
    children: Vec<(Child, OwnedFd)>,
}

static WORKER: Mutex<Option<Worker>> = Mutex::new(None);

fn reap(mut wake: UnixStream) {
    let mut children: Vec<(Child, OwnedFd)> = Vec::new();
    loop {
        {
            let mut state = WORKER.lock().expect("reaper mutex poisoned");
            children.append(&mut state.as_mut().unwrap().children);
            if children.is_empty() {
                *state = None;
                return;
            }
        }
        let mut descriptors: Vec<_> = std::iter::once(wake.as_raw_fd())
            .chain(children.iter().map(|(_, event)| event.as_raw_fd()))
            .map(|fd| libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            })
            .collect();
        if unsafe { libc::poll(descriptors.as_mut_ptr(), descriptors.len() as _, -1) } < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            panic!("cannot observe process exits: {error}");
        }
        if descriptors[0].revents != 0 {
            let mut buffer = [0; 256];
            while matches!(wake.read(&mut buffer), Ok(1..)) {}
        }
        for index in (0..children.len()).rev() {
            if descriptors[index + 1].revents != 0 {
                let (mut child, _) = children.swap_remove(index);
                match child.wait() {
                    Ok(_) => {}
                    Err(error) if error.raw_os_error() == Some(libc::ECHILD) => {}
                    Err(error) => panic!("cannot reap process: {error}"),
                }
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn watch(pid: u32) -> io::Result<OwnedFd> {
    use std::os::fd::FromRawFd;

    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as i32;
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "macos")]
fn watch(pid: u32) -> io::Result<OwnedFd> {
    crate::sys::kqueue(libc::kevent {
        ident: pid as _,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_EXIT,
        data: 0,
        udata: std::ptr::null_mut(),
    })
}
