use std::{
    future::poll_fn,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    task::{Context, Poll, ready},
};

use ::tokio::io::{Interest, unix::AsyncFd};
use mach2::message::{MACH_RCV_TIMEOUT, MACH_SEND_TIMEOUT};

use super::{Message, ReceiveRight, answer, look_up, name_c_string, request, response};
use crate::tokio::{RETRY, Stream};

// Mach receive rights are kqueue sources, but only the queue itself is a file descriptor.
#[derive(Debug)]
struct Inbox {
    events: AsyncFd<OwnedFd>,
    port: ReceiveRight,
}

impl Inbox {
    fn new(port: ReceiveRight) -> io::Result<Self> {
        let fd = unsafe { libc::kqueue() };
        if fd == -1 {
            return Err(io::Error::last_os_error());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let event = libc::kevent {
            ident: port.0 as _,
            filter: libc::EVFILT_MACHPORT,
            flags: libc::EV_ADD,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        if unsafe {
            libc::kevent(
                fd.as_raw_fd(),
                &event,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        } == -1
        {
            return Err(io::Error::last_os_error());
        }
        // AsyncFd owns this kqueue for its entire registration.
        let events = unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) }?;
        Ok(Self { events, port })
    }

    fn poll_receive(&self, cx: &mut Context<'_>) -> Poll<io::Result<Message>> {
        loop {
            let mut ready = ready!(self.events.poll_read_ready(cx))?;
            let mut event = std::mem::MaybeUninit::uninit();
            let timeout = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            let n = unsafe {
                libc::kevent(
                    self.events.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    event.as_mut_ptr(),
                    1,
                    &timeout,
                )
            };
            if n < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Poll::Ready(Err(error));
            }
            if n == 0 {
                ready.clear_ready();
                continue;
            }
            match Message::receive(self.port.0, MACH_RCV_TIMEOUT) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                result => return Poll::Ready(result),
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct Listener(Inbox);

impl Listener {
    pub(crate) fn new(listener: super::Listener) -> io::Result<Self> {
        let port = listener
            .receive
            .into_inner()
            .unwrap()
            .ok_or(io::ErrorKind::NotConnected)?;
        Inbox::new(port).map(Self)
    }

    pub(crate) fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Stream>> {
        loop {
            let request = ready!(self.0.poll_receive(cx))?;
            match answer(request) {
                Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => continue,
                result => return Poll::Ready(result?.into_async()),
            }
        }
    }
}

pub(crate) async fn connect(name: &str) -> io::Result<Stream> {
    let service = look_up(&name_c_string(name)?)?;
    let reply = Inbox::new(ReceiveRight::new()?)?;
    let mut request = request(&service, &reply.port);
    loop {
        match request.0.send(MACH_SEND_TIMEOUT) {
            Ok(()) => break,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                ::tokio::time::sleep(RETRY).await
            }
            Err(error) => return Err(error),
        }
    }
    response(poll_fn(|cx| reply.poll_receive(cx)).await?)?.into_async()
}
