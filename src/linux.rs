use std::{
    io,
    os::{
        fd::AsRawFd,
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixListener, UnixStream},
    },
    sync::{Mutex, RwLock},
};

use crate::User;

pub(crate) type Stream = UnixStream;

#[derive(Debug)]
pub(crate) struct Listener {
    socket: RwLock<Option<UnixListener>>,
    lifecycle: Mutex<()>,
}

pub(crate) fn listen(name: &str) -> io::Result<Listener> {
    let address = SocketAddr::from_abstract_name(name)?;
    Ok(Listener {
        socket: RwLock::new(Some(UnixListener::bind_addr(&address)?)),
        lifecycle: Mutex::new(()),
    })
}

pub(crate) fn connect(name: &str) -> io::Result<crate::Stream> {
    let address = SocketAddr::from_abstract_name(name)?;
    UnixStream::connect_addr(&address).map(stream)
}

impl Listener {
    pub(crate) fn accept(&self) -> io::Result<crate::Stream> {
        let result = {
            let lifecycle = self.lifecycle.lock().expect("listener mutex poisoned");
            let socket = self.socket.read().expect("listener socket lock poisoned");
            drop(lifecycle);
            socket.as_ref().ok_or(io::ErrorKind::NotConnected)?.accept()
        };
        let _lifecycle = self.lifecycle.lock().expect("listener mutex poisoned");
        if self
            .socket
            .read()
            .expect("listener socket lock poisoned")
            .is_none()
        {
            return Err(io::ErrorKind::NotConnected.into());
        }
        result.map(|(socket, _)| stream(socket))
    }

    pub(crate) fn shutdown(&self) -> io::Result<()> {
        // Existing accepts release their read guards before checking for closure.
        let _lifecycle = self.lifecycle.lock().expect("listener mutex poisoned");
        if let Some(socket) = self
            .socket
            .read()
            .expect("listener socket lock poisoned")
            .as_ref()
            && unsafe { libc::shutdown(socket.as_raw_fd(), libc::SHUT_RDWR) } == -1
        {
            return Err(io::Error::last_os_error());
        }
        self.socket
            .write()
            .expect("listener socket lock poisoned")
            .take();
        Ok(())
    }
}

fn stream(socket: UnixStream) -> crate::Stream {
    let (pid, user) = peer(&socket);
    crate::Stream::new(socket, pid, user)
}

fn peer(socket: &impl AsRawFd) -> (io::Result<u32>, io::Result<User>) {
    let mut peer = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut size = size_of_val(&peer) as libc::socklen_t;
    if unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut peer).cast(),
            &raw mut size,
        )
    } < 0
    {
        let error = io::Error::last_os_error();
        return (Err(crate::copy_error(&error)), Err(error));
    }
    let pid = if peer.pid > 0 {
        Ok(peer.pid as u32)
    } else {
        Err(io::ErrorKind::Unsupported.into())
    };
    (pid, Ok(User(peer.uid)))
}

#[cfg(feature = "tokio")]
pub(crate) mod asynchronous {
    use std::task::{Context, Poll, ready};

    use super::{SocketAddr, SocketAddrExt, io, peer};
    use crate::tokio::{RETRY, Stream, unix::Socket};

    #[derive(Debug)]
    pub(crate) struct Listener(::tokio::net::UnixListener);

    impl Listener {
        pub(crate) fn new(listener: super::Listener) -> io::Result<Self> {
            let socket = listener
                .socket
                .into_inner()
                .unwrap()
                .ok_or(io::ErrorKind::NotConnected)?;
            socket.set_nonblocking(true)?;
            ::tokio::net::UnixListener::from_std(socket).map(Self)
        }

        pub(crate) fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Stream>> {
            let (socket, _) = ready!(self.0.poll_accept(cx))?;
            Poll::Ready(Ok(stream(socket)))
        }
    }

    fn stream(socket: ::tokio::net::UnixStream) -> Stream {
        let (pid, user) = peer(&socket);
        Stream::new(Socket(socket), pid, user)
    }

    pub(crate) async fn connect(name: &str) -> io::Result<Stream> {
        let address = SocketAddr::from_abstract_name(name)?.into();
        loop {
            match ::tokio::net::UnixStream::connect_addr(&address).await {
                Err(error) if error.raw_os_error() == Some(libc::EAGAIN) => {
                    ::tokio::time::sleep(RETRY).await;
                }
                result => return result.map(stream),
            }
        }
    }
}
