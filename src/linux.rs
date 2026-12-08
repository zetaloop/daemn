use std::{
    io,
    os::{
        fd::AsRawFd,
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixListener, UnixStream},
    },
};

use crate::User;

pub(crate) type Stream = UnixStream;

#[derive(Debug)]
pub(crate) struct Listener(UnixListener);

pub(crate) fn listen(name: &str) -> io::Result<Listener> {
    let address = SocketAddr::from_abstract_name(name)?;
    UnixListener::bind_addr(&address).map(Listener)
}

pub(crate) fn connect(name: &str) -> io::Result<crate::Stream> {
    let address = SocketAddr::from_abstract_name(name)?;
    UnixStream::connect_addr(&address).map(stream)
}

impl Listener {
    pub(crate) fn accept(&mut self) -> io::Result<crate::Stream> {
        self.0.accept().map(|(socket, _)| stream(socket))
    }
}

fn stream(socket: UnixStream) -> crate::Stream {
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
        return crate::Stream::new(socket, Err(crate::copy_error(&error)), Err(error));
    }
    let pid = if peer.pid > 0 {
        Ok(peer.pid as u32)
    } else {
        Err(io::ErrorKind::Unsupported.into())
    };
    crate::Stream::new(socket, pid, Ok(User(peer.uid)))
}
