use std::{
    io,
    os::{
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixListener, UnixStream},
    },
};

pub(crate) type Stream = UnixStream;

#[derive(Debug)]
pub(crate) struct Listener(UnixListener);

pub(crate) fn listen(name: &str) -> io::Result<Listener> {
    let address = SocketAddr::from_abstract_name(name)?;
    UnixListener::bind_addr(&address).map(Listener)
}

pub(crate) fn connect(name: &str) -> io::Result<Stream> {
    let address = SocketAddr::from_abstract_name(name)?;
    UnixStream::connect_addr(&address)
}

impl Listener {
    pub(crate) fn accept(&mut self) -> io::Result<Stream> {
        self.0.accept().map(|(stream, _)| stream)
    }
}
