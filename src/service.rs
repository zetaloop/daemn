use std::{io, process::ExitStatus, thread};

use crate::{Daemon, Listener, Process, Stream, connect, listen};

pub(crate) const RETRY_MS: u16 = 10;

#[cfg(feature = "tokio")]
#[path = "tokio/service.rs"]
pub(crate) mod asynchronous;

/// Either a connection to the service or the right to start it.
#[derive(Debug)]
pub enum Activation<S = Stream> {
    Connected(S),
    /// Dropping this listener releases `daemn.<name>`. Waiting clients then try to connect to the service.
    Start(Listener),
}

/// Connects to `name`, starting `daemon` if needed.
///
/// Concurrent callers coordinate through `daemn.<name>` in the same namespace. Only the caller that reserves this name uses its `daemon` configuration.
///
/// `activate` returns as soon as [`connect`] succeeds. If the service calls [`listen`] early, it may still be initializing.
pub fn activate(name: &str, daemon: Daemon) -> io::Result<Stream> {
    activate_with(name, || wait_for_service(name, &daemon.spawn()?))
}

/// Connects to `name` or runs `on_missing` to start the service and obtain a connection.
///
/// Only the initiating caller receives the callback's result. When the callback returns, even on error, clients waiting on `daemn.<name>` each make one connection attempt.
pub fn activate_with(
    name: &str,
    on_missing: impl FnOnce() -> io::Result<Stream>,
) -> io::Result<Stream> {
    match coordinate(name)? {
        Activation::Connected(stream) => Ok(stream),
        Activation::Start(_listener) => on_missing(),
    }
}

/// Returns a connection or reserves `daemn.<name>` until the caller drops the listener.
///
/// [`activate_with`] releases the name when the callback returns.
pub fn coordinate(name: &str) -> io::Result<Activation> {
    if let Some(stream) = available(connect(name))? {
        return Ok(Activation::Connected(stream));
    }

    let coordination = coordination_name(name);
    let Some(listener) = reserve(&coordination)? else {
        loop {
            match join(&coordination, connect(&coordination))? {
                Join::Binding => thread::yield_now(),
                Join::Connected(mut stream) => {
                    drained(io::copy(&mut stream, &mut io::sink()))?;
                    break;
                }
                Join::Finished => break,
            }
        }
        return connect(name).map(Activation::Connected);
    };

    // A previous owner may have completed startup before this caller acquired the name.
    Ok(match available(connect(name))? {
        Some(stream) => Activation::Connected(stream),
        None => Activation::Start(listener),
    })
}

/// Waits for a connection after a custom launch without reserving `daemn.<name>`.
///
/// Checks `process` between connection attempts and tries once more after it exits.
pub fn wait_for_service(name: &str, process: &Process) -> io::Result<Stream> {
    loop {
        if let Some(stream) = available(connect(name))? {
            return Ok(stream);
        }
        if let Some(status) = process.wait_for_exit(RETRY_MS)? {
            return available(connect(name))?.ok_or_else(|| exited(status));
        }
    }
}

fn coordination_name(name: &str) -> String {
    format!("daemn.{name}")
}

fn available<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(stream) => Ok(Some(stream)),
        Err(error) if unavailable(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

fn reserve(name: &str) -> io::Result<Option<Listener>> {
    match listen(name) {
        Ok(listener) => Ok(Some(listener)),
        Err(error) if error.kind() == io::ErrorKind::AddrInUse => Ok(None),
        // Windows reports an existing first pipe instance as AccessDenied.
        #[cfg(windows)]
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => Ok(None),
        Err(error) => Err(error),
    }
}

enum Join<T> {
    Binding,
    Connected(T),
    Finished,
}

fn join<T>(name: &str, result: io::Result<T>) -> io::Result<Join<T>> {
    match result {
        Ok(stream) => Ok(Join::Connected(stream)),
        // Linux refuses connections both between bind and listen and after the owner exits.
        Err(error)
            if cfg!(target_os = "linux")
                && error.kind() == io::ErrorKind::ConnectionRefused
                && reserve(name)?.is_none() =>
        {
            Ok(Join::Binding)
        }
        Err(error) if unavailable(&error) || disconnected(&error) => Ok(Join::Finished),
        Err(error) => Err(error),
    }
}

fn drained(result: io::Result<u64>) -> io::Result<()> {
    match result {
        Ok(_) => Ok(()),
        Err(error) if disconnected(&error) => Ok(()),
        Err(error) => Err(error),
    }
}

fn exited(status: ExitStatus) -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        format!("service process exited before connecting: {status}"),
    )
}

fn unavailable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
    )
}

fn disconnected(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
    )
}
