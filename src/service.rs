use std::{io, process::ExitStatus, thread};

use crate::{Daemon, Process, Stream, connect, listen};

pub(crate) const RETRY_MS: u16 = 10;

#[cfg(feature = "tokio")]
#[path = "tokio/service.rs"]
pub(crate) mod asynchronous;

/// Connects to `name`, coordinating a single cold start with `daemon` if unavailable.
///
/// Cold starts use `daemn.<name>` in the same namespace to coordinate callers.
/// Startup completes as soon as [`connect`] succeeds, so a service should finish
/// initializing before calling [`listen`].
pub fn activate(name: &str, daemon: Daemon) -> io::Result<Stream> {
    activate_with(name, || wait_for_service(name, &mut daemon.spawn()?))
}

/// Connects to `name`, or runs `on_missing` while holding the `daemn.<name>` startup reservation.
///
/// Concurrent callers wait for the reservation to release and then attempt one
/// connection to `name`. If the initiating caller exits early, the reservation
/// is released.
pub fn activate_with(
    name: &str,
    on_missing: impl FnOnce() -> io::Result<Stream>,
) -> io::Result<Stream> {
    if let Some(stream) = available(connect(name))? {
        return Ok(stream);
    }

    let coordination = coordination_name(name);
    let _listener = loop {
        match listen(&coordination) {
            Ok(listener) => break listener,
            Err(error) if occupied(&error) => match join(error, connect(&coordination))? {
                Join::Binding => thread::yield_now(),
                Join::Connected(mut stream) => {
                    drained(io::copy(&mut stream, &mut io::sink()))?;
                    return connect(name);
                }
                Join::Finished => return connect(name),
            },
            Err(error) => return Err(error),
        }
    };

    // A previous owner may have completed startup before this caller acquired the name.
    available(connect(name))?.map_or_else(on_missing, Ok)
}

/// Waits for a service connection without acquiring the startup reservation. Checks `process` for early exit between connection attempts.
pub fn wait_for_service(name: &str, process: &mut Process) -> io::Result<Stream> {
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

fn occupied(error: &io::Error) -> bool {
    // Windows reports an existing first pipe instance as AccessDenied.
    error.kind() == io::ErrorKind::AddrInUse
        || cfg!(windows) && error.kind() == io::ErrorKind::PermissionDenied
}

enum Join<T> {
    Binding,
    Connected(T),
    Finished,
}

fn join<T>(occupied: io::Error, result: io::Result<T>) -> io::Result<Join<T>> {
    match result {
        Ok(stream) => Ok(Join::Connected(stream)),
        // A name can be bound before its owner has started listening.
        Err(error)
            if occupied.kind() == io::ErrorKind::AddrInUse
                && matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                ) =>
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
