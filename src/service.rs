use std::{io, thread, time::Duration};

use crate::{Daemon, Process, Stream, connect, listen};

pub fn activate(name: &str, daemon: Daemon) -> io::Result<Stream> {
    activate_with(name, || wait_for_service(name, &mut daemon.spawn()?))
}

/// Connects to the service or obtains the connection from `on_missing` while holding the startup reservation.
pub fn activate_with(
    name: &str,
    on_missing: impl FnOnce() -> io::Result<Stream>,
) -> io::Result<Stream> {
    match connect(name) {
        Ok(stream) => return Ok(stream),
        Err(error) if unavailable(&error) => {}
        Err(error) => return Err(error),
    }

    let coordination = format!("daemn.{name}");
    let _listener = loop {
        match listen(&coordination) {
            Ok(listener) => break listener,
            // Windows reports an existing first pipe instance as AccessDenied.
            Err(error)
                if error.kind() == io::ErrorKind::AddrInUse
                    || cfg!(windows) && error.kind() == io::ErrorKind::PermissionDenied =>
            {
                match connect(&coordination) {
                    Ok(mut stream) => match io::copy(&mut stream, &mut io::sink()) {
                        Ok(_) => {}
                        Err(error) if disconnected(&error) => {}
                        Err(error) => return Err(error),
                    },
                    // A name can be bound before its owner has started listening.
                    Err(connect_error)
                        if error.kind() == io::ErrorKind::AddrInUse
                            && matches!(
                                connect_error.kind(),
                                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                            ) =>
                    {
                        thread::yield_now();
                        continue;
                    }
                    Err(error) if unavailable(&error) || disconnected(&error) => {}
                    Err(error) => return Err(error),
                }
                return connect(name);
            }
            Err(error) => return Err(error),
        }
    };

    // A previous owner may have completed startup before this caller acquired the name.
    match connect(name) {
        Ok(stream) => return Ok(stream),
        Err(error) if unavailable(&error) => {}
        Err(error) => return Err(error),
    }

    on_missing()
}

/// Waits for a service connection, checking the process between connection attempts.
pub fn wait_for_service(name: &str, process: &mut Process) -> io::Result<Stream> {
    loop {
        match connect(name) {
            Ok(stream) => return Ok(stream),
            Err(error) if unavailable(&error) => {}
            Err(error) => return Err(error),
        }
        if let Some(status) = process.try_wait()? {
            match connect(name) {
                Ok(stream) => return Ok(stream),
                Err(error) if unavailable(&error) => {}
                Err(error) => return Err(error),
            }
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                format!("service process exited before connecting: {status}"),
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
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
