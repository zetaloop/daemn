use std::{io, thread, time::Duration};

use crate::{Daemon, Stream, connect, listen};

pub fn connect_or_spawn(name: &str, daemon: Daemon) -> io::Result<Stream> {
    match connect(name) {
        Ok(stream) => return Ok(stream),
        Err(error) if unavailable(&error) => {}
        Err(error) => return Err(error),
    }

    let coordination = format!("daemn.{name}");
    let _listener = match listen(&coordination) {
        Ok(listener) => listener,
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
                Err(error) if unavailable(&error) || disconnected(&error) => {}
                Err(error) => return Err(error),
            }
            return connect(name);
        }
        Err(error) => return Err(error),
    };

    // A previous owner may have completed startup before this caller acquired the name.
    match connect(name) {
        Ok(stream) => return Ok(stream),
        Err(error) if unavailable(&error) => {}
        Err(error) => return Err(error),
    }

    let mut process = daemon.spawn()?;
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
