use std::{io, process::Command, sync::mpsc, thread, time::Duration};

use crate::{Stream, connect, listen, spawn};

pub fn connect_or_spawn(name: &str, command: Command) -> io::Result<Stream> {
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

    let mut child = spawn(command)?;
    let (finished, exit) = mpsc::channel();
    thread::spawn(move || {
        let _ = finished.send(child.wait());
    });
    loop {
        match connect(name) {
            Ok(stream) => return Ok(stream),
            Err(error) if unavailable(&error) => {}
            Err(error) => return Err(error),
        }
        match exit.recv_timeout(Duration::from_millis(10)) {
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Ok(result) => {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    format!("service process exited before connecting: {}", result?),
                ));
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(io::Error::other("process exit notification disconnected"));
            }
        }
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
