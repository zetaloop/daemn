use std::{io, pin::pin};

use ::tokio::{
    io::{copy, sink},
    task::{JoinSet, yield_now},
    time::timeout,
};

use super::{Activation, Join, available, coordination_name, drained, exited, join, reserve};
use crate::{
    Daemon, Process,
    tokio::{RETRY, Stream, connect},
};

/// Shares the `daemn.<name>` startup reservation with [`crate::activate`].
/// Once process creation begins, the daemon can outlive the calling task.
pub async fn activate(name: &str, daemon: Daemon) -> io::Result<Stream> {
    activate_with(name, || async move {
        // Dropping the set cancels a launch still queued on the blocking pool.
        let mut launch = JoinSet::new();
        launch.spawn_blocking(move || daemon.spawn());
        let process = launch
            .join_next()
            .await
            .unwrap()
            .map_err(io::Error::other)??;
        wait_for_service(name, &process).await
    })
    .await
}

/// Only the caller holding `daemn.<name>` invokes `on_missing`. Cancelling its
/// future releases the reservation. Other callers then try the service once.
pub async fn activate_with<F>(name: &str, on_missing: impl FnOnce() -> F) -> io::Result<Stream>
where
    F: Future<Output = io::Result<Stream>>,
{
    match coordinate(name).await? {
        Activation::Connected(stream) => Ok(stream),
        Activation::Start(_listener) => on_missing().await,
    }
}

/// As in [`crate::coordinate`], the caller responsible for startup holds a synchronous listener on `daemn.<name>`.
pub async fn coordinate(name: &str) -> io::Result<Activation<Stream>> {
    if let Some(stream) = available(connect(name).await)? {
        return Ok(Activation::Connected(stream));
    }

    let coordination = coordination_name(name);
    let Some(listener) = reserve(&coordination)? else {
        loop {
            match join(&coordination, connect(&coordination).await)? {
                Join::Binding => yield_now().await,
                Join::Connected(mut stream) => {
                    drained(copy(&mut stream, &mut sink()).await)?;
                    break;
                }
                Join::Finished => break,
            }
        }
        return connect(name).await.map(Activation::Connected);
    };
    Ok(match available(connect(name).await)? {
        Some(stream) => Activation::Connected(stream),
        None => Activation::Start(listener),
    })
}

/// Checks for early process exit between connection attempts without acquiring the startup reservation.
pub async fn wait_for_service(name: &str, process: &Process) -> io::Result<Stream> {
    let mut exit = pin!(process.wait_async());
    loop {
        if let Some(stream) = available(connect(name).await)? {
            return Ok(stream);
        }
        if let Ok(status) = timeout(RETRY, &mut exit).await {
            let status = status?;
            return available(connect(name).await)?.ok_or_else(|| exited(status));
        }
    }
}
