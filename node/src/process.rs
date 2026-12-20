use std::{collections::HashMap, io};

use daemn::{Activation, Daemon, Stdio, tokio as ipc};
use daemn_bindings::{duplicate, exit_code};
use napi::{Result, bindgen_prelude::Either};
use napi_derive::napi;

use crate::{Cancellation, Connection, cancellable};

#[napi(object)]
pub struct Command {
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub env: Option<HashMap<String, String>>,
    pub stdin: Option<Either<String, i32>>,
    pub stdout: Option<Either<String, i32>>,
    pub stderr: Option<Either<String, i32>>,
}

fn stdio(value: Option<Either<String, i32>>) -> io::Result<Stdio> {
    match value {
        None => Ok(Stdio::null()),
        Some(Either::A(mode)) if mode == "ignore" => Ok(Stdio::null()),
        Some(Either::A(mode)) if mode == "inherit" => Ok(Stdio::inherit()),
        Some(Either::A(_)) => Err(io::ErrorKind::InvalidInput.into()),
        Some(Either::B(fd)) => duplicate(fd),
    }
}

impl Command {
    fn daemon(self) -> io::Result<Daemon> {
        let mut daemon = Daemon::new(self.program).args(self.args);
        if let Some(cwd) = self.cwd {
            daemon = daemon.current_dir(cwd);
        }
        if let Some(env) = self.env {
            daemon = daemon.env_clear().envs(env);
        }
        Ok(daemon
            .stdin(stdio(self.stdin)?)
            .stdout(stdio(self.stdout)?)
            .stderr(stdio(self.stderr)?))
    }
}

#[napi]
pub struct Process(daemn::Process);

#[napi]
impl Process {
    #[napi(getter)]
    pub fn pid(&self) -> u32 {
        self.0.id()
    }

    #[napi]
    pub fn try_wait(&self) -> Result<Option<i64>> {
        Ok(self.0.try_wait()?.map(exit_code))
    }

    #[napi]
    pub async fn wait(&self) -> Result<i64> {
        Ok(exit_code(self.0.wait_async().await?))
    }

    #[napi]
    pub fn kill(&self) -> Result<()> {
        Ok(self.0.kill()?)
    }
}

#[napi]
pub async fn spawn(command: Command) -> Result<Process> {
    let daemon = command.daemon()?;
    Ok(Process(
        tokio::task::spawn_blocking(move || daemon.spawn())
            .await
            .map_err(io::Error::other)??,
    ))
}

#[napi]
pub async fn activate(
    name: String,
    command: Command,
    cancel: Option<&Cancellation>,
) -> Result<Connection> {
    cancellable(cancel, ipc::activate(&name, command.daemon()?))
        .await
        .map(Into::into)
}

#[napi]
pub async fn wait_for_service(
    name: String,
    process: &Process,
    cancel: Option<&Cancellation>,
) -> Result<Connection> {
    cancellable(cancel, ipc::wait_for_service(&name, &process.0))
        .await
        .map(Into::into)
}

#[napi]
pub struct Reservation(daemn::Listener);

#[napi]
impl Reservation {
    #[napi]
    pub fn release(&self) -> Result<()> {
        Ok(self.0.shutdown()?)
    }
}

#[napi]
pub async fn coordinate(
    name: String,
    cancel: Option<&Cancellation>,
) -> Result<Either<Connection, Reservation>> {
    Ok(match cancellable(cancel, ipc::coordinate(&name)).await? {
        Activation::Connected(stream) => Either::A(stream.into()),
        Activation::Start(listener) => Either::B(Reservation(listener)),
    })
}
