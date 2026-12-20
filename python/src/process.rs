use std::{collections::HashMap, ffi::OsString, path::PathBuf};

use daemn::{Daemon, Stdio};
use daemn_bindings::{duplicate, exit_code};
use pyo3::{prelude::*, types::PyInt};

use crate::Stream;

#[derive(FromPyObject)]
pub struct Command {
    program: PathBuf,
    args: Vec<PathBuf>,
    cwd: Option<PathBuf>,
    env: Option<HashMap<OsString, OsString>>,
    #[pyo3(from_py_with = stdio)]
    stdin: Stdio,
    #[pyo3(from_py_with = stdio)]
    stdout: Stdio,
    #[pyo3(from_py_with = stdio)]
    stderr: Stdio,
}

fn stdio(obj: &Bound<'_, PyAny>) -> PyResult<Stdio> {
    if obj.is_none() {
        return Ok(Stdio::null());
    }
    let fd: i32 = if obj.is_instance_of::<PyInt>() {
        obj.extract()?
    } else {
        obj.call_method0("fileno")?.extract()?
    };
    #[cfg(windows)]
    let fd = obj
        .py()
        .import("msvcrt")?
        .call_method1("get_osfhandle", (fd,))?
        .extract()?;
    Ok(duplicate(fd)?)
}

impl Command {
    pub fn daemon(self) -> Daemon {
        let mut daemon = Daemon::new(self.program).args(self.args);
        if let Some(cwd) = self.cwd {
            daemon = daemon.current_dir(cwd);
        }
        if let Some(env) = self.env {
            daemon = daemon.env_clear().envs(env);
        }
        daemon
            .stdin(self.stdin)
            .stdout(self.stdout)
            .stderr(self.stderr)
    }
}

#[pyclass(frozen, module = "daemn")]
pub struct Process(pub daemn::Process);

#[pymethods]
impl Process {
    #[getter]
    fn pid(&self) -> u32 {
        self.0.id()
    }

    fn poll(&self) -> PyResult<Option<i64>> {
        Ok(self.0.try_wait()?.map(exit_code))
    }

    fn wait(&self, py: Python<'_>) -> PyResult<i64> {
        Ok(exit_code(py.detach(|| self.0.wait())?))
    }

    fn wait_async(slf: Py<Self>, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(exit_code(slf.get().0.wait_async().await?))
        })
    }

    fn kill(&self) -> PyResult<()> {
        Ok(self.0.kill()?)
    }
}

#[pyfunction]
pub fn spawn(py: Python<'_>, command: Command) -> PyResult<Process> {
    let daemon = command.daemon();
    Ok(Process(py.detach(|| daemon.spawn())?))
}

#[pyfunction]
pub fn activate(py: Python<'_>, name: &str, command: Command) -> PyResult<Stream> {
    let daemon = command.daemon();
    Ok(Stream(py.detach(|| daemn::activate(name, daemon))?))
}

#[pyfunction]
pub fn wait_for_service(py: Python<'_>, name: &str, process: &Process) -> PyResult<Stream> {
    Ok(Stream(
        py.detach(|| daemn::wait_for_service(name, &process.0))?,
    ))
}
