use std::io;

use daemn::{Activation, tokio as ipc};
use daemn_bindings::Connection;
use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::{future_into_py, get_runtime};

use crate::{
    Listener,
    process::{Command, Process},
};

#[pyclass(frozen)]
struct AsyncStream(Connection);

impl From<ipc::Stream> for AsyncStream {
    fn from(stream: ipc::Stream) -> Self {
        Self(stream.into())
    }
}

#[pymethods]
impl AsyncStream {
    fn peer_pid(&self) -> PyResult<u32> {
        self.0
            .pid
            .as_ref()
            .copied()
            .map_err(|e| io::Error::from(e.kind()).into())
    }

    fn peer_user(&self) -> PyResult<String> {
        self.0
            .user
            .as_ref()
            .map(ToString::to_string)
            .map_err(|e| io::Error::from(e.kind()).into())
    }

    fn read(slf: Py<Self>, py: Python<'_>, size: usize) -> PyResult<Bound<'_, PyAny>> {
        future_into_py(py, async move { Ok(slf.get().0.read(size).await?) })
    }

    fn write(slf: Py<Self>, py: Python<'_>, data: Vec<u8>) -> PyResult<Bound<'_, PyAny>> {
        future_into_py(py, async move { Ok(slf.get().0.write(&data).await?) })
    }

    fn shutdown(slf: Py<Self>, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        future_into_py(py, async move { Ok(slf.get().0.shutdown().await?) })
    }

    fn abort(&self) -> PyResult<()> {
        Ok(self.0.abort()?)
    }
}

#[pyclass(frozen)]
struct AsyncListener(ipc::Listener);

#[pymethods]
impl AsyncListener {
    #[new]
    fn new(py: Python<'_>, name: &str) -> PyResult<Self> {
        py.detach(|| {
            let _runtime = get_runtime().enter();
            Ok(Self(ipc::listen(name)?))
        })
    }

    fn accept(slf: Py<Self>, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        future_into_py(py, async move {
            match slf.get().0.accept().await {
                Ok(stream) => Ok(Some(AsyncStream::from(stream))),
                Err(e) if e.kind() == io::ErrorKind::NotConnected => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
    }

    fn close(&self) -> PyResult<()> {
        Ok(self.0.shutdown()?)
    }
}

#[pyfunction]
fn connect_async(py: Python<'_>, name: String) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        Ok(AsyncStream::from(ipc::connect(&name).await?))
    })
}

#[pyfunction]
fn activate_async(py: Python<'_>, name: String, command: Command) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        Ok(AsyncStream::from(
            ipc::activate(&name, command.daemon()).await?,
        ))
    })
}

#[pyfunction]
fn coordinate_async(py: Python<'_>, name: String) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        let result = ipc::coordinate(&name).await?;
        Python::attach(|py| {
            Ok(match result {
                Activation::Connected(stream) => Py::new(py, AsyncStream::from(stream))?.into_any(),
                Activation::Start(listener) => Py::new(py, Listener(listener))?.into_any(),
            })
        })
    })
}

#[pyfunction]
fn wait_for_service_async(
    py: Python<'_>,
    name: String,
    process: Py<Process>,
) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        Ok(AsyncStream::from(
            ipc::wait_for_service(&name, &process.get().0).await?,
        ))
    })
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncStream>()?;
    m.add_class::<AsyncListener>()?;
    m.add_function(wrap_pyfunction!(connect_async, m)?)?;
    m.add_function(wrap_pyfunction!(activate_async, m)?)?;
    m.add_function(wrap_pyfunction!(coordinate_async, m)?)?;
    m.add_function(wrap_pyfunction!(wait_for_service_async, m)?)?;
    Ok(())
}
