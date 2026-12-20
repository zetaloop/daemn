use std::io::{self, Read, Write};

use daemn::Activation;
use pyo3::{prelude::*, types::PyBytes};

mod asynchronous;
mod process;

#[pyclass(frozen)]
struct Stream(daemn::Stream);

#[pymethods]
impl Stream {
    fn read<'py>(&self, py: Python<'py>, size: usize) -> PyResult<Bound<'py, PyBytes>> {
        let mut bytes = vec![0; size];
        let n = py.detach(|| (&self.0).read(&mut bytes))?;
        Ok(PyBytes::new(py, &bytes[..n]))
    }

    fn write(&self, py: Python<'_>, data: &[u8]) -> PyResult<usize> {
        py.detach(|| (&self.0).write_all(data))?;
        Ok(data.len())
    }

    fn peer_pid(&self) -> PyResult<u32> {
        Ok(self.0.peer_pid()?)
    }

    fn peer_user(&self) -> PyResult<String> {
        Ok(self.0.peer_user()?.to_string())
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        match py.detach(|| self.0.shutdown()) {
            Err(e) if e.kind() == io::ErrorKind::NotConnected => Ok(()),
            result => Ok(result?),
        }
    }
}

#[pyclass(frozen)]
struct Listener(daemn::Listener);

#[pymethods]
impl Listener {
    #[new]
    fn new(py: Python<'_>, name: &str) -> PyResult<Self> {
        Ok(Self(py.detach(|| daemn::listen(name))?))
    }

    fn accept(&self, py: Python<'_>) -> PyResult<Option<Stream>> {
        match py.detach(|| self.0.accept()) {
            Ok(stream) => Ok(Some(Stream(stream))),
            Err(e) if e.kind() == io::ErrorKind::NotConnected => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        Ok(py.detach(|| self.0.shutdown())?)
    }
}

#[pyfunction]
fn connect(py: Python<'_>, name: &str) -> PyResult<Stream> {
    Ok(Stream(py.detach(|| daemn::connect(name))?))
}

#[pyfunction]
fn coordinate(py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
    Ok(match py.detach(|| daemn::coordinate(name))? {
        Activation::Connected(stream) => Py::new(py, Stream(stream))?.into_any(),
        Activation::Start(listener) => Py::new(py, Listener(listener))?.into_any(),
    })
}

#[pyfunction]
fn current_user() -> PyResult<String> {
    Ok(daemn::User::current()?.to_string())
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    asynchronous::register(m)?;
    m.add_class::<Stream>()?;
    m.add_class::<Listener>()?;
    m.add_class::<process::Process>()?;
    m.add_function(wrap_pyfunction!(connect, m)?)?;
    m.add_function(wrap_pyfunction!(coordinate, m)?)?;
    m.add_function(wrap_pyfunction!(current_user, m)?)?;
    m.add_function(wrap_pyfunction!(process::spawn, m)?)?;
    m.add_function(wrap_pyfunction!(process::activate, m)?)?;
    m.add_function(wrap_pyfunction!(process::wait_for_service, m)?)?;
    Ok(())
}
