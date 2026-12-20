use std::io;

use daemn::tokio as ipc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Mutex,
};

// Host runtimes can issue overlapping calls, including an abort while both halves are busy.
pub struct Connection {
    reader: Mutex<ipc::ReadHalf>,
    writer: Mutex<ipc::WriteHalf>,
    abort: ipc::AbortHandle,
    pub pid: io::Result<u32>,
    pub user: io::Result<daemn::User>,
}

impl From<ipc::Stream> for Connection {
    fn from(stream: ipc::Stream) -> Self {
        let pid = stream.peer_pid();
        let user = stream.peer_user();
        let abort = stream.abort_handle();
        let (reader, writer) = stream.split();
        Self {
            reader: Mutex::new(reader),
            writer: Mutex::new(writer),
            abort,
            pid,
            user,
        }
    }
}

impl Connection {
    pub async fn read(&self, size: usize) -> io::Result<Vec<u8>> {
        let mut data = Vec::with_capacity(size);
        self.reader.lock().await.read_buf(&mut data).await?;
        Ok(data)
    }

    pub async fn write(&self, data: &[u8]) -> io::Result<()> {
        let mut writer = self.writer.lock().await;
        writer.write_all(data).await?;
        writer.flush().await
    }

    pub async fn shutdown(&self) -> io::Result<()> {
        self.writer.lock().await.shutdown().await
    }

    pub fn abort(&self) -> io::Result<()> {
        self.abort.abort()
    }
}
