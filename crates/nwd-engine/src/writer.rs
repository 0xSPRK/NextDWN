//! Dedicated bounded-channel writer for `<name>.nwpart` files.
//!
//! Every chunk is written and `sync_data`-ed before its acknowledgement is
//! sent back, so the download loop publishes an offset only after the bytes
//! are durable on disk.

use crate::error::Error;
use bytes::Bytes;
use std::io::SeekFrom;
use std::path::PathBuf;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

/// Number of chunks buffered between the network reader and the writer task.
pub(crate) const CHANNEL_CAPACITY: usize = 4;

enum Command {
    Chunk {
        bytes: Bytes,
        ack: oneshot::Sender<Result<u64, String>>,
    },
    Finish {
        ack: oneshot::Sender<Result<u64, String>>,
    },
}

pub(crate) struct PartWriter {
    tx: mpsc::Sender<Command>,
    handle: JoinHandle<Result<u64, Error>>,
}

impl PartWriter {
    /// Opens `path` at `offset` and starts the writer task.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] if the part file cannot be opened or seeked.
    pub(crate) async fn start(path: PathBuf, offset: u64) -> Result<Self, Error> {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .await
            .map_err(|source| Error::Io {
                path: path.clone(),
                source,
            })?;
        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|source| Error::Io {
                path: path.clone(),
                source,
            })?;

        let (tx, mut rx) = mpsc::channel(CHANNEL_CAPACITY);
        let handle = tokio::spawn(async move {
            let mut current = offset;
            while let Some(command) = rx.recv().await {
                match command {
                    Command::Chunk { bytes, ack } => {
                        let result = write_and_sync(&mut file, &path, &bytes).await;
                        match result {
                            Ok(()) => {
                                current += bytes.len() as u64;
                                let _ = ack.send(Ok(current));
                            }
                            Err(err) => {
                                let message = err.to_string();
                                let _ = ack.send(Err(message.clone()));
                                return Err(Error::Writer(message));
                            }
                        }
                    }
                    Command::Finish { ack } => {
                        let result = sync_and_close(&mut file, &path).await;
                        let reply = result
                            .as_ref()
                            .map(|()| current)
                            .map_err(ToString::to_string);
                        let _ = ack.send(reply);
                        return result.map(|()| current);
                    }
                }
            }
            sync_and_close(&mut file, &path).await?;
            Ok(current)
        });

        Ok(Self { tx, handle })
    }

    /// Writes one chunk and waits until its bytes are synced to disk.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Writer`] if the writer task failed.
    pub(crate) async fn write(&self, bytes: Bytes) -> Result<u64, Error> {
        let (ack, rx) = oneshot::channel();
        self.tx
            .send(Command::Chunk { bytes, ack })
            .await
            .map_err(|_| Error::Writer("channel closed".to_owned()))?;
        rx.await
            .map_err(|_| Error::Writer("writer terminated".to_owned()))?
            .map_err(Error::Writer)
    }

    /// Syncs and closes the part file, returning the final durable offset.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Writer`] or [`Error::Io`] on failure.
    pub(crate) async fn finish(self) -> Result<u64, Error> {
        let (ack, rx) = oneshot::channel();
        self.tx
            .send(Command::Finish { ack })
            .await
            .map_err(|_| Error::Writer("channel closed".to_owned()))?;
        let offset = rx
            .await
            .map_err(|_| Error::Writer("writer terminated".to_owned()))?
            .map_err(Error::Writer)?;
        self.handle
            .await
            .map_err(|err| Error::Writer(err.to_string()))??;
        Ok(offset)
    }
}

async fn write_and_sync(
    file: &mut File,
    path: &std::path::Path,
    bytes: &[u8],
) -> Result<(), Error> {
    file.write_all(bytes).await.map_err(|source| Error::Io {
        path: path.to_path_buf(),
        source,
    })?;
    file.sync_data().await.map_err(|source| Error::Io {
        path: path.to_path_buf(),
        source,
    })
}

async fn sync_and_close(file: &mut File, path: &std::path::Path) -> Result<(), Error> {
    file.sync_data().await.map_err(|source| Error::Io {
        path: path.to_path_buf(),
        source,
    })?;
    file.flush().await.map_err(|source| Error::Io {
        path: path.to_path_buf(),
        source,
    })
}
