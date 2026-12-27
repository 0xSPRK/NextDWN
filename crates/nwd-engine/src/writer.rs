//! Dedicated bounded-channel writer for `<name>.nwpart` files.
//!
//! Bytes are handed to the writer task as they arrive, but `sync_data` runs
//! only when enough time or volume has accumulated, so a download never pays a
//! sync per chunk. Pending bytes are synced on cancellation, errors, and
//! completion; the offset published to callers only ever advances to the last
//! synced position.

use crate::error::Error;
use bytes::Bytes;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

/// Number of chunks buffered between the network reader and the writer task.
pub(crate) const CHANNEL_CAPACITY: usize = 4;

/// When the writer flushes accumulated bytes to durable storage.
#[derive(Clone, Debug)]
pub struct SyncPolicy {
    /// Maximum age of unsynced bytes before a time-based sync triggers.
    pub interval: Duration,
    /// Maximum volume of unsynced bytes before a volume-based sync triggers.
    pub bytes: u64,
}

impl Default for SyncPolicy {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(1),
            bytes: 32 * 1024 * 1024,
        }
    }
}

enum Command {
    Chunk {
        bytes: Bytes,
    },
    /// Sync everything, close the file, and reply with the final offset.
    Finish {
        reply: oneshot::Sender<Result<u64, String>>,
    },
}

pub(crate) struct PartWriter {
    tx: mpsc::Sender<Command>,
    synced: watch::Receiver<u64>,
    handle: JoinHandle<Result<u64, Error>>,
}

impl PartWriter {
    /// Opens `path` at `offset` and starts the writer task.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] if the part file cannot be opened or seeked.
    pub(crate) async fn start(
        path: PathBuf,
        offset: u64,
        policy: SyncPolicy,
    ) -> Result<Self, Error> {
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
        let (synced_tx, synced_rx) = watch::channel(offset);
        let handle = tokio::spawn(async move {
            let mut writer = WriterState {
                file,
                path,
                written: offset,
                durable: offset,
                unsynced: 0,
                policy,
                synced: synced_tx,
            };
            let mut deadline = tokio::time::Instant::now() + writer.policy.interval;
            loop {
                tokio::select! {
                    command = rx.recv() => match command {
                        Some(Command::Chunk { bytes }) => {
                            writer.append(&bytes).await?;
                            if writer.unsynced >= writer.policy.bytes
                                && let Err(err) = writer.flush().await
                            {
                                return Err(err);
                            }
                        }
                        Some(Command::Finish { reply }) => {
                            let result = writer.finalize().await;
                            let reply_value = result
                                .as_ref()
                                .map(|total| *total)
                                .map_err(ToString::to_string);
                            let _ = reply.send(reply_value);
                            return result;
                        }
                        None => return writer.finalize().await,
                    },
                    () = tokio::time::sleep_until(deadline) => {
                        if writer.unsynced > 0
                            && let Err(err) = writer.flush().await
                        {
                            return Err(err);
                        }
                        deadline = tokio::time::Instant::now() + writer.policy.interval;
                    }
                }
            }
        });

        Ok(Self {
            tx,
            synced: synced_rx,
            handle,
        })
    }

    /// Hands one chunk to the writer task, applying bounded-channel backpressure.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Writer`] if the writer task is gone.
    pub(crate) async fn write(&self, bytes: Bytes) -> Result<(), Error> {
        self.tx
            .send(Command::Chunk { bytes })
            .await
            .map_err(|_| Error::Writer("channel closed".to_owned()))
    }

    /// Returns the last offset the writer task confirmed as synced.
    #[must_use]
    pub(crate) fn synced(&self) -> u64 {
        *self.synced.borrow()
    }

    /// Syncs everything, closes the file, and returns the final written offset.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Writer`] or [`Error::Io`] on failure.
    pub(crate) async fn finish(self) -> Result<u64, Error> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let sent = self
            .tx
            .send(Command::Finish { reply: reply_tx })
            .await
            .map_err(|_| Error::Writer("channel closed".to_owned()));
        let replied = match sent {
            Ok(()) => reply_rx
                .await
                .map_err(|_| Error::Writer("writer terminated".to_owned())),
            Err(err) => Err(err),
        };
        match replied {
            Ok(Ok(total)) => {
                self.handle
                    .await
                    .map_err(|err| Error::Writer(err.to_string()))??;
                Ok(total)
            }
            Ok(Err(message)) => Err(Error::Writer(message)),
            Err(_) => match self.handle.await {
                Ok(Ok(total)) => Ok(total),
                Ok(Err(task_err)) => Err(task_err),
                Err(join_err) => Err(Error::Writer(join_err.to_string())),
            },
        }
    }
}

struct WriterState {
    file: File,
    path: PathBuf,
    /// Bytes handed to the OS, synced or not.
    written: u64,
    /// Bytes confirmed durable by the last `sync_data`.
    durable: u64,
    /// Bytes written since the last sync.
    unsynced: u64,
    policy: SyncPolicy,
    synced: watch::Sender<u64>,
}

impl WriterState {
    async fn append(&mut self, bytes: &Bytes) -> Result<(), Error> {
        self.file
            .write_all(bytes)
            .await
            .map_err(|source| Error::Io {
                path: self.path.clone(),
                source,
            })?;
        self.written += bytes.len() as u64;
        self.unsynced += bytes.len() as u64;
        Ok(())
    }

    async fn flush(&mut self) -> Result<u64, Error> {
        self.file.sync_data().await.map_err(|source| Error::Io {
            path: self.path.clone(),
            source,
        })?;
        self.durable = self.written;
        self.unsynced = 0;
        let _ = self.synced.send(self.durable);
        Ok(self.durable)
    }

    async fn finalize(mut self) -> Result<u64, Error> {
        self.flush().await?;
        Ok(self.written)
    }
}
