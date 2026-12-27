//! Cancellation primitive built on a bounded Tokio watch channel.

use crate::error::Error;
use std::future::Future;
use tokio::sync::watch;

/// Signal that requests cancellation of a download.
#[derive(Clone, Debug)]
pub struct CancellationToken {
    rx: watch::Receiver<bool>,
}

/// Owner of a [`CancellationToken`].
#[derive(Debug)]
pub struct Canceller {
    tx: watch::Sender<bool>,
}

/// Creates a linked canceller/token pair.
#[must_use]
pub fn cancellation_channel() -> (Canceller, CancellationToken) {
    let (tx, rx) = watch::channel(false);
    (Canceller { tx }, CancellationToken { rx })
}

impl Canceller {
    /// Signals cancellation to all clones of the associated token.
    pub fn cancel(&self) {
        let _ = self.tx.send(true);
    }
}

impl CancellationToken {
    /// Returns `true` if cancellation has been requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        *self.rx.borrow()
    }

    /// Waits until cancellation is requested.
    ///
    /// When the [`Canceller`] is dropped nobody can cancel any more, so this
    /// future never resolves and downloads keep running.
    pub async fn cancelled(&self) {
        let mut rx = self.rx.clone();
        loop {
            if *rx.borrow() {
                return;
            }
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

/// Runs a future, returning [`Error::Cancelled`] if cancellation wins the race.
pub(crate) async fn cancellable<F: Future>(
    token: &CancellationToken,
    future: F,
) -> Result<F::Output, Error> {
    if token.is_cancelled() {
        return Err(Error::Cancelled);
    }
    tokio::select! {
        () = token.cancelled() => Err(Error::Cancelled),
        output = future => Ok(output),
    }
}
