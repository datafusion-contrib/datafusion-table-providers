//! Shared `bb8` pool helpers that surface `connect()` failures immediately instead of
//! waiting for `bb8`'s default 30s `connection_timeout` and returning `RunError::TimedOut`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use tokio::sync::Notify;

/// Classified error recorded when a `bb8::ManageConnection::connect` attempt fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectFailure {
    /// Human-readable error message (including driver SQLSTATE/code when available).
    pub message: String,
    /// `true` when the failure represents invalid/expired credentials.
    pub is_auth_error: bool,
}

/// Race-free tracker for the most recent `connect()` failure on a `bb8` pool.
#[derive(Debug)]
pub struct LastConnectError {
    state: Mutex<Option<(u64, ConnectFailure)>>,
    seq: AtomicU64,
    notify: Notify,
}

impl Default for LastConnectError {
    /// Creates an empty tracker with sequence counter `0`.
    fn default() -> Self {
        Self {
            state: Mutex::new(None),
            seq: AtomicU64::new(0),
            notify: Notify::new(),
        }
    }
}

impl LastConnectError {
    /// Returns the current monotonic failure sequence number.
    pub fn current_seq(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Records a new `connect()` failure and wakes all waiting `acquire_conn` callers.
    pub fn record(&self, message: String, is_auth_error: bool) {
        let next = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        if let Ok(mut guard) = self.state.lock() {
            *guard = Some((
                next,
                ConnectFailure {
                    message,
                    is_auth_error,
                },
            ));
        }
        self.notify.notify_waiters();
    }

    /// Returns the latest failure recorded strictly after `start_seq`, if any.
    pub fn latest_since(&self, start_seq: u64) -> Option<ConnectFailure> {
        let guard = self.state.lock().ok()?;
        guard
            .as_ref()
            .filter(|(seq, _)| *seq > start_seq)
            .map(|(_, failure)| failure.clone())
    }

    /// Waits until a failure is recorded strictly after `start_seq` and returns it.
    pub async fn wait_since(&self, start_seq: u64) -> ConnectFailure {
        loop {
            let notified = self.notify.notified();
            if let Some(failure) = self.latest_since(start_seq) {
                return failure;
            }
            notified.await;
        }
    }
}

/// Result error returned by [`acquire_conn`].
#[derive(Debug)]
pub enum AcquireError<E> {
    /// A `connect()` error captured directly from the connection manager.
    Connect(ConnectFailure),
    /// An error returned by `bb8::Pool::get_owned` (e.g. pool timeout without a connect failure).
    Pool(bb8::RunError<E>),
}

/// Acquires a pooled `bb8` connection, waking immediately if a `connect()` failure is recorded
/// instead of blocking until `bb8`'s `connection_timeout` expires.
pub async fn acquire_conn<M>(
    pool: &bb8::Pool<M>,
    last_error: &LastConnectError,
) -> Result<bb8::PooledConnection<'static, M>, AcquireError<M::Error>>
where
    M: bb8::ManageConnection,
{
    let start_seq = last_error.current_seq();
    tokio::select! {
        res = pool.get_owned() => match res {
            Ok(conn) => Ok(conn),
            Err(bb8::RunError::TimedOut) => {
                if let Some(failure) = last_error.latest_since(start_seq) {
                    Err(AcquireError::Connect(failure))
                } else {
                    Err(AcquireError::Pool(bb8::RunError::TimedOut))
                }
            }
            Err(e) => Err(AcquireError::Pool(e)),
        },
        failure = last_error.wait_since(start_seq) => Err(AcquireError::Connect(failure)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn last_connect_error_wakes_waiter_immediately() {
        let tracker = Arc::new(LastConnectError::default());
        let start_seq = tracker.current_seq();
        assert!(tracker.latest_since(start_seq).is_none());

        let recorder = Arc::clone(&tracker);
        tokio::spawn(async move {
            recorder.record("auth failed".to_string(), true);
        });

        let failure = tracker.wait_since(start_seq).await;
        assert_eq!(failure.message, "auth failed");
        assert!(failure.is_auth_error);
    }
}
