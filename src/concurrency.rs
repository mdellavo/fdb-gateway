//! Soft concurrency limiter for in-flight RPCs.
//!
//! When `MAX_CONCURRENT_RPCS` is set to a positive integer, the gateway
//! rejects new requests with [`tonic::Code::ResourceExhausted`] once that
//! many RPCs are already executing.  Streaming RPCs count as one slot for
//! their entire stream lifetime.  Set to `0` (the default) to disable the
//! limit.
//!
//! | Variable              | Default | Meaning                                 |
//! |-----------------------|---------|-----------------------------------------|
//! | `MAX_CONCURRENT_RPCS` | `0`     | `0` = unlimited; positive = hard cap   |

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

use crate::metrics::Metrics;

/// RAII permit for a single in-flight RPC slot.
///
/// Acquired via [`ConcurrencyLimiter::try_acquire`] and automatically releases
/// the slot when dropped.  For streaming handlers the permit should be moved
/// into the spawned task so it is held for the full stream lifetime.
#[derive(Debug)]
pub struct RpcPermit {
    _inner: Option<OwnedSemaphorePermit>,
    in_flight: prometheus::Gauge,
}

impl Drop for RpcPermit {
    fn drop(&mut self) {
        self.in_flight.dec();
    }
}

/// Shared concurrency limiter, held by [`crate::server::GatewayServer`] via `Arc`.
pub struct ConcurrencyLimiter {
    semaphore: Option<Arc<Semaphore>>,
    max: usize,
    metrics: Arc<Metrics>,
}

impl ConcurrencyLimiter {
    /// Create a limiter with an explicit cap.  `max = 0` means unlimited.
    pub fn new(max: usize, metrics: Arc<Metrics>) -> Self {
        let semaphore = if max > 0 {
            tracing::info!(max_concurrent_rpcs = max, "concurrency limiter enabled");
            Some(Arc::new(Semaphore::new(max)))
        } else {
            tracing::info!("concurrency limiter disabled (MAX_CONCURRENT_RPCS=0)");
            None
        };
        Self {
            semaphore,
            max,
            metrics,
        }
    }

    /// Read `MAX_CONCURRENT_RPCS` from the environment and construct a limiter.
    pub fn from_env(metrics: Arc<Metrics>) -> Self {
        let max = std::env::var("MAX_CONCURRENT_RPCS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        Self::new(max, metrics)
    }

    /// Attempt to acquire one RPC slot.
    ///
    /// Returns `Ok(RpcPermit)` when a slot is available (the permit releases
    /// the slot when dropped).  Returns `Err(Status::resource_exhausted)` when
    /// all slots are occupied.  Always succeeds when no limit is configured.
    pub fn try_acquire(&self) -> Result<RpcPermit, Status> {
        match &self.semaphore {
            None => {
                self.metrics.rpc_in_flight.inc();
                Ok(RpcPermit {
                    _inner: None,
                    in_flight: self.metrics.rpc_in_flight.clone(),
                })
            }
            Some(sem) => match Arc::clone(sem).try_acquire_owned() {
                Ok(permit) => {
                    self.metrics.rpc_in_flight.inc();
                    Ok(RpcPermit {
                        _inner: Some(permit),
                        in_flight: self.metrics.rpc_in_flight.clone(),
                    })
                }
                Err(_) => {
                    self.metrics.rpc_concurrency_rejected.inc();
                    Err(Status::resource_exhausted(format!(
                        "server at capacity ({} concurrent RPCs)",
                        self.max
                    )))
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::Registry;

    fn make_limiter(max: usize) -> ConcurrencyLimiter {
        let metrics = Arc::new(Metrics::new(&Registry::new()).unwrap());
        ConcurrencyLimiter::new(max, metrics)
    }

    #[test]
    fn unlimited_never_rejects() {
        let limiter = make_limiter(0);
        for _ in 0..1000 {
            assert!(limiter.try_acquire().is_ok());
        }
    }

    #[test]
    fn limit_enforced_when_full() {
        let limiter = make_limiter(2);
        let _p1 = limiter.try_acquire().unwrap();
        let _p2 = limiter.try_acquire().unwrap();
        let err = limiter.try_acquire().unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn slot_released_on_drop() {
        let limiter = make_limiter(1);
        {
            let _p = limiter.try_acquire().unwrap();
            assert!(limiter.try_acquire().is_err());
        }
        // permit dropped — slot is free again
        assert!(limiter.try_acquire().is_ok());
    }

    #[test]
    fn in_flight_gauge_tracks_permits() {
        let metrics = Arc::new(Metrics::new(&Registry::new()).unwrap());
        let limiter = ConcurrencyLimiter::new(10, Arc::clone(&metrics));
        assert_eq!(metrics.rpc_in_flight.get(), 0.0);
        let p1 = limiter.try_acquire().unwrap();
        assert_eq!(metrics.rpc_in_flight.get(), 1.0);
        let p2 = limiter.try_acquire().unwrap();
        assert_eq!(metrics.rpc_in_flight.get(), 2.0);
        drop(p1);
        assert_eq!(metrics.rpc_in_flight.get(), 1.0);
        drop(p2);
        assert_eq!(metrics.rpc_in_flight.get(), 0.0);
    }

    #[test]
    fn rejected_counter_increments() {
        let metrics = Arc::new(Metrics::new(&Registry::new()).unwrap());
        let limiter = ConcurrencyLimiter::new(1, Arc::clone(&metrics));
        let _p = limiter.try_acquire().unwrap();
        let _ = limiter.try_acquire(); // rejected
        assert_eq!(metrics.rpc_concurrency_rejected.get(), 1.0);
    }
}
