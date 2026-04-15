//! Sliding-window circuit breaker for FDB operations.
//!
//! The breaker has three states:
//!
//! * **Closed** — requests pass through normally. FDB errors accumulate in a
//!   rolling window. When the count exceeds [`CircuitBreakerConfig::error_threshold`]
//!   within [`CircuitBreakerConfig::window`] seconds the circuit trips to **Open**.
//! * **Open** — all requests are rejected immediately with
//!   [`tonic::Status::unavailable`]. After [`CircuitBreakerConfig::open_timeout`]
//!   seconds the circuit transitions to **HalfOpen** to probe for recovery.
//! * **HalfOpen** — requests are allowed through as probes. The first successful
//!   FDB call closes the circuit; the first FDB error reopens it.
//!
//! Configuration is read from environment variables at startup:
//!
//! | Variable             | Default | Meaning                                              |
//! |----------------------|---------|------------------------------------------------------|
//! | `CB_ERROR_THRESHOLD` | `5`     | FDB errors within the window before the circuit opens |
//! | `CB_WINDOW_SECS`     | `10`    | Rolling window duration in seconds                   |
//! | `CB_OPEN_SECS`       | `30`    | Seconds to stay open before transitioning to half-open |

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tonic::Status;

use crate::metrics::Metrics;

/// Circuit breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Closed,
    Open,
    HalfOpen,
}

struct Inner {
    state: State,
    /// When the circuit last opened (used to compute the half-open probe window).
    opened_at: Option<Instant>,
    /// Sliding window of recent FDB error timestamps (populated only in `Closed`).
    error_window: VecDeque<Instant>,
}

/// Runtime configuration for the circuit breaker.
pub struct CircuitBreakerConfig {
    /// Number of FDB errors within `window` that trip the circuit to `Open`.
    pub error_threshold: usize,
    /// Duration of the rolling error window.
    pub window: Duration,
    /// How long to stay in `Open` before transitioning to `HalfOpen`.
    pub open_timeout: Duration,
}

impl CircuitBreakerConfig {
    /// Read configuration from environment variables, falling back to defaults.
    pub fn from_env() -> Self {
        let error_threshold = std::env::var("CB_ERROR_THRESHOLD")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5usize);
        let window_secs = std::env::var("CB_WINDOW_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(10);
        let open_secs = std::env::var("CB_OPEN_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30);
        Self {
            error_threshold,
            window: Duration::from_secs(window_secs),
            open_timeout: Duration::from_secs(open_secs),
        }
    }
}

/// Sliding-window circuit breaker shared across all gRPC handlers via `Arc`.
pub struct CircuitBreaker {
    inner: Mutex<Inner>,
    config: CircuitBreakerConfig,
    metrics: Arc<Metrics>,
}

impl CircuitBreaker {
    pub fn new(config: CircuitBreakerConfig, metrics: Arc<Metrics>) -> Self {
        tracing::info!(
            threshold = config.error_threshold,
            window_secs = config.window.as_secs(),
            open_secs = config.open_timeout.as_secs(),
            "circuit breaker initialised (closed)"
        );
        Self {
            inner: Mutex::new(Inner {
                state: State::Closed,
                opened_at: None,
                error_window: VecDeque::new(),
            }),
            config,
            metrics,
        }
    }

    /// Check whether the circuit allows this request.
    ///
    /// Returns `Ok(())` when the request may proceed. Returns
    /// `Err(Status::unavailable)` when the circuit is open and the request
    /// should be rejected immediately without touching FDB.
    pub fn check(&self) -> Result<(), Status> {
        let mut inner = self.inner.lock().expect("circuit breaker lock poisoned");
        match inner.state {
            State::Closed => Ok(()),
            State::Open => {
                let elapsed = inner
                    .opened_at
                    .expect("opened_at must be set when Open")
                    .elapsed();
                if elapsed >= self.config.open_timeout {
                    tracing::info!(
                        elapsed_secs = elapsed.as_secs_f64(),
                        "circuit breaker: open → half-open (probing)"
                    );
                    inner.state = State::HalfOpen;
                    self.metrics.circuit_breaker_state.set(1.0);
                    Ok(())
                } else {
                    self.metrics.circuit_breaker_rejections.inc();
                    Err(Status::unavailable(
                        "circuit breaker open: FDB error rate exceeded threshold",
                    ))
                }
            }
            State::HalfOpen => Ok(()),
        }
    }

    /// Record a successful FDB operation.
    ///
    /// In `HalfOpen` state this closes the circuit (the probe succeeded).
    /// In all other states this is a no-op.
    pub fn record_success(&self) {
        let mut inner = self.inner.lock().expect("circuit breaker lock poisoned");
        if inner.state == State::HalfOpen {
            tracing::info!("circuit breaker: half-open → closed (probe succeeded)");
            inner.state = State::Closed;
            inner.opened_at = None;
            inner.error_window.clear();
            self.metrics.circuit_breaker_state.set(0.0);
        }
    }

    /// Record a FDB error.
    ///
    /// * In `Closed` state: adds the error to the sliding window; trips to
    ///   `Open` when the threshold is exceeded.
    /// * In `HalfOpen` state: reopens the circuit immediately (probe failed).
    /// * In `Open` state: no-op.
    pub fn record_error(&self) {
        let mut inner = self.inner.lock().expect("circuit breaker lock poisoned");
        let now = Instant::now();
        match inner.state {
            State::Open => {}
            State::HalfOpen => {
                tracing::warn!("circuit breaker: half-open → open (probe failed)");
                inner.state = State::Open;
                inner.opened_at = Some(now);
                inner.error_window.clear();
                self.metrics.circuit_breaker_state.set(2.0);
                self.metrics.circuit_breaker_trips.inc();
            }
            State::Closed => {
                let cutoff = now - self.config.window;
                inner.error_window.retain(|&t| t > cutoff);
                inner.error_window.push_back(now);

                if inner.error_window.len() >= self.config.error_threshold {
                    tracing::warn!(
                        errors = inner.error_window.len(),
                        threshold = self.config.error_threshold,
                        window_secs = self.config.window.as_secs(),
                        "circuit breaker: closed → open"
                    );
                    inner.state = State::Open;
                    inner.opened_at = Some(now);
                    inner.error_window.clear();
                    self.metrics.circuit_breaker_state.set(2.0);
                    self.metrics.circuit_breaker_trips.inc();
                }
            }
        }
    }
}
