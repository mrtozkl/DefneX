use std::future::Future;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::config::EngineConfig;
use crate::error::{ReplicatorError, Result};

/// Exponential backoff policy for retrying `ErrorKind::Transient` failures.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub backoff_factor: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 5,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(10_000),
            backoff_factor: 2.0,
        }
    }
}

impl RetryPolicy {
    pub fn from_engine_config(cfg: &EngineConfig) -> Self {
        Self {
            max_retries: cfg.max_retries,
            initial_delay: Duration::from_millis(cfg.retry_initial_ms),
            max_delay: Duration::from_millis(cfg.retry_max_ms),
            backoff_factor: 2.0,
        }
    }

    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        if self.initial_delay.is_zero() || self.max_delay.is_zero() {
            return Duration::ZERO;
        }
        let mult = self.backoff_factor.powi(attempt.min(30) as i32);
        let scaled = self.initial_delay.as_secs_f64() * mult;
        let capped = scaled.min(self.max_delay.as_secs_f64());
        Duration::from_secs_f64(capped.max(0.0))
    }
}

/// Retries an async operation while it fails with `ErrorKind::Transient`.
pub async fn retry_async<F, Fut, T>(
    policy: &RetryPolicy,
    cancel: Option<&CancellationToken>,
    mut operation: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut attempt: u32 = 0;
    loop {
        if let Some(tok) = cancel {
            if tok.is_cancelled() {
                return Err(ReplicatorError::cancelled(
                    "operation cancelled before attempt",
                ));
            }
        }

        match operation().await {
            Ok(val) => return Ok(val),
            Err(err) if err.is_transient() && attempt < policy.max_retries => {
                let delay = policy.delay_for_attempt(attempt);
                tracing::warn!(
                    attempt = attempt + 1,
                    max_retries = policy.max_retries,
                    delay_ms = delay.as_millis() as u64,
                    error = %err,
                    "transient error; scheduling retry"
                );
                attempt += 1;
                if !delay.is_zero() {
                    if let Some(tok) = cancel {
                        tokio::select! {
                            _ = tok.cancelled() => {
                                return Err(ReplicatorError::cancelled("operation cancelled during retry backoff"));
                            }
                            _ = tokio::time::sleep(delay) => {}
                        }
                    } else {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
            Err(err) => return Err(err),
        }
    }
}
