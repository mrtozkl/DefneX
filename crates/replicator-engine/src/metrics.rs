use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MetricKey {
    pipeline_id: String,
    source: String,
    target: String,
}

/// Lock-free atomic metrics for a single replication pipeline / job.
#[derive(Debug, Default)]
pub struct PipelineMetrics {
    pub up: AtomicU64,
    pub batches_committed: AtomicU64,
    pub events_applied: AtomicU64,
    pub upserts: AtomicU64,
    pub deletes: AtomicU64,
    pub batch_errors: AtomicU64,
    pub dlq_records: AtomicU64,
    pub last_batch_duration_ns: AtomicU64,
    pub batch_duration_sum_ns: AtomicU64,
    pub batch_duration_count: AtomicU64,
    pub applied_bytes: AtomicU64,
    pub retries: AtomicU64,
    queue_depth: AtomicU64,
    queue_capacity: AtomicU64,
    checkpoint_ms: AtomicU64,
    last_write_us: AtomicU64,
    // Zero denotes an unknown event time. Store a real zero delay as 1.
    lag_plus_one_us: AtomicU64,
    writing_since_ms: AtomicU64,
    // Indexed by endpoint (source, target) and outcome (success, failure).
    password_refresh: [[AtomicU64; 2]; 2],
}

impl PipelineMetrics {
    pub fn set_up(&self, running: bool) {
        self.up.store(u64::from(running), Ordering::Relaxed);
        if !running {
            self.sample_queue(0, 0);
            self.writing_since_ms.store(0, Ordering::Relaxed);
        }
    }

    pub(crate) fn begin_run(&self) {
        self.set_up(false);
        self.checkpoint_ms.store(0, Ordering::Relaxed);
        self.last_write_us.store(0, Ordering::Relaxed);
        self.lag_plus_one_us.store(0, Ordering::Relaxed);
    }

    pub(crate) fn sample_queue(&self, len: usize, capacity: usize) {
        self.queue_depth.store(len as u64, Ordering::Relaxed);
        self.queue_capacity
            .store(capacity as u64, Ordering::Relaxed);
    }

    pub(crate) fn checkpoint(&self, timestamp_ms: i64) {
        self.checkpoint_ms
            .store(timestamp_ms.max(0) as u64, Ordering::Relaxed);
    }

    pub(crate) fn writing(&self, active: bool) {
        self.writing_since_ms.store(
            if active {
                chrono::Utc::now().timestamp_millis() as u64
            } else {
                0
            },
            Ordering::Relaxed,
        );
    }

    pub(crate) fn record_write(&self, bytes: u64, oldest_us: Option<i64>) {
        let now = chrono::Utc::now().timestamp_micros();
        self.applied_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.last_write_us.store(now as u64, Ordering::Relaxed);
        let lag = oldest_us
            .filter(|&t| t > 0 && t <= now)
            .map_or(0, |t| (now - t) as u64 + 1);
        self.lag_plus_one_us.store(lag, Ordering::Relaxed);
    }

    pub(crate) fn record_retry(&self) {
        self.retries.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_batch_success(
        &self,
        events: u64,
        upserts: u64,
        deletes: u64,
        duration: Duration,
    ) {
        let ns = duration.as_nanos().min(u64::MAX as u128) as u64;
        self.batches_committed.fetch_add(1, Ordering::Relaxed);
        self.events_applied.fetch_add(events, Ordering::Relaxed);
        self.upserts.fetch_add(upserts, Ordering::Relaxed);
        self.deletes.fetch_add(deletes, Ordering::Relaxed);
        self.last_batch_duration_ns.store(ns, Ordering::Relaxed);
        self.batch_duration_sum_ns.fetch_add(ns, Ordering::Relaxed);
        self.batch_duration_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_password_refresh(&self, source: bool, success: bool) {
        self.password_refresh[usize::from(!source)][usize::from(!success)]
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_batch_error(&self) {
        self.batch_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_dlq(&self, count: u64) {
        self.dlq_records.fetch_add(count, Ordering::Relaxed);
    }
}

/// Shared Prometheus metrics registry across one or more replication jobs in a process.
#[derive(Debug, Default)]
pub struct MetricsRegistry {
    pipelines: RwLock<BTreeMap<MetricKey, Arc<PipelineMetrics>>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &self,
        pipeline_id: impl Into<String>,
        source: impl Into<String>,
        target: impl Into<String>,
    ) -> Arc<PipelineMetrics> {
        let key = MetricKey {
            pipeline_id: pipeline_id.into(),
            source: source.into(),
            target: target.into(),
        };
        let mut guard = self
            .pipelines
            .write()
            .expect("metrics registry lock poisoned");
        Arc::clone(
            guard
                .entry(key)
                .or_insert_with(|| Arc::new(PipelineMetrics::default())),
        )
    }

    /// Worker readiness requires at least one pipeline currently reporting up.
    pub fn any_up(&self) -> bool {
        self.pipelines.read().is_ok_and(|pipelines| {
            pipelines
                .values()
                .any(|metrics| metrics.up.load(Ordering::Relaxed) == 1)
        })
    }

    /// Render all registered pipeline metrics in Prometheus text exposition format (v0.0.4).
    pub fn render_prometheus(&self) -> String {
        let guard = self
            .pipelines
            .read()
            .expect("metrics registry lock poisoned");
        let mut out = String::new();
        let now = chrono::Utc::now().timestamp_millis() as u64;
        for (name, kind, help, select) in FLOW {
            out.push_str(&format!(
                "# HELP defnex_{name} {help}\n# TYPE defnex_{name} {kind}\n"
            ));
            for (k, m) in guard.iter() {
                if let Some(value) = select(m, now) {
                    out.push_str(&format!(
                        "defnex_{name}{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {value}\n",
                        escape_label(&k.pipeline_id),
                        escape_label(&k.source),
                        escape_label(&k.target)
                    ));
                }
            }
        }

        out.push_str("# HELP defnex_pipeline_up Whether the replication pipeline is currently running (1 = up, 0 = stopped).\n");
        out.push_str("# TYPE defnex_pipeline_up gauge\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_pipeline_up{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.up.load(Ordering::Relaxed)
            ));
        }

        out.push_str(
            "# HELP defnex_batches_committed_total Total number of committed mini-batches.\n",
        );
        out.push_str("# TYPE defnex_batches_committed_total counter\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_batches_committed_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.batches_committed.load(Ordering::Relaxed)
            ));
        }

        out.push_str("# HELP defnex_events_applied_total Total number of CDC events applied.\n");
        out.push_str("# TYPE defnex_events_applied_total counter\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_events_applied_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.events_applied.load(Ordering::Relaxed)
            ));
        }

        out.push_str(
            "# HELP defnex_upserts_total Total number of insert/update operations applied.\n",
        );
        out.push_str("# TYPE defnex_upserts_total counter\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_upserts_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.upserts.load(Ordering::Relaxed)
            ));
        }

        out.push_str("# HELP defnex_deletes_total Total number of delete operations applied.\n");
        out.push_str("# TYPE defnex_deletes_total counter\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_deletes_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.deletes.load(Ordering::Relaxed)
            ));
        }

        out.push_str(
            "# HELP defnex_batch_errors_total Total number of failed mini-batch commit attempts.\n",
        );
        out.push_str("# TYPE defnex_batch_errors_total counter\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_batch_errors_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.batch_errors.load(Ordering::Relaxed)
            ));
        }

        out.push_str("# HELP defnex_dlq_records_total Total number of records routed to the Dead Letter Queue.\n");
        out.push_str("# TYPE defnex_dlq_records_total counter\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_dlq_records_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.dlq_records.load(Ordering::Relaxed)
            ));
        }

        out.push_str("# HELP defnex_last_batch_duration_seconds Duration of the most recently committed mini-batch in seconds.\n");
        out.push_str("# TYPE defnex_last_batch_duration_seconds gauge\n");
        for (k, m) in guard.iter() {
            let secs = m.last_batch_duration_ns.load(Ordering::Relaxed) as f64 / 1_000_000_000.0;
            out.push_str(&format!(
                "defnex_last_batch_duration_seconds{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {:.9}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                secs
            ));
        }

        out.push_str("# HELP defnex_batch_duration_seconds_sum Cumulative mini-batch commit duration in seconds.\n");
        out.push_str("# TYPE defnex_batch_duration_seconds_sum counter\n");
        for (k, m) in guard.iter() {
            let secs = m.batch_duration_sum_ns.load(Ordering::Relaxed) as f64 / 1_000_000_000.0;
            out.push_str(&format!(
                "defnex_batch_duration_seconds_sum{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {:.9}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                secs
            ));
        }

        out.push_str(
            "# HELP defnex_batch_duration_seconds_count Total count of timed mini-batch commits.\n",
        );
        out.push_str("# TYPE defnex_batch_duration_seconds_count counter\n");
        for (k, m) in guard.iter() {
            out.push_str(&format!(
                "defnex_batch_duration_seconds_count{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\"}} {}\n",
                escape_label(&k.pipeline_id),
                escape_label(&k.source),
                escape_label(&k.target),
                m.batch_duration_count.load(Ordering::Relaxed)
            ));
        }

        out.push_str("# HELP defnex_password_refresh_total Connector credential replacements and failed refreshes.\n");
        out.push_str("# TYPE defnex_password_refresh_total counter\n");
        out.push_str("# HELP defnex_pg_password_refresh_total PostgreSQL password replacements and failed refreshes.\n");
        out.push_str("# TYPE defnex_pg_password_refresh_total counter\n");
        for (k, m) in guard.iter() {
            for (i, side) in ["source", "target"].iter().enumerate() {
                let engine = if i == 0 { &k.source } else { &k.target };
                for (j, result) in ["success", "failure"].iter().enumerate() {
                    out.push_str(&format!(
                        "defnex_password_refresh_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\",side=\"{side}\",result=\"{result}\"}} {}\n",
                        escape_label(&k.pipeline_id), escape_label(&k.source), escape_label(&k.target),
                        m.password_refresh[i][j].load(Ordering::Relaxed)
                    ));
                    if engine != "postgres" {
                        continue;
                    }
                    out.push_str(&format!(
                        "defnex_pg_password_refresh_total{{pipeline_id=\"{}\",source=\"{}\",target=\"{}\",side=\"{side}\",result=\"{result}\"}} {}\n",
                        escape_label(&k.pipeline_id), escape_label(&k.source), escape_label(&k.target),
                        m.password_refresh[i][j].load(Ordering::Relaxed)
                    ));
                }
            }
        }
        out
    }
}

fn read(v: &AtomicU64) -> u64 {
    v.load(Ordering::Relaxed)
}

type Sample = (
    &'static str,
    &'static str,
    &'static str,
    fn(&PipelineMetrics, u64) -> Option<f64>,
);

// Omit time samples until observed. This keeps absent timestamps out of SLA math.
const FLOW: &[Sample] = &[
    (
        "applied_bytes_total",
        "counter",
        "Estimated event bytes accepted by the target.",
        |m, _| Some(read(&m.applied_bytes) as f64),
    ),
    (
        "retries_total",
        "counter",
        "Additional attempts started by the pipeline write retry policy.",
        |m, _| Some(read(&m.retries) as f64),
    ),
    (
        "queue_depth",
        "gauge",
        "Buffered source items (rows or whole transactions).",
        |m, _| Some(read(&m.queue_depth) as f64),
    ),
    (
        "queue_capacity",
        "gauge",
        "Capacity of the active source channel in items.",
        |m, _| Some(read(&m.queue_capacity) as f64),
    ),
    (
        "queue_fill_ratio",
        "gauge",
        "Fraction of source channel capacity buffered.",
        |m, _| {
            let cap = read(&m.queue_capacity);
            Some(read(&m.queue_depth).min(cap) as f64 / cap.max(1) as f64)
        },
    ),
    (
        "checkpoint_timestamp_seconds",
        "gauge",
        "Timestamp of the most recent durable checkpoint.",
        |m, _| {
            let t = read(&m.checkpoint_ms);
            (t > 0).then_some(t as f64 / 1000.)
        },
    ),
    (
        "checkpoint_age_seconds",
        "gauge",
        "Elapsed time since the most recent durable checkpoint.",
        |m, now| {
            let t = read(&m.checkpoint_ms);
            (t > 0).then_some(now.saturating_sub(t) as f64 / 1000.)
        },
    ),
    (
        "last_write_timestamp_seconds",
        "gauge",
        "Unix time of the latest successful target write in this run.",
        |m, _| {
            let t = read(&m.last_write_us);
            (t > 0).then_some(t as f64 / 1e6)
        },
    ),
    (
        "replication_lag_seconds",
        "gauge",
        "Age of the oldest timestamped event at the last target write.",
        |m, _| {
            read(&m.lag_plus_one_us)
                .checked_sub(1)
                .map(|v| v as f64 / 1e6)
        },
    ),
    (
        "write_in_progress_seconds",
        "gauge",
        "Elapsed time in the current apply including retry backoff, zero when idle.",
        |m, now| {
            let t = read(&m.writing_since_ms);
            Some(if t == 0 {
                0.0
            } else {
                now.saturating_sub(t) as f64 / 1000.
            })
        },
    ),
];

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_samples_distinguish_missing_values_from_zero_and_reset_on_restart() {
        let reg = MetricsRegistry::new();
        let m = reg.register("sales", "postgres", "postgres");
        let sample = |name: &str| {
            reg.render_prometheus()
                .lines()
                .find(|line| line.starts_with(&format!("defnex_{name}{{")))
                .map(|line| {
                    line.split_whitespace()
                        .last()
                        .unwrap()
                        .parse::<f64>()
                        .unwrap()
                })
        };
        assert_eq!(sample("checkpoint_age_seconds"), None);
        assert_eq!(sample("last_write_timestamp_seconds"), None);
        m.checkpoint(chrono::Utc::now().timestamp_millis() - 20_000);
        m.record_write(40, Some(chrono::Utc::now().timestamp_micros() - 5_000_000));
        m.sample_queue(3, 4);
        assert!(sample("checkpoint_age_seconds").unwrap() >= 20.);
        assert!(sample("replication_lag_seconds").unwrap() >= 5.);
        assert_eq!(sample("queue_fill_ratio"), Some(0.75));
        for t in [None, Some(0), Some(i64::MAX)] {
            m.record_write(2, t);
            assert_eq!(sample("replication_lag_seconds"), None);
        }
        m.begin_run();
        assert_eq!(sample("last_write_timestamp_seconds"), None);
        assert_eq!(sample("queue_depth"), Some(0.));
        assert_eq!(sample("applied_bytes_total"), Some(46.));
    }

    #[test]
    fn readiness_tracks_running_pipelines() {
        let reg = MetricsRegistry::new();
        assert!(!reg.any_up());
        let orders = reg.register("orders", "oracle", "postgres");
        let users = reg.register("users", "postgres", "kafka");
        assert!(!reg.any_up());

        users.set_up(true);
        assert!(reg.any_up());
        orders.set_up(true);
        users.set_up(false);
        assert!(reg.any_up());
        orders.set_up(false);
        assert!(!reg.any_up());
    }

    #[test]
    fn prometheus_render_includes_all_metrics_and_labels() {
        let reg = MetricsRegistry::new();
        let m = reg.register("job-orders", "oracle", "postgres");
        m.set_up(true);
        m.record_batch_success(500, 450, 50, Duration::from_millis(12));

        let text = reg.render_prometheus();
        assert!(text.contains("defnex_pipeline_up{pipeline_id=\"job-orders\",source=\"oracle\",target=\"postgres\"} 1"));
        assert!(text.contains("defnex_batches_committed_total{pipeline_id=\"job-orders\",source=\"oracle\",target=\"postgres\"} 1"));
        assert!(text.contains("defnex_events_applied_total{pipeline_id=\"job-orders\",source=\"oracle\",target=\"postgres\"} 500"));
        assert!(text.contains("defnex_upserts_total{pipeline_id=\"job-orders\",source=\"oracle\",target=\"postgres\"} 450"));
        assert!(text.contains("defnex_deletes_total{pipeline_id=\"job-orders\",source=\"oracle\",target=\"postgres\"} 50"));
    }
}
