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
}

impl PipelineMetrics {
    pub fn set_up(&self, running: bool) {
        self.up.store(u64::from(running), Ordering::Relaxed);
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
        let mut guard = self.pipelines.write().expect("metrics registry lock poisoned");
        Arc::clone(
            guard
                .entry(key)
                .or_insert_with(|| Arc::new(PipelineMetrics::default())),
        )
    }

    /// Render all registered pipeline metrics in Prometheus text exposition format (v0.0.4).
    pub fn render_prometheus(&self) -> String {
        let guard = self.pipelines.read().expect("metrics registry lock poisoned");
        let mut out = String::new();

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

        out.push_str("# HELP defnex_batches_committed_total Total number of committed mini-batches.\n");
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

        out.push_str("# HELP defnex_upserts_total Total number of insert/update operations applied.\n");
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

        out.push_str("# HELP defnex_batch_errors_total Total number of failed mini-batch commit attempts.\n");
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

        out.push_str("# HELP defnex_batch_duration_seconds_count Total count of timed mini-batch commits.\n");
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

        out
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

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
