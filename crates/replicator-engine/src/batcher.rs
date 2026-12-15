use replicator_core::{CdcEvent, ReplicationBatch, SourcePosition};

/// Reusable mini-batch accumulator triggering flushes on event count or byte estimate.
#[derive(Debug)]
pub struct BatchAccumulator {
    batch_size: usize,
    max_batch_bytes: usize,
    buffer: Vec<CdcEvent>,
    byte_size_estimate: usize,
    high_watermark: Option<SourcePosition>,
    next_batch_seq: u64,
}

impl BatchAccumulator {
    /// Creates a new `BatchAccumulator` with pre-allocated capacity for `batch_size` events.
    pub fn new(
        batch_size: usize,
        max_batch_bytes: usize,
        initial_watermark: Option<SourcePosition>,
    ) -> Self {
        let effective_batch_size = batch_size.max(1);
        let effective_max_bytes = max_batch_bytes.max(1);
        Self {
            batch_size: effective_batch_size,
            max_batch_bytes: effective_max_bytes,
            buffer: Vec::with_capacity(effective_batch_size),
            byte_size_estimate: 0,
            high_watermark: initial_watermark,
            next_batch_seq: 1,
        }
    }

    /// Configures the starting sequence number assigned to the next flushed batch.
    pub fn with_start_batch_seq(mut self, start_batch_seq: u64) -> Self {
        self.next_batch_seq = start_batch_seq;
        self
    }

    /// Pushes an event into the mini-batch and flushes immediately if `batch_size`
    /// or `max_batch_bytes` is reached.
    pub fn push(&mut self, event: CdcEvent) -> Option<ReplicationBatch> {
        let ev_bytes = if event.approx_bytes > 0 {
            event.approx_bytes
        } else {
            event.compute_approx_bytes()
        };

        match &mut self.high_watermark {
            Some(wm) => {
                if let Err(err) = wm.merge_watermark(&event.position) {
                    tracing::warn!(
                        error = %err,
                        "watermark merge failed across mismatched SourcePosition variants; updating to latest position"
                    );
                    *wm = event.position.clone();
                }
            }
            None => {
                self.high_watermark = Some(event.position.clone());
            }
        }

        self.byte_size_estimate = self.byte_size_estimate.saturating_add(ev_bytes);
        self.buffer.push(event);

        if self.buffer.len() >= self.batch_size || self.byte_size_estimate >= self.max_batch_bytes
        {
            self.flush()
        } else {
            None
        }
    }

    /// Flushes all currently buffered events as a `ReplicationBatch`, returning `None` if empty.
    pub fn flush(&mut self) -> Option<ReplicationBatch> {
        if self.buffer.is_empty() {
            return None;
        }

        let events = std::mem::replace(&mut self.buffer, Vec::with_capacity(self.batch_size));
        let byte_size_estimate = self.byte_size_estimate;
        self.byte_size_estimate = 0;

        let batch_seq = self.next_batch_seq;
        self.next_batch_seq = self.next_batch_seq.saturating_add(1);

        let high_watermark = self
            .high_watermark
            .clone()
            .expect("non-empty batch must have a high_watermark");

        Some(ReplicationBatch {
            batch_seq,
            events,
            high_watermark,
            byte_size_estimate,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    pub fn byte_size_estimate(&self) -> usize {
        self.byte_size_estimate
    }

    pub fn high_watermark(&self) -> Option<&SourcePosition> {
        self.high_watermark.as_ref()
    }
}
