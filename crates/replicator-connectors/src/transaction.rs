//! Delivery of already decoded complete source commits. Ordinary row mode retains
//! its own bounded channel, without any extra forwarding task.
use replicator_core::{
    CdcEvent, NoopAckHandle, ReplicatorError, Result, SourcePosition, SourceStream,
    SourceTransaction,
};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) enum Output {
    Rows(mpsc::Sender<Result<CdcEvent>>),
    Commits(mpsc::Sender<Result<SourceTransaction>>, usize),
}

impl Output {
    pub fn rows(capacity: usize) -> (Self, SourceStream) {
        let (send, events) = mpsc::channel(capacity.max(1));
        (
            Self::Rows(send),
            SourceStream {
                events,
                ack: Arc::new(NoopAckHandle),
            },
        )
    }
    pub fn commits(max: usize) -> (Self, SourceStream<SourceTransaction>) {
        let (send, events) = mpsc::channel(1);
        (
            Self::Commits(send, max),
            SourceStream {
                events,
                ack: Arc::new(NoopAckHandle),
            },
        )
    }

    pub fn strict(&self) -> bool {
        matches!(self, Self::Commits(..))
    }
    pub async fn closed(&self) {
        match self {
            Self::Rows(tx) => tx.closed().await,
            Self::Commits(tx, _) => tx.closed().await,
        }
    }
    pub async fn fail(&self, error: ReplicatorError) {
        match self {
            Self::Rows(tx) => {
                let _ = tx.send(Err(error)).await;
            }
            Self::Commits(tx, _) => {
                let _ = tx.send(Err(error)).await;
            }
        }
    }

    pub async fn send(&self, events: Vec<CdcEvent>, cursor: &mut Option<SourcePosition>) -> bool {
        if events.is_empty() {
            return true;
        }
        match self {
            Self::Rows(tx) => {
                for event in events {
                    if let Some(c) = cursor.as_mut() {
                        let _ = c.merge_watermark(&event.position);
                    } else {
                        *cursor = Some(event.position.clone());
                    }
                    if tx.send(Ok(event)).await.is_err() {
                        return false;
                    }
                }
            }
            Self::Commits(tx, max) => {
                let bytes = events
                    .iter()
                    .fold(0usize, |n, e| n.saturating_add(e.compute_approx_bytes()));
                if bytes > *max {
                    self.fail(ReplicatorError::fatal(
                        "transaction exceeds engine.max_batch_bytes",
                    ))
                    .await;
                    return false;
                }
                *cursor = events.last().map(|e| e.position.clone());
                if tx
                    .send(Ok(SourceTransaction::Memory(events, Vec::new())))
                    .await
                    .is_err()
                {
                    return false;
                }
            }
        }
        true
    }
}
