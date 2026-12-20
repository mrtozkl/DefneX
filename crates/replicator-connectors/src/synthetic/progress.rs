use super::*;
use tokio::sync::watch;
#[derive(Clone, Serialize)]
pub struct Status {
    pub phase: &'static str,
    pub completed: usize,
    pub paused: bool,
    pub cancelled: bool,
}
#[derive(Clone)]
pub struct Progress(watch::Sender<Status>, bool);
impl Default for Progress {
    fn default() -> Self {
        Self(
            watch::channel(Status {
                phase: "queued",
                completed: 0,
                paused: false,
                cancelled: false,
            })
            .0,
            false,
        )
    }
}
impl Progress {
    pub fn background() -> Self {
        Self(Self::default().0, true)
    }
    pub(super) fn retained(&self) -> bool {
        self.1
    }
    pub fn status(&self) -> Status {
        self.0.borrow().clone()
    }
    pub fn command(&self, action: &str) -> bool {
        self.0.send_if_modified(|s| {
            if s.cancelled || s.phase == "committing" {
                return false;
            }
            match action {
                "pause" if !s.paused => s.paused = true,
                "resume" if s.paused => s.paused = false,
                "cancel" => {
                    s.cancelled = true;
                    s.paused = false;
                }
                _ => return false,
            }
            true
        })
    }
    pub(super) async fn checkpoint(&self, phase: &'static str, completed: usize) -> Result<()> {
        let mut rx = self.0.subscribe();
        loop {
            let mut paused = false;
            let mut cancelled = false;
            self.0.send_if_modified(|s| {
                let previous = (s.phase, s.completed);
                s.completed = completed;
                paused = s.paused;
                cancelled = s.cancelled;
                s.phase = if paused { "paused" } else { phase };
                previous != (s.phase, s.completed)
            });
            if cancelled {
                return Err(invalid("Generation cancelled."));
            }
            if !paused {
                return Ok(());
            }
            rx.changed()
                .await
                .map_err(|_| invalid("Job control lost."))?;
        }
    }
}
