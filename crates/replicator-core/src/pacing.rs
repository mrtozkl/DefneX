//! One shared event budget per runner, including concurrent snapshot workers.
//! Charge once per delivery, before writing, with no credit accumulated while idle.
use std::time::Duration;
use tokio::{
    sync::Mutex,
    time::{sleep_until, Instant},
};

pub struct EventPacer {
    limit: u32,
    next: Mutex<Instant>,
}

impl EventPacer {
    pub fn new(limit: u32) -> Self {
        Self {
            limit,
            next: Mutex::new(Instant::now()),
        }
    }
    pub async fn wait(&self, count: u64) {
        if self.limit == 0 || count == 0 {
            return;
        }
        let duration = Duration::from_secs_f64(count as f64 / f64::from(self.limit));
        let deadline = {
            let mut next = self.next.lock().await;
            *next = (*next).max(Instant::now()) + duration;
            *next
        };
        sleep_until(deadline).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn workers_share_the_same_rate() {
        let start = Instant::now();
        let p = EventPacer::new(100);
        tokio::join!(p.wait(6), p.wait(4));
        assert!(start.elapsed() >= Duration::from_millis(99));
        tokio::time::timeout(Duration::from_millis(30), EventPacer::new(0).wait(100000))
            .await
            .unwrap();
    }
}
