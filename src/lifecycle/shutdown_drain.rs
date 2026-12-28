use lambda_extension::{LambdaTelemetry, LambdaTelemetryRecord};
use rotel::bounded_channel::BoundedReceiver;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

/// Tracks whether Lambda has delivered the `platform.report` record of the last invocation.
/// The report is the last record Lambda sends for an invocation, so once it has arrived every
/// log line of that invocation has arrived too.
#[derive(Debug, Default)]
pub struct InvocationTracker {
    last_invoke: Option<String>,
    last_report: Option<String>,
}

impl InvocationTracker {
    pub fn invoked(&mut self, request_id: &str) {
        self.last_invoke = Some(request_id.to_string());
    }

    pub fn observe<L>(&mut self, record: &LambdaTelemetryRecord<L>) {
        if let LambdaTelemetryRecord::PlatformReport { request_id, .. } = record {
            self.last_report = Some(request_id.clone());
        }
    }

    pub fn report_pending(&self) -> bool {
        self.last_invoke.is_some() && self.last_invoke != self.last_report
    }
}

/// Waits until the last invocation's report has arrived, or until `max_wait` passes.
/// Returns whether the report arrived.
pub async fn wait_for_last_report<L>(
    tracker: &mut InvocationTracker,
    bus_rx: &mut BoundedReceiver<LambdaTelemetry<L>>,
    max_wait: Duration,
) -> bool {
    let deadline = Instant::now() + max_wait;
    while tracker.report_pending() {
        match timeout_at(deadline, bus_rx.next()).await {
            Ok(Some(evt)) => tracker.observe(&evt.record),
            _ => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use rotel::bounded_channel::bounded;
    use serde_json::Value;

    fn event(json: &str) -> LambdaTelemetry<Value> {
        serde_json::from_str(json).unwrap()
    }

    const REPORT_ABC: &str = r#"{"time":"2022-10-21T14:05:05.766Z","type":"platform.report","record":{"requestId":"abc","status":"success","metrics":{"durationMs":1.0,"billedDurationMs":1,"memorySizeMB":128,"maxMemoryUsedMB":64}}}"#;
    const DONE_ABC: &str = r#"{"time":"2022-10-21T14:05:05.764Z","type":"platform.runtimeDone","record":{"requestId":"abc","status":"success"}}"#;

    #[test]
    fn test_nothing_pending_before_first_invoke() {
        assert!(!InvocationTracker::default().report_pending());
    }

    #[test]
    fn test_pending_until_report_of_last_invoke() {
        let mut tracker = InvocationTracker::default();
        tracker.invoked("abc");
        assert!(tracker.report_pending());

        tracker.observe(&event(DONE_ABC).record);
        assert!(tracker.report_pending());

        tracker.observe(&event(REPORT_ABC).record);
        assert!(!tracker.report_pending());

        tracker.invoked("def");
        assert!(tracker.report_pending());
    }

    #[tokio::test]
    async fn test_wait_returns_when_report_arrives() {
        let (tx, mut rx) = bounded(10);
        let mut tracker = InvocationTracker::default();
        tracker.invoked("abc");

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tx.send(event(DONE_ABC)).await.unwrap();
            tx.send(event(REPORT_ABC)).await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        let start = Instant::now();
        assert!(wait_for_last_report(&mut tracker, &mut rx, Duration::from_secs(5)).await);
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn test_wait_gives_up_at_the_deadline() {
        let (_tx, mut rx) = bounded::<LambdaTelemetry<Value>>(10);
        let mut tracker = InvocationTracker::default();
        tracker.invoked("abc");

        assert!(!wait_for_last_report(&mut tracker, &mut rx, Duration::from_millis(50)).await);
    }

    #[tokio::test]
    async fn test_wait_returns_at_once_when_nothing_pending() {
        let (_tx, mut rx) = bounded::<LambdaTelemetry<Value>>(10);
        let mut tracker = InvocationTracker::default();
        tracker.invoked("abc");
        tracker.observe(&event(REPORT_ABC).record);

        assert!(wait_for_last_report(&mut tracker, &mut rx, Duration::from_secs(5)).await);
    }
}
