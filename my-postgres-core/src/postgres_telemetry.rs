use std::{sync::Arc, time::Duration};

use my_logger::LogEventCtx;
#[cfg(feature = "with-logs-and-telemetry")]
use my_telemetry::{EventNumbers, MyTelemetryContext};
use rust_extensions::date_time::DateTimeAsMicroseconds;

#[derive(Clone)]
pub struct RequestContext {
    #[cfg(feature = "with-logs-and-telemetry")]
    pub telemetry_context: Option<MyTelemetryContext>,
    pub started: DateTimeAsMicroseconds,
    pub process_name: Arc<String>,
    pub sql_request_time_out: Duration,
    pub is_debug: bool,
    /// The numbers of the next event written - taken as the operation starts, or as a retry
    /// does ([`Self::renumber`]). A trace is ordered by them, not by `started`: the clocks of
    /// the services of a process differ.
    #[cfg(feature = "with-logs-and-telemetry")]
    event_numbers: EventNumbers,
}

impl RequestContext {
    pub fn new(
        sql_request_time_out: Duration,
        process_name: String,
        is_debug: bool,
        #[cfg(feature = "with-logs-and-telemetry")] telemetry_context: Option<&MyTelemetryContext>,
    ) -> Self {
        Self {
            sql_request_time_out,
            #[cfg(feature = "with-logs-and-telemetry")]
            event_numbers: take_event_numbers(telemetry_context),
            #[cfg(feature = "with-logs-and-telemetry")]
            telemetry_context: telemetry_context.cloned(),
            started: DateTimeAsMicroseconds::now(),
            process_name: Arc::new(process_name),
            is_debug,
        }
    }

    /// The next event written is one of its own - a retry: it takes new numbers now, as it
    /// starts. `started` stays - the timeout counts from the start of the operation.
    pub fn renumber(&mut self) {
        #[cfg(feature = "with-logs-and-telemetry")]
        {
            self.event_numbers = take_event_numbers(self.telemetry_context.as_ref());
        }
    }

    #[cfg(feature = "with-logs-and-telemetry")]
    pub async fn write_success(
        &self,
        ok_message: String,
        tags: Option<Vec<my_telemetry::TelemetryEventTag>>,
    ) {
        if !my_telemetry::TELEMETRY_INTERFACE.is_telemetry_set_up() {
            return;
        }

        if let Some(ctx) = self.telemetry_context.as_ref() {
            my_telemetry::TELEMETRY_INTERFACE.write_success_with_numbers(
                ctx,
                self.started,
                self.process_name.to_string(),
                ok_message,
                tags,
                self.event_numbers.clone(),
            );
        }
    }

    pub async fn write_fail(
        &self,
        fail_message: String,
        sql: Option<&str>,
        #[cfg(feature = "with-logs-and-telemetry")] tags: Option<
            Vec<my_telemetry::TelemetryEventTag>,
        >,
    ) {
        #[cfg(feature = "with-logs-and-telemetry")]
        if my_telemetry::TELEMETRY_INTERFACE.is_telemetry_set_up() {
            if let Some(ctx) = self.telemetry_context.as_ref() {
                my_telemetry::TELEMETRY_INTERFACE.write_fail_with_numbers(
                    ctx,
                    self.started,
                    self.process_name.to_string(),
                    fail_message.to_string(),
                    tags,
                    self.event_numbers.clone(),
                );
            }
        }

        let ctx = if let Some(sql) = sql {
            LogEventCtx::new().add("sql", sql)
        } else {
            LogEventCtx::new()
        };
        my_logger::LOGGER.write_error(self.process_name.to_string(), fail_message, ctx);
    }
}

#[cfg(feature = "with-logs-and-telemetry")]
fn take_event_numbers(telemetry_context: Option<&MyTelemetryContext>) -> EventNumbers {
    match telemetry_context {
        Some(ctx) => ctx.take_event_numbers(),
        None => EventNumbers::default(),
    }
}

/// For the tests which read the telemetry written
#[cfg(all(test, feature = "with-logs-and-telemetry"))]
pub(crate) mod test_telemetry {
    use std::sync::atomic::Ordering;

    use futures_util::{Stream, StreamExt};
    use my_telemetry::{MyTelemetryContext, TELEMETRY_INTERFACE};
    use rust_extensions::date_time::DateTimeAsMicroseconds;

    use crate::DbRow;

    /// The telemetry is one per process, and reading it takes all of it: the tests which read
    /// it go one at a time
    static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Telemetry on, nothing written yet - until the guard is dropped
    pub async fn start() -> tokio::sync::MutexGuard<'static, ()> {
        let guard = ONE_AT_A_TIME.lock().await;
        TELEMETRY_INTERFACE
            .writer_is_set
            .store(true, Ordering::Relaxed);
        TELEMETRY_INTERFACE.telemetry_collector.lock().clear_events();
        guard
    }

    /// An event of the process which is not ours - the consumer's: numbered as it is written
    pub fn write_other_event(telemetry: &MyTelemetryContext, data: &str) {
        TELEMETRY_INTERFACE.write_success(
            telemetry,
            DateTimeAsMicroseconds::now(),
            data.to_string(),
            "ok".to_string(),
            None,
        );
    }

    /// The number and the data of each event of the process, in the order written
    pub fn written(process_id: i64) -> Vec<(u64, String)> {
        TELEMETRY_INTERFACE
            .telemetry_collector
            .lock()
            .get_events()
            .unwrap_or_default()
            .into_iter()
            .filter(|event| event.process_id == process_id)
            .map(|event| (event.no, event.data))
            .collect()
    }

    /// The rows of a stream which is read until `end` - no rows: a row is not made without a
    /// database
    pub fn rows_until(
        end: tokio::sync::oneshot::Receiver<()>,
    ) -> impl Stream<Item = Result<DbRow, tokio_postgres::Error>> + Send + 'static {
        futures_util::stream::once(async move {
            let _ = end.await;
        })
        .filter_map(|_| async { None })
    }
}

#[cfg(all(test, feature = "with-logs-and-telemetry"))]
mod tests {
    use std::time::Duration;

    use my_telemetry::MyTelemetryContext;

    use super::test_telemetry::*;
    use super::RequestContext;

    fn request_context(telemetry: &MyTelemetryContext, process_name: &str) -> RequestContext {
        RequestContext::new(
            Duration::from_secs(5),
            process_name.to_string(),
            false,
            Some(telemetry),
        )
    }

    #[tokio::test]
    async fn an_operation_is_numbered_as_it_starts() {
        const PROCESS: i64 = 1_700_000_000_000_301;
        let _telemetry_on = start().await;
        let telemetry = MyTelemetryContext::Single(PROCESS);

        let ctx = request_context(&telemetry, "operation");
        write_other_event(&telemetry, "other");
        ctx.write_success("ok".to_string(), None).await;

        assert_eq!(
            vec![(2, "other".to_string()), (1, "operation".to_string())],
            written(PROCESS)
        );
    }

    #[tokio::test]
    async fn each_attempt_is_numbered_as_it_starts() {
        const PROCESS: i64 = 1_700_000_000_000_302;
        let _telemetry_on = start().await;
        let telemetry = MyTelemetryContext::Single(PROCESS);

        let mut ctx = request_context(&telemetry, "attempt");
        let started = ctx.started;

        ctx.write_fail("first failed".to_string(), None, None).await;

        ctx.renumber();
        write_other_event(&telemetry, "other");
        ctx.write_fail("second failed".to_string(), None, None).await;

        ctx.renumber();
        ctx.write_success("third ok".to_string(), None).await;

        assert_eq!(
            vec![
                (1, "attempt".to_string()),
                (3, "other".to_string()),
                (2, "attempt".to_string()),
                (4, "attempt".to_string()),
            ],
            written(PROCESS)
        );

        // The timeout of the attempts counts from the start of the operation
        assert_eq!(started.unix_microseconds, ctx.started.unix_microseconds);
    }
}
