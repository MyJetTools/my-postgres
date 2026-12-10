use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    hash::Hash,
    sync::{atomic::AtomicBool, Arc},
};

use tokio_postgres::{Row, RowStream};

use futures_util::{pin_mut, Stream, TryStreamExt};

use crate::{sql_select::SelectEntity, MyPostgresError};

pub struct PostgresReadStream<TEntity: SelectEntity + Send + Sync + 'static> {
    rx: tokio::sync::mpsc::Receiver<Result<TEntity, MyPostgresError>>,
}

impl<TEntity: SelectEntity + Send + Sync + 'static> PostgresReadStream<TEntity> {
    pub fn new(
        sql: String,
        stream: RowStream,
        connected: Arc<AtomicBool>,
        ctx: crate::RequestContext,
    ) -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel(2048);
        let ctx_owned = ctx.to_owned();
        tokio::spawn(start_reading::<TEntity>(
            stream, tx, connected, sql, ctx_owned,
        ));
        Self { rx }
    }

    pub async fn get_next(&mut self) -> Result<Option<TEntity>, MyPostgresError> {
        let result = self.rx.recv().await;

        match result {
            Some(result) => {
                let result = result?;
                Ok(Some(result))
            }
            None => Ok(None),
        }
    }

    pub async fn to_vec<TOut>(
        mut self,
        convert: impl Fn(TEntity) -> TOut,
    ) -> Result<Vec<TOut>, MyPostgresError> {
        let mut result = Vec::new();

        while let Some(item) = self.get_next().await? {
            result.push(convert(item));
        }

        Ok(result)
    }

    pub async fn to_hash_map<TKey: std::cmp::Eq + Hash, TValue>(
        mut self,
        get_key: impl Fn(&TEntity) -> TKey,
        get_value: impl Fn(TEntity) -> TValue,
    ) -> Result<HashMap<TKey, TValue>, MyPostgresError> {
        let mut result = HashMap::new();

        while let Some(item) = self.get_next().await? {
            let key = get_key(&item);
            result.insert(key, get_value(item));
        }

        Ok(result)
    }

    pub async fn to_hash_set<TValue: std::cmp::Eq + Hash>(
        mut self,
        get_value: impl Fn(TEntity) -> TValue,
    ) -> Result<HashSet<TValue>, MyPostgresError> {
        let mut result = HashSet::new();

        while let Some(item) = self.get_next().await? {
            result.insert(get_value(item));
        }

        Ok(result)
    }

    pub async fn to_btree_map<TKey: Ord, TValue>(
        mut self,
        get_key: impl Fn(&TEntity) -> TKey,
        get_value: impl Fn(TEntity) -> TValue,
    ) -> Result<BTreeMap<TKey, TValue>, MyPostgresError> {
        let mut result = BTreeMap::new();

        while let Some(item) = self.get_next().await? {
            let key = get_key(&item);
            result.insert(key, get_value(item));
        }

        Ok(result)
    }

    pub async fn to_btree_set<TValue: std::cmp::Ord>(
        mut self,
        get_value: impl Fn(TEntity) -> TValue,
    ) -> Result<BTreeSet<TValue>, MyPostgresError> {
        let mut result = BTreeSet::new();

        while let Some(item) = self.get_next().await? {
            result.insert(get_value(item));
        }

        Ok(result)
    }
}

/// `stream` - a [`RowStream`]: any stream of rows, for the tests
async fn start_reading<TEntity: SelectEntity + Send + Sync + 'static>(
    stream: impl Stream<Item = Result<Row, tokio_postgres::Error>>,
    sender: tokio::sync::mpsc::Sender<Result<TEntity, MyPostgresError>>,
    connected: Arc<AtomicBool>,
    sql: String,
    ctx: crate::RequestContext,
) {
    #[cfg(feature = "with-logs-and-telemetry")]
    use crate::connection::get_sql_telemetry_tags;

    pin_mut!(stream);

    let mut read_ok_rows = 0;

    loop {
        let next_future = stream.try_next();

        let read_result = tokio::time::timeout(ctx.sql_request_time_out, next_future).await;

        if read_result.is_err() {
            connected.store(false, std::sync::atomic::Ordering::Relaxed);
            sender
                .send(Err(MyPostgresError::TimeOut(ctx.sql_request_time_out)))
                .await
                .unwrap();
            break;
        }

        match read_result.unwrap() {
            Ok(row) => {
                read_ok_rows += 1;
                if row.is_none() {
                    #[cfg(feature = "with-logs-and-telemetry")]
                    ctx.write_success(
                        "Ok reading stream".to_string(),
                        get_sql_telemetry_tags(Some(sql.as_str())),
                    )
                    .await;

                    break;
                }

                let row = row.unwrap();

                let entity = TEntity::from(&row);
                let _ = sender.send(Ok(entity)).await;
            }

            Err(e) => {
                {
                    ctx.write_fail(
                        format!("Pulled {} ok rows before error: {:?}", read_ok_rows, e),
                        Some(sql.as_str()),
                        #[cfg(feature = "with-logs-and-telemetry")]
                        get_sql_telemetry_tags(Some(sql.as_str())),
                    )
                    .await;
                }

                connected.store(false, std::sync::atomic::Ordering::Relaxed);
                sender.send(Err(e.into())).await.unwrap();
                break;
            }
        }
    }
}

#[cfg(all(test, feature = "with-logs-and-telemetry"))]
mod tests {
    use std::{
        sync::{atomic::AtomicBool, Arc},
        time::Duration,
    };

    use my_telemetry::MyTelemetryContext;
    use tokio_postgres::Row;

    use crate::{
        postgres_telemetry::test_telemetry::*, sql::SelectBuilder, sql_select::SelectEntity,
        RequestContext,
    };

    struct NoRows;

    impl SelectEntity for NoRows {
        fn from(_: &Row) -> Self {
            unreachable!("The stream has no rows")
        }

        fn fill_select_fields(_: &mut SelectBuilder) {}

        fn get_order_by_fields() -> Option<&'static str> {
            None
        }

        fn get_group_by_fields() -> Option<&'static str> {
            None
        }
    }

    #[tokio::test]
    async fn the_read_of_a_stream_comes_before_the_events_of_its_consumer() {
        const PROCESS: i64 = 1_700_000_000_000_312;
        let _telemetry_on = start().await;
        let telemetry = MyTelemetryContext::Single(PROCESS);

        let ctx = RequestContext::new(
            Duration::from_secs(5),
            "read stream".to_string(),
            false,
            Some(&telemetry),
        );

        let (end_tx, end_rx) = tokio::sync::oneshot::channel();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(16);
        let reading = tokio::spawn(super::start_reading::<NoRows>(
            rows_until(end_rx),
            sender,
            Arc::new(AtomicBool::new(true)),
            "select 1".to_string(),
            ctx,
        ));

        // The consumer works on the rows while the stream is read
        write_other_event(&telemetry, "consumer");
        write_other_event(&telemetry, "consumer");

        end_tx.send(()).unwrap();
        assert!(receiver.recv().await.is_none());
        reading.await.unwrap();

        assert_eq!(
            vec![
                (2, "consumer".to_string()),
                (3, "consumer".to_string()),
                (1, "read stream".to_string()),
            ],
            written(PROCESS)
        );
    }
}
