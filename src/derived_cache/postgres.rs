use crate::{
    Result,
    database::{
        Checkout,
        config::ConnectionConfig,
        manager::{Manager, Pool},
        sql_error,
    },
    invalid, process,
};
use futures_util::StreamExt;
use postgres_native_tls::MakeTlsConnector;
use std::{
    future::Future,
    pin::pin,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};
use tokio_postgres::{
    Row,
    types::{ToSql, Type},
};

// Older migrators must reject the new manifest envelope, not reinstall
// their smaller publication and child-read functions over a live cache.
const CACHE_LAYOUT: i32 = 5;
const CACHE_VERSION: &str = "SELECT version FROM git_rs_cache.schema_version WHERE singleton";

pub(crate) struct Postgres {
    runtime: Runtime,
    pool: Pool,
    tls: MakeTlsConnector,
}

impl Postgres {
    pub fn from_env(connections: usize) -> Result<Self> {
        let ConnectionConfig { config, tls } = ConnectionConfig::from_env(true)?;
        let manager = Manager::new(config, tls.clone());
        let pool = Pool::builder(manager)
            .max_size(connections)
            .runtime(deadpool_postgres::Runtime::Tokio1)
            .create_timeout(Some(Duration::from_secs(5)))
            .build()?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(2)
            .thread_name("git-rs-cache")
            .enable_all()
            .build()?;
        Ok(Self { runtime, pool, tls })
    }

    fn run_before<T>(&self, deadline: Instant, work: impl Future<Output = Result<T>>) -> Result<T> {
        process::check_operation()?;
        let remaining = if process::Operation::current().is_some() {
            process::remaining()?.min(Duration::from_secs(10))
        } else {
            Duration::from_secs(10)
        };
        let remaining = remaining.min(deadline.saturating_duration_since(Instant::now()));
        self.runtime.block_on(async {
            let mut work = pin!(tokio::time::timeout(remaining, work));
            let mut poll = tokio::time::interval(Duration::from_millis(10));
            loop {
                tokio::select! {
                    biased;
                    _ = poll.tick() => process::check_operation()?,
                    result = &mut work => return result.map_err(|_| invalid("cache PostgreSQL deadline exceeded"))?,
                }
            }
        })
    }

    async fn acquire(&self) -> Result<Checkout> {
        Ok(Checkout(
            Some(
                self.pool
                    .get()
                    .await
                    .map_err(|_| invalid("cache PostgreSQL pool unavailable"))?,
            ),
            self.tls.clone(),
        ))
    }

    /// Only static application SQL reaches this interface. SQL predicates also
    /// bound bytea lengths BEFORE PostgreSQL encodes a row; this checks the full
    /// returned collection. Interrupted streams destroy Checkout, never recycle it.
    pub fn query(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
        rows_limit: usize,
        bytes_limit: usize,
    ) -> Result<Vec<Row>> {
        self.query_before(
            Instant::now() + Duration::from_secs(10),
            sql,
            params,
            rows_limit,
            bytes_limit,
        )
    }

    pub fn query_before(
        &self,
        deadline: Instant,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
        rows_limit: usize,
        bytes_limit: usize,
    ) -> Result<Vec<Row>> {
        self.run_before(deadline, async {
            let connection = self.acquire().await?;
            let mut rows = Vec::new();
            let mut bytes = 0usize;
            {
                let mut stream = pin!(
                    connection
                        .client()
                        .query_raw(sql, params.iter().copied())
                        .await
                        .map_err(sql_error)?
                );
                while let Some(row) = stream.next().await {
                    process::check_operation()?;
                    let row = row.map_err(sql_error)?;
                    for (index, column) in row.columns().iter().enumerate() {
                        bytes = bytes.saturating_add(match *column.type_() {
                            Type::BYTEA => row
                                .try_get::<_, Option<&[u8]>>(index)?
                                .map_or(0, |v| v.len()),
                            Type::TEXT | Type::VARCHAR => row
                                .try_get::<_, Option<&str>>(index)?
                                .map_or(0, |v| v.len()),
                            Type::INT8 | Type::INT4 | Type::BOOL => 8,
                            _ => return Err(invalid("unsupported cache binary result type")),
                        });
                    }
                    if bytes > bytes_limit || rows.len() == rows_limit {
                        return Err(invalid("cache binary result budget exceeded"));
                    }
                    rows.push(row);
                }
            }
            connection
                .client()
                .batch_execute("ROLLBACK; RESET ALL;")
                .await
                .map_err(sql_error)?;
            connection.recycle();
            Ok(rows)
        })
    }

    pub fn check_version(&self) -> Result<()> {
        let rows = self.query(CACHE_VERSION, &[], 1, 24)?;
        if let Some(row) = rows.first()
            && row.try_get::<_, i32>(0)? == CACHE_LAYOUT
        {
            return Ok(());
        }
        Err(invalid("cache schema needs explicit cache-migrate"))
    }

    pub fn migrate(&self, persistent: bool) -> Result<()> {
        // Keep ownership outside the interruptible future. Dropping that future
        // and the last pool/runtime owner together can abort Checkout's spawned
        // cancellation before PostgreSQL sees it, letting blocked DDL commit
        // after the caller has already observed cancellation.
        let deadline = Instant::now() + Duration::from_secs(10);
        let connection = self.run_before(deadline, self.acquire())?;
        let result = self.run_before(deadline, async {
            // Read the version after acquiring the lock. A waiter sees the first
            // installer's committed layout, never a partially installed API.
            connection
                .client()
                .batch_execute(
                    "BEGIN; SELECT pg_advisory_xact_lock(91079170002);
                     SET LOCAL search_path = git_rs_cache, pg_catalog;",
                )
                .await
                .map_err(sql_error)?;
            let exists: bool = connection
                .client()
                .query_one(
                    "SELECT to_regclass('git_rs_cache.schema_version') IS NOT NULL",
                    &[],
                )
                .await
                .map_err(sql_error)?
                .try_get(0)?;
            let version = if exists {
                let row = connection
                    .client()
                    .query_one(CACHE_VERSION, &[])
                    .await
                    .map_err(sql_error)?;
                let stored: i32 = row.try_get(0)?;
                if !(1..=CACHE_LAYOUT).contains(&stored) {
                    return Err(invalid("unsupported cache schema version"));
                }
                stored
            } else {
                0
            };
            // Explicit cache-migrate also refreshes functions on current layouts.
            let scripts = [
                (version == 0, include_str!("../../migrations/cache/schema.sql")),
                (version < 2, include_str!("../../migrations/cache/blame_tables.sql")),
                (version < 3, include_str!("../../migrations/cache/retirement_index.sql")),
                (version < 4, include_str!("../../migrations/cache/payload_encoding.sql")),
                (version < 5, include_str!("../../migrations/cache/manifest_limits.sql")),
                (version < CACHE_LAYOUT || persistent, "ALTER TABLE namespaces ALTER COLUMN max_bytes DROP NOT NULL, ALTER COLUMN max_rows DROP NOT NULL;"),
                (true, include_str!("../../migrations/cache/functions.sql")),
                (version != 0 && version < CACHE_LAYOUT, "ALTER TABLE schema_version DROP CONSTRAINT schema_version_version_check;
                    UPDATE schema_version SET version=5 WHERE singleton;
                    ALTER TABLE schema_version ADD CONSTRAINT schema_version_version_check CHECK (version=5);"),
            ];
            for (needed, sql) in scripts {
                if needed {
                    connection.client().batch_execute(sql).await.map_err(sql_error)?;
                }
            }
            connection
                .client()
                .batch_execute("COMMIT; RESET ALL;")
                .await
                .map_err(sql_error)?;
            Ok(())
        });
        if result.is_ok() {
            connection.recycle();
        } else {
            // Independent bounded cleanup, never an extension of query or DDL
            // authority. Await ROLLBACK so teardown cannot race a blocked COMMIT.
            self.runtime.block_on(async {
                let cancel = connection.client().cancel_token();
                let tls = self.tls.clone();
                let _ = tokio::time::timeout(Duration::from_secs(1), async {
                    cancel.cancel_query(tls).await?;
                    connection.client().batch_execute("ROLLBACK").await
                })
                .await;
                // Checkout's destructor schedules its final cancellation on
                // this runtime; do not drop it after leaving block_on.
                drop(connection);
            });
        }
        result
    }
}
