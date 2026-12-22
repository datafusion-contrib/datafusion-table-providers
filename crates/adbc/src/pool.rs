// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use adbc_core::{Connection, Database};
use arrow::array::RecordBatch;
use async_trait::async_trait;
use r2d2_adbc::AdbcConnectionManager;
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};
use snafu::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;

use crate::conn::AdbcDbConnection;
use datafusion_table_providers_common::sql::db_connection_pool::{
    dbconnection::{DbConnection, SyncDbConnection},
    runtime::run_async_with_tokio,
    DbConnectionPool, JoinPushDown,
};
type Result<T, E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("ADBC Database initialization failed.\n{source}"))]
    AdbcInitializationError { source: adbc_core::error::Error },

    #[snafu(display("ADBC Connection failed to execute.\n{source}"))]
    ConnectionExecutionError { source: adbc_core::error::Error },

    #[snafu(display("Authentication failed. Verify username and password.\n{message}"))]
    InvalidCredentials { message: String },

    #[snafu(display("ADBC connection failed.\n{message}"))]
    ConnectionAcquireError { message: String },

    #[snafu(display(
        "ADBC connection failed.\n{source}\nAdjust the connection pool parameters or sufficient capacity."
    ))]
    ConnectionPoolError { source: r2d2::Error },
}

#[derive(Debug, Default)]
struct LastAdbcError {
    state: std::sync::Mutex<Option<(u64, String)>>,
    seq: std::sync::atomic::AtomicU64,
}

impl LastAdbcError {
    fn current_seq(&self) -> u64 {
        self.seq.load(std::sync::atomic::Ordering::Acquire)
    }

    fn record(&self, message: String) {
        let next = self.seq.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1;
        if let Ok(mut guard) = self.state.lock() {
            *guard = Some((next, message));
        }
    }

    fn latest_since(&self, start_seq: u64) -> Option<String> {
        let guard = self.state.lock().ok()?;
        guard
            .as_ref()
            .filter(|(seq, _)| *seq > start_seq)
            .map(|(_, msg)| msg.clone())
    }
}

#[derive(Debug)]
struct AdbcErrorHandler {
    last_error: Arc<LastAdbcError>,
}

impl r2d2::HandleError<r2d2_adbc::AdbcError> for AdbcErrorHandler {
    fn handle_error(&self, error: r2d2_adbc::AdbcError) {
        tracing::debug!("ADBC pool error: {error}");
        self.last_error.record(error.to_string());
    }
}

fn map_adbc_pool_error(
    err: r2d2::Error,
    last_error: &LastAdbcError,
    start_seq: u64,
) -> Error {
    if let Some(message) = last_error.latest_since(start_seq) {
        let lower = message.to_lowercase();
        if lower.contains("unauthenticated")
            || lower.contains("authentication failed")
            || lower.contains("invalid credentials")
            || lower.contains("28p01")
            || lower.contains("28000")
            || lower.contains("1045")
        {
            return Error::InvalidCredentials { message };
        }
        return Error::ConnectionAcquireError { message };
    }
    Error::ConnectionPoolError { source: err }
}

pub struct AdbcConnectionPoolBuilder<D>
where
    D: Database + Send,
    D::ConnectionType: Connection + Send + Sync,
{
    database: D,
    connection_options: Option<HashMap<String, String>>,
    max_size: Option<u32>,
    min_idle: Option<u32>,
}

pub fn hash_db_options(
    driver: &str,
    db_options: &HashMap<String, SecretString>,
    conn_options: &HashMap<String, String>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(driver.as_bytes());
    db_options.iter().for_each(|(key, value)| {
        hasher.update(key.as_bytes());
        hasher.update(value.expose_secret().as_bytes());
    });
    conn_options.iter().for_each(|(key, value)| {
        hasher.update(key.as_bytes());
        hasher.update(value.as_bytes());
    });
    hasher.finalize().iter().fold(String::new(), |mut hash, b| {
        hash.push_str(&format!("{b:02x}"));
        hash
    })
}

impl<D> AdbcConnectionPoolBuilder<D>
where
    D: Database + Send,
    D::ConnectionType: Connection + Send + Sync,
{
    pub fn new(database: D) -> Self {
        Self {
            database,
            connection_options: None,
            max_size: None,
            min_idle: None,
        }
    }

    pub fn with_conn_options<I: IntoIterator<Item = (String, String)>>(
        mut self,
        connection_options: I,
    ) -> Self {
        if let Some(existing) = &mut self.connection_options {
            existing.extend(connection_options);
        } else {
            self.connection_options = Some(connection_options.into_iter().collect());
        }

        self
    }

    pub fn with_max_size(mut self, size: Option<u32>) -> Self {
        self.max_size = size;
        self
    }

    pub fn with_min_idle(mut self, size: Option<u32>) -> Self {
        self.min_idle = size;
        self
    }

    pub fn build(self) -> Result<ADBCPool<D>> {
        let mut pool_builder = r2d2::Pool::builder();

        if let Some(size) = self.max_size {
            pool_builder = pool_builder.max_size(size);
        }
        if self.min_idle.is_some() {
            pool_builder = pool_builder.min_idle(self.min_idle);
        }

        // let opts = ;
        let database = self.database;
        let manager: AdbcConnectionManager<D>;
        if let Some(opts) = self.connection_options {
            manager = AdbcConnectionManager::with_options(database, opts);
        } else {
            manager = AdbcConnectionManager::new(database);
        }
        let last_error = Arc::new(LastAdbcError::default());
        let start_seq = last_error.current_seq();
        let pool = Arc::new(
            pool_builder
                .error_handler(Box::new(AdbcErrorHandler {
                    last_error: Arc::clone(&last_error),
                }))
                .build(manager)
                .map_err(|e| map_adbc_pool_error(e, &last_error, start_seq))?,
        );
        Ok(ADBCPool { pool, last_error })
    }
}

#[derive(Clone)]
pub struct ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
{
    pool: Arc<r2d2::Pool<AdbcConnectionManager<D>>>,
    last_error: Arc<LastAdbcError>,
}

impl<D> std::fmt::Debug for ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ADBCPool")
    }
}

impl<D> ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
{
    pub fn new(db: D, conn_options: Option<HashMap<String, String>>) -> Result<Self> {
        let builder = AdbcConnectionPoolBuilder::new(db);
        let builder = if let Some(opts) = conn_options {
            builder.with_conn_options(opts)
        } else {
            builder
        };
        builder.build()
    }

    pub fn connect_sync(
        self: Arc<Self>,
    ) -> Result<Box<dyn DbConnection<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>>>
    {
        let pool = Arc::clone(&self.pool);
        let start_seq = self.last_error.current_seq();
        let conn: r2d2::PooledConnection<AdbcConnectionManager<D>> = pool
            .get()
            .map_err(|e| map_adbc_pool_error(e, &self.last_error, start_seq))?;

        Ok(Box::new(AdbcDbConnection::new(conn)))
    }
}

#[async_trait]
impl<D> DbConnectionPool<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>
    for ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
{
    async fn connect(
        &self,
    ) -> Result<Box<dyn DbConnection<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>>>
    {
        let pool = Arc::clone(&self.pool);
        let last_error = Arc::clone(&self.last_error);

        let connect = async move || -> Result<
            Box<dyn DbConnection<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>>,
        > {
            let start_seq = last_error.current_seq();
            let conn: r2d2::PooledConnection<AdbcConnectionManager<D>> =
                tokio::task::spawn_blocking(move || pool.get())
                    .await
                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
                    .map_err(|e| map_adbc_pool_error(e, &last_error, start_seq))?;

            Ok(Box::new(AdbcDbConnection::new(conn))
                as Box<
                    dyn DbConnection<
                        r2d2::PooledConnection<AdbcConnectionManager<D>>,
                        RecordBatch,
                    >,
                >)
        };
        run_async_with_tokio(connect).await
    }

    fn join_push_down(&self) -> JoinPushDown {
        // TODO: make this configurable
        JoinPushDown::Disallow
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use adbc_core::options::{AdbcVersion, OptionDatabase};
    use adbc_core::{Driver, LOAD_FLAG_DEFAULT};
    use adbc_driver_manager::{ManagedDatabase, ManagedDriver};

    fn get_db() -> ManagedDatabase {
        let mut driver = ManagedDriver::load_from_name(
            "duckdb",
            None,
            AdbcVersion::V110,
            LOAD_FLAG_DEFAULT,
            None,
        )
        .unwrap();

        driver
            .new_database_with_opts([(
                OptionDatabase::Other("path".to_string()),
                ":memory:".into(),
            )])
            .unwrap()
    }

    #[tokio::test]
    async fn test_adbc_connection_pool() {
        let pool = ADBCPool::new(get_db(), None).expect("ADBC Connection pool to be created");

        let conn = pool
            .connect()
            .await
            .expect("ADBC Connection should be established");

        let conn = conn
            .as_sync()
            .expect("ADBC Connection should be synchronous");

        conn.execute("CREATE TABLE test (a INTEGER, b VARCHAR)", &[])
            .expect("Table should be created");
        conn.execute("INSERT INTO test VALUES (1, 'a')", &[])
            .expect("Data should be inserted");

        conn.query_arrow("SELECT * FROM test", &[], None)
            .expect("Query should succeed");
    }

    #[test]
    fn last_adbc_error_classifies_auth_and_general_errors() {
        let tracker = LastAdbcError::default();
        let start = tracker.current_seq();
        assert!(tracker.latest_since(start).is_none());

        tracker.record("UNAUTHENTICATED: bad password".to_string());
        let r2d2_err = r2d2::Pool::builder()
            .connection_timeout(std::time::Duration::from_millis(1))
            .build_unchecked(AlwaysFailManager)
            .get()
            .unwrap_err();
        let err = map_adbc_pool_error(r2d2_err, &tracker, start);
        assert!(
            matches!(err, Error::InvalidCredentials { .. }),
            "got {err:?}"
        );
        assert!(err.to_string().contains("Authentication failed"));

        let start2 = tracker.current_seq();
        tracker.record("connection refused".to_string());
        let r2d2_err2 = r2d2::Pool::builder()
            .connection_timeout(std::time::Duration::from_millis(1))
            .build_unchecked(AlwaysFailManager)
            .get()
            .unwrap_err();
        let err2 = map_adbc_pool_error(r2d2_err2, &tracker, start2);
        assert!(
            matches!(err2, Error::ConnectionAcquireError { .. }),
            "got {err2:?}"
        );
        assert!(err2.to_string().contains("connection refused"));
    }

    #[derive(Debug)]
    struct AlwaysFailManager;

    impl r2d2::ManageConnection for AlwaysFailManager {
        type Connection = ();
        type Error = std::io::Error;

        fn connect(&self) -> std::result::Result<(), Self::Error> {
            Err(std::io::Error::other("fail"))
        }

        fn is_valid(&self, _conn: &mut Self::Connection) -> std::result::Result<(), Self::Error> {
            Ok(())
        }

        fn has_broken(&self, _conn: &mut Self::Connection) -> bool {
            false
        }
    }
}
