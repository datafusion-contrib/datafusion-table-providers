use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bb8::CustomizeConnection;
use bb8_oracle::OracleConnectionManager;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::TableReference;
use oracle::{Connection, Connector};
use secrecy::{ExposeSecret, SecretString};
use snafu::prelude::*;

use datafusion_table_providers_common::sql::db_connection_pool::{
    bb8_util::{acquire_conn as acquire_bb8_conn, AcquireError, ConnectFailure, LastConnectError},
    dbconnection::{AsyncDbConnection, DbConnection, TableSchemas},
    DbConnectionPool, JoinPushDown,
};

use crate::conn::{OracleConnection, OraclePooledConnection};

/// Default TCP port for Oracle Database
const DEFAULT_ORACLE_PORT: u16 = 1521;

/// `XEPDB1` is the default pluggable database (PDB) name in Oracle Database XE 18c/21c and later
/// (including 23c Free), matching the databases most self-managed deployments expose.
static DEFAULT_SERVICE_NAME: &str = "XEPDB1";

/// Default maximum pool size
const DEFAULT_POOL_MAX_SIZE: u32 = 10;

/// Default timezone for Oracle sessions (UTC for consistent timestamp handling)
static DEFAULT_TIMEZONE: &str = "UTC";

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Oracle connection failed: {source}"))]
    ConnectionError { source: oracle::Error },

    #[snafu(display("Unable to create Oracle connection pool: {source}"))]
    PoolCreationError { source: bb8_oracle::Error },

    #[snafu(display("Unable to get Oracle connection from pool: {source}"))]
    PoolRunError {
        source: bb8::RunError<bb8_oracle::Error>,
    },

    #[snafu(display("Authentication failed. Verify username and password.\n{message}"))]
    InvalidCredentials { message: String },

    #[snafu(display("Oracle connection failed: {message}"))]
    ConnectionAcquireError { message: String },

    #[snafu(display("Missing required parameter: {param}"))]
    MissingParameter { param: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Oracle error code `ORA-01017`: invalid username/password; logon denied.
const ORA_INVALID_USERNAME_OR_PASSWORD: i32 = 1017;

/// Wrapper around `OracleConnectionManager` that records `connect()` failures so callers
/// wake up immediately with the real error (including `ORA-01017`) instead of waiting for
/// `bb8`'s 30s timeout.
pub struct TrackingOracleManager {
    inner: OracleConnectionManager,
    last_error: Arc<LastConnectError>,
}

impl bb8::ManageConnection for TrackingOracleManager {
    type Connection = <OracleConnectionManager as bb8::ManageConnection>::Connection;
    type Error = <OracleConnectionManager as bb8::ManageConnection>::Error;

    async fn connect(&self) -> std::result::Result<Self::Connection, Self::Error> {
        match self.inner.connect().await {
            Ok(conn) => Ok(conn),
            Err(e) => {
                let is_auth_error = matches!(
                    &e,
                    bb8_oracle::Error::Database(db_err)
                        if db_err.db_error().is_some_and(|d| d.code() == ORA_INVALID_USERNAME_OR_PASSWORD)
                );
                self.last_error.record(e.to_string(), is_auth_error);
                Err(e)
            }
        }
    }

    async fn is_valid(&self, conn: &mut Self::Connection) -> std::result::Result<(), Self::Error> {
        self.inner.is_valid(conn).await
    }

    fn has_broken(&self, conn: &mut Self::Connection) -> bool {
        self.inner.has_broken(conn)
    }
}

fn map_connect_failure(failure: ConnectFailure) -> Error {
    if failure.is_auth_error {
        Error::InvalidCredentials {
            message: failure.message,
        }
    } else {
        Error::ConnectionAcquireError {
            message: failure.message,
        }
    }
}

async fn acquire_conn(
    pool: &bb8::Pool<TrackingOracleManager>,
    last_error: &LastConnectError,
) -> Result<OraclePooledConnection> {
    acquire_bb8_conn(pool, last_error)
        .await
        .map_err(|err| match err {
            AcquireError::Connect(failure) => map_connect_failure(failure),
            AcquireError::Pool(source) => Error::PoolRunError { source },
        })
}

/// Customizer that sets session timezone on connection acquire.
/// This ensures consistent timestamp handling across all connections.
#[derive(Debug, Clone)]
pub struct SetTimezoneCustomizer {
    pub timezone: String,
}

impl CustomizeConnection<Arc<Connection>, bb8_oracle::Error> for SetTimezoneCustomizer {
    fn on_acquire<'a>(
        &'a self,
        conn: &'a mut Arc<Connection>,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<(), bb8_oracle::Error>> + Send + 'a>> {
        let sql = format!("ALTER SESSION SET TIME_ZONE = '{}'", self.timezone);
        // `rust-oracle`'s `execute` is a synchronous OCI call that blocks the
        // calling thread; run it on the blocking pool (with an owned `Arc`-clone
        // of the connection) so every pool acquire doesn't stall the async
        // runtime thread.
        let conn = Arc::clone(conn);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                conn.execute(&sql, &[])
                    .map(|_| ())
                    .map_err(bb8_oracle::Error::Database)
            })
            .await
            // A join failure (task panic/cancel) maps to the pool's dedicated
            // `Panic` variant.
            .map_err(bb8_oracle::Error::Panic)?
        })
    }
}

pub struct OracleConnectionPool {
    pool: Arc<bb8::Pool<TrackingOracleManager>>,
    last_error: Arc<LastConnectError>,
    schemas: Arc<TableSchemas>,
}

impl std::fmt::Debug for OracleConnectionPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OracleConnectionPool").finish()
    }
}

impl OracleConnectionPool {
    pub async fn new(params: HashMap<String, SecretString>) -> Result<Self> {
        let user = params
            .get("user")
            .ok_or(Error::MissingParameter {
                param: "user".to_string(),
            })?
            .expose_secret();

        let password = params
            .get("password")
            .ok_or(Error::MissingParameter {
                param: "password".to_string(),
            })?
            .expose_secret();

        let host = params
            .get("host")
            .ok_or(Error::MissingParameter {
                param: "host".to_string(),
            })?
            .expose_secret();

        let port = params
            .get("port")
            .map(|s| {
                s.expose_secret()
                    .parse::<u16>()
                    .unwrap_or(DEFAULT_ORACLE_PORT)
            })
            .unwrap_or(DEFAULT_ORACLE_PORT);

        let service_name = params
            .get("service_name")
            .or_else(|| params.get("sid"))
            .map(|s| s.expose_secret().to_string())
            .unwrap_or_else(|| DEFAULT_SERVICE_NAME.to_string());

        let connector = Connector::new(
            user,
            password,
            format!("//{}:{}/{}", host, port, service_name),
        );

        let manager = OracleConnectionManager::from_connector(connector);
        let last_error = Arc::new(LastConnectError::default());
        let tracking_manager = TrackingOracleManager {
            inner: manager,
            last_error: Arc::clone(&last_error),
        };

        // Get timezone setting (default to UTC for consistent timestamp handling)
        let timezone = params
            .get("timezone")
            .map(|s| s.expose_secret().to_string())
            .unwrap_or_else(|| DEFAULT_TIMEZONE.to_string());

        let pool = bb8::Pool::builder()
            .retry_connection(false)
            .max_size(
                params
                    .get("pool_max")
                    .and_then(|s| s.expose_secret().parse().ok())
                    .unwrap_or(DEFAULT_POOL_MAX_SIZE),
            )
            .connection_customizer(Box::new(SetTimezoneCustomizer { timezone }))
            .build(tracking_manager)
            .await
            .map_err(|e| Error::PoolCreationError { source: e })?;

        Ok(Self {
            pool: Arc::new(pool),
            last_error,
            schemas: Arc::default(),
        })
    }

    /// Use the provided `schema` for `table_reference` instead of inferring it from the database.
    ///
    /// Call it once per table to provide the schemas of several tables. Table references are
    /// matched exactly, e.g. `users` and `public.users` are different tables.
    #[must_use]
    pub fn with_schema(
        mut self,
        table_reference: impl Into<TableReference>,
        schema: SchemaRef,
    ) -> Self {
        Arc::make_mut(&mut self.schemas).insert(table_reference.into(), schema);
        self
    }

    fn new_connection(&self, conn: OraclePooledConnection) -> OracleConnection {
        OracleConnection::new_with_schemas(conn, Arc::clone(&self.schemas))
    }

    pub async fn connect_direct(&self) -> Result<OracleConnection> {
        let conn = acquire_conn(&self.pool, &self.last_error).await?;

        Ok(self.new_connection(conn))
    }
}

#[async_trait]
impl
    DbConnectionPool<
        bb8::PooledConnection<'static, TrackingOracleManager>,
        oracle::sql_type::OracleType,
    > for OracleConnectionPool
{
    async fn connect(
        &self,
    ) -> std::result::Result<
        Box<
            dyn DbConnection<
                bb8::PooledConnection<'static, TrackingOracleManager>,
                oracle::sql_type::OracleType,
            >,
        >,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let conn = acquire_conn(&self.pool, &self.last_error)
            .await
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;

        Ok(Box::new(self.new_connection(conn)))
    }

    fn join_push_down(&self) -> JoinPushDown {
        JoinPushDown::Disallow
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn last_connect_error_wakes_waiter_and_maps_auth_error() {
        let tracker = Arc::new(LastConnectError::default());
        let start_seq = tracker.current_seq();

        let recorder = Arc::clone(&tracker);
        tokio::spawn(async move {
            recorder.record(
                "ORA-01017: invalid username/password; logon denied".to_string(),
                true,
            );
        });

        let failure = tracker.wait_since(start_seq).await;
        let err = map_connect_failure(failure);
        assert!(
            matches!(err, Error::InvalidCredentials { .. }),
            "got {err:?}"
        );
        assert!(err.to_string().contains("Authentication failed"));
        assert!(err.to_string().contains("ORA-01017"));
    }

    #[test]
    fn map_connect_failure_separates_auth_and_general_errors() {
        let general = map_connect_failure(ConnectFailure {
            message: "ORA-12541: no listener".to_string(),
            is_auth_error: false,
        });
        assert!(matches!(general, Error::ConnectionAcquireError { .. }));
        assert!(general.to_string().contains("ORA-12541"));
    }
}
