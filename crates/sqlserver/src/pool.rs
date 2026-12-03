// SQL Server connection pool and TLS/reachability configuration.
// Manages bb8-pooled Tiberius connections, parses connection strings or individual parameters,
// validates eager reachability via SELECT 1, and enforces join pushdown boundaries.

use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::TableReference;
use datafusion_table_providers_common::{
    sql::db_connection_pool::{
        dbconnection::{AsyncDbConnection, DbConnection, TableSchemas},
        DbConnectionPool, JoinPushDown,
    },
    util::{self, ns_lookup::verify_ns_lookup_and_tcp_connect},
};
use secrecy::{ExposeSecret, SecretBox, SecretString};
use snafu::{OptionExt, ResultExt, Snafu};
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, ToSql};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

use crate::conn::{SqlServerClient, SqlServerConnection};

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors that can occur during SQL Server connection pool creation and parameter validation.
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("SQL Server connection failed.\n{source}"))]
    TiberiusConnectionError { source: tiberius::error::Error },

    #[snafu(display("SQL Server connection pool failed.\n{source}"))]
    PoolError {
        source: bb8::RunError<tiberius::error::Error>,
    },

    #[snafu(display("Invalid SQL Server connection string.\n{source}"))]
    InvalidConnectionString { source: tiberius::error::Error },

    #[snafu(display(
        "Invalid value for parameter {parameter_name}\nEnsure the value is valid for parameter {parameter_name}"
    ))]
    InvalidParameterError { parameter_name: String },

    #[snafu(display(
        "Cannot connect to SQL Server on {host}:{port}. Ensure the host and port are correct and reachable."
    ))]
    InvalidHostOrPortError {
        source: datafusion_table_providers_common::util::ns_lookup::Error,
        host: String,
        port: u16,
    },

    #[snafu(display("Failed to establish TCP connection to SQL Server.\n{source}"))]
    TcpConnectionError { source: std::io::Error },
}

/// `bb8` connection manager for Tiberius SQL Server clients.
#[derive(Debug, Clone)]
pub struct SqlServerConnectionManager {
    config: Config,
}

impl SqlServerConnectionManager {
    /// Creates a new connection manager from a parsed Tiberius [`Config`].
    pub fn new(config: Config) -> Self {
        Self { config }
    }
}

impl bb8::ManageConnection for SqlServerConnectionManager {
    type Connection = SqlServerClient;
    type Error = tiberius::error::Error;

    async fn connect(&self) -> std::result::Result<Self::Connection, Self::Error> {
        let tcp = TcpStream::connect(self.config.get_addr()).await?;
        tcp.set_nodelay(true)?;
        Client::connect(self.config.clone(), tcp.compat_write()).await
    }

    async fn is_valid(&self, conn: &mut Self::Connection) -> std::result::Result<(), Self::Error> {
        conn.simple_query("SELECT 1")
            .await?
            .into_first_result()
            .await?;
        Ok(())
    }

    fn has_broken(&self, _conn: &mut Self::Connection) -> bool {
        false
    }
}

/// A pooled Tiberius connection checked out from [`SqlServerConnectionPool`].
pub type SqlServerPooledConnection = bb8::PooledConnection<'static, SqlServerConnectionManager>;

/// A thread-safe connection pool for SQL Server wrapping a `bb8::Pool`.
#[derive(Debug, Clone)]
pub struct SqlServerConnectionPool {
    pool: bb8::Pool<SqlServerConnectionManager>,
    join_push_down: JoinPushDown,
    schemas: Arc<TableSchemas>,
}

impl SqlServerConnectionPool {
    /// Creates a new [`SqlServerConnectionPool`] from connection parameters.
    ///
    /// Supports either `connection_string` (ADO.NET format) or individual parameters: `host`,
    /// `port` (default `1433`), `user`, `pass`, `db`, `encrypt` (`strict`, `true`, `yes`, `false`,
    /// `no`, `DANGER_PLAINTEXT`), `trust_cert` (`true`, `yes`, `false`, `no`), `trust_cert_ca`,
    /// `pool_min`, and `pool_max`.
    pub async fn new(params: HashMap<String, SecretString>) -> Result<Self> {
        let params = util::remove_prefix_from_hashmap_keys(params, "sqlserver_");

        let mut config = if let Some(conn_str) = params
            .get("connection_string")
            .map(SecretBox::expose_secret)
        {
            Config::from_ado_string(conn_str).context(InvalidConnectionStringSnafu)?
        } else {
            let mut config = Config::new();

            if let Some(host) = params.get("host").map(SecretBox::expose_secret) {
                config.host(host);
            }
            if let Some(port_str) = params.get("port").map(SecretBox::expose_secret) {
                let port = port_str
                    .parse::<u16>()
                    .ok()
                    .context(InvalidParameterSnafu {
                        parameter_name: "port".to_string(),
                    })?;
                config.port(port);
            }
            if let Some(db) = params.get("db").map(SecretBox::expose_secret) {
                config.database(db);
            }
            if let Some(user) = params.get("user").map(SecretBox::expose_secret) {
                let pass = params
                    .get("pass")
                    .map(SecretBox::expose_secret)
                    .unwrap_or_default();
                config.authentication(AuthMethod::sql_server(user, pass));
            }
            if let Some(encrypt) = params.get("encrypt").map(SecretBox::expose_secret) {
                let level = match encrypt.to_ascii_lowercase().as_str() {
                    "strict" => EncryptionLevel::Strict,
                    "true" | "yes" => EncryptionLevel::Required,
                    "false" | "no" => EncryptionLevel::Off,
                    "danger_plaintext" => EncryptionLevel::NotSupported,
                    _ => {
                        return InvalidParameterSnafu {
                            parameter_name: "encrypt".to_string(),
                        }
                        .fail();
                    }
                };
                config.encryption(level);
            }
            if let Some(trust_cert) = params.get("trust_cert").map(SecretBox::expose_secret) {
                match trust_cert.to_ascii_lowercase().as_str() {
                    "true" | "yes" => config.trust_cert(),
                    "false" | "no" => {}
                    _ => {
                        return InvalidParameterSnafu {
                            parameter_name: "trust_cert".to_string(),
                        }
                        .fail();
                    }
                }
            }
            if let Some(ca_path) = params.get("trust_cert_ca").map(SecretBox::expose_secret) {
                config.trust_cert_ca(ca_path);
            }

            config
        };

        // Ensure sensible encryption default when not explicitly configured
        if params.get("connection_string").is_none() && params.get("encrypt").is_none() {
            config.encryption(EncryptionLevel::Required);
        }

        let pool_min = parse_optional_u32(&params, "pool_min")?;
        let pool_max = parse_optional_u32(&params, "pool_max")?;

        let (host, port) = parse_host_port(&config.get_addr());
        verify_ns_lookup_and_tcp_connect(&host, port)
            .await
            .context(InvalidHostOrPortSnafu {
                host: host.clone(),
                port,
            })?;

        let join_push_down = get_join_context(&host, port, &params);

        let manager = SqlServerConnectionManager::new(config);
        let mut builder = bb8::Pool::builder();
        if let Some(max_size) = pool_max {
            builder = builder.max_size(max_size);
        }
        if let Some(min_idle) = pool_min {
            builder = builder.min_idle(Some(min_idle));
        }

        let pool = builder
            .build(manager)
            .await
            .context(TiberiusConnectionSnafu)?;

        // Eagerly validate pool connectivity
        {
            let mut conn = pool.get().await.context(PoolSnafu)?;
            conn.simple_query("SELECT 1")
                .await
                .context(TiberiusConnectionSnafu)?
                .into_first_result()
                .await
                .context(TiberiusConnectionSnafu)?;
        }

        Ok(Self {
            pool,
            join_push_down,
            schemas: Arc::default(),
        })
    }

    /// Attaches a pre-registered Arrow schema override for a specific table reference.
    #[must_use]
    pub fn with_schema(
        mut self,
        table_reference: impl Into<TableReference>,
        schema: SchemaRef,
    ) -> Self {
        Arc::make_mut(&mut self.schemas).insert(table_reference.into(), schema);
        self
    }

    /// Wraps an acquired pooled connection and the pool's schema overrides into a [`SqlServerConnection`].
    fn new_connection(&self, conn: SqlServerPooledConnection) -> SqlServerConnection {
        SqlServerConnection::new_with_schemas(conn, Arc::clone(&self.schemas))
    }

    /// Returns a direct [`SqlServerConnection`] checked out from the underlying pool.
    pub async fn connect_direct(&self) -> Result<SqlServerConnection> {
        let conn = self.pool.get_owned().await.context(PoolSnafu)?;
        Ok(self.new_connection(conn))
    }
}

fn parse_optional_u32(params: &HashMap<String, SecretString>, key: &str) -> Result<Option<u32>> {
    match params.get(key).map(SecretBox::expose_secret) {
        Some(value) if !value.is_empty() => value
            .parse::<u32>()
            .ok()
            .context(InvalidParameterSnafu {
                parameter_name: key.to_string(),
            })
            .map(Some),
        _ => Ok(None),
    }
}

fn parse_host_port(addr: &str) -> (String, u16) {
    if let Some((host, port)) = addr.rsplit_once(':') {
        if let Ok(port) = port.parse::<u16>() {
            return (host.to_string(), port);
        }
    }
    (addr.to_string(), 1433)
}

/// Generates an identity fingerprint used by DataFusion to determine safe `JOIN` pushdown eligibility.
fn get_join_context(host: &str, port: u16, params: &HashMap<String, SecretString>) -> JoinPushDown {
    let mut join_context = format!("host={host},port={port}");
    if let Some(db) = params.get("db").map(SecretBox::expose_secret) {
        join_context.push_str(&format!(",db={db}"));
    }
    if let Some(user) = params.get("user").map(SecretBox::expose_secret) {
        join_context.push_str(&format!(",user={user}"));
    }
    JoinPushDown::AllowedFor(join_context)
}

#[async_trait]
impl DbConnectionPool<SqlServerPooledConnection, &'static dyn ToSql> for SqlServerConnectionPool {
    /// Asynchronously acquires a connection from the pool and returns a boxed [`DbConnection`].
    async fn connect(
        &self,
    ) -> std::result::Result<
        Box<dyn DbConnection<SqlServerPooledConnection, &'static dyn ToSql>>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let conn = self
            .pool
            .get_owned()
            .await
            .context(PoolSnafu)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;

        Ok(Box::new(self.new_connection(conn)))
    }

    /// Returns the join pushdown capability key (`JoinPushDown`) for this pool instance.
    fn join_push_down(&self) -> JoinPushDown {
        self.join_push_down.clone()
    }
}
