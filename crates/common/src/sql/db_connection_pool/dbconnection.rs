use std::{any::Any, collections::HashMap, sync::Arc};

use datafusion::{
    arrow::datatypes::SchemaRef, common::TableReference, execution::SendableRecordBatchStream,
};
use snafu::prelude::*;

use crate::sql::db_connection_pool::runtime::run_async_with_tokio;

pub type GenericError = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T, E = GenericError> = std::result::Result<T, E>;

/// Known Arrow schemas, keyed by the table they belong to.
///
/// Connections created with [`AsyncDbConnection::new_with_schemas`] return these schemas
/// from [`AsyncDbConnection::get_schema`] instead of inferring them from the database.
pub type TableSchemas = HashMap<TableReference, SchemaRef>;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("Unable to downcast connection.\nReport a bug to request support: https://github.com/datafusion-contrib/datafusion-table-providers/issues"))]
    UnableToDowncastConnection {},

    #[snafu(display("{source}"))]
    UnableToGetSchema { source: GenericError },

    #[snafu(display("The field '{field_name}' has an unsupported data type: {data_type}."))]
    UnsupportedDataType {
        data_type: String,
        field_name: String,
    },

    #[snafu(display("Failed to execute query.\n{source}"))]
    UnableToQueryArrow { source: GenericError },

    #[snafu(display(
        "Table '{table_name}' not found. Ensure the table name is correctly spelled."
    ))]
    UndefinedTable {
        table_name: String,
        source: GenericError,
    },

    #[snafu(display("Unable to get schemas: {source}"))]
    UnableToGetSchemas { source: GenericError },

    #[snafu(display("Unable to get tables: {source}"))]
    UnableToGetTables { source: GenericError },
}

pub trait SyncDbConnection<T, P>: DbConnection<T, P> {
    fn new(conn: T) -> Self
    where
        Self: Sized;

    fn tables(&self, schema: &str) -> Result<Vec<String>, Error>;

    fn schemas(&self) -> Result<Vec<String>, Error>;

    /// Get the schema for a table reference.
    ///
    /// # Arguments
    ///
    /// * `table_reference` - The table reference.
    ///
    /// # Errors
    ///
    /// Returns an error if the schema cannot be retrieved.
    fn get_schema(&self, table_reference: &TableReference) -> Result<SchemaRef, Error>;

    /// Query the database with the given SQL statement and parameters, returning a `Result` of `SendableRecordBatchStream`.
    ///
    /// # Arguments
    ///
    /// * `sql` - The SQL statement.
    /// * `params` - The parameters for the SQL statement.
    /// * `projected_schema` - The Projected schema for the query.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    fn query_arrow(
        &self,
        sql: &str,
        params: &[P],
        projected_schema: Option<SchemaRef>,
    ) -> Result<SendableRecordBatchStream>;

    /// Execute the given SQL statement with parameters, returning the number of affected rows.
    ///
    /// # Arguments
    ///
    /// * `sql` - The SQL statement.
    /// * `params` - The parameters for the SQL statement.
    ///
    /// # Errors
    ///
    /// Returns an error if the execution fails.
    fn execute(&self, sql: &str, params: &[P]) -> Result<u64>;
}

#[async_trait::async_trait]
pub trait AsyncDbConnection<T, P>: DbConnection<T, P> + Sync {
    fn new(conn: T) -> Self
    where
        Self: Sized;

    /// Creates a new connection that uses the provided `schemas` instead of inferring them.
    ///
    /// When `schemas` contains the requested table reference, [`AsyncDbConnection::get_schema`]
    /// returns its schema as-is instead of querying the database for it. Table references are
    /// matched exactly, e.g. `users` and `public.users` are different keys.
    fn new_with_schemas(conn: T, schemas: Arc<TableSchemas>) -> Self
    where
        Self: Sized;

    async fn tables(&self, schema: &str) -> Result<Vec<String>, Error>;

    async fn schemas(&self) -> Result<Vec<String>, Error>;

    /// Get the schema for a table reference.
    ///
    /// # Arguments
    ///
    /// * `table_reference` - The table reference.
    async fn get_schema(&self, table_reference: &TableReference) -> Result<SchemaRef, Error>;

    /// Query the database with the given SQL statement and parameters, returning a `Result` of `SendableRecordBatchStream`.
    ///
    /// # Arguments
    ///
    /// * `sql` - The SQL statement.
    /// * `params` - The parameters for the SQL statement.
    /// * `projected_schema` - The Projected schema for the query.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    async fn query_arrow(
        &self,
        sql: &str,
        params: &[P],
        projected_schema: Option<SchemaRef>,
    ) -> Result<SendableRecordBatchStream>;

    /// Execute the given SQL statement with parameters, returning the number of affected rows.
    ///
    /// # Arguments
    ///
    /// * `sql` - The SQL statement.
    /// * `params` - The parameters for the SQL statement.
    async fn execute(&self, sql: &str, params: &[P]) -> Result<u64>;
}

pub trait DbConnection<T, P>: Send {
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;

    fn as_sync(&self) -> Option<&dyn SyncDbConnection<T, P>> {
        None
    }
    fn as_async(&self) -> Option<&dyn AsyncDbConnection<T, P>> {
        None
    }
}

/// Non-overridable async dispatch helpers for [`Box<dyn DbConnection<T, P>>`].
#[async_trait::async_trait]
pub trait DbConnectionExt<T: 'static, P: 'static> {
    /// Returns the table names in `schema`.
    async fn get_tables(self, schema: &str) -> Result<Vec<String>, Error>;

    /// Returns the schema names in the database.
    async fn get_schemas(self) -> Result<Vec<String>, Error>;

    /// Returns the Arrow schema for `table_reference`.
    async fn get_schema(
        self,
        table_reference: &datafusion::common::TableReference,
    ) -> Result<Arc<datafusion::arrow::datatypes::Schema>, Error>;

    /// Executes `sql` and returns a stream of Arrow `RecordBatch`es.
    async fn query_arrow(
        self,
        sql: String,
        projected_schema: Option<SchemaRef>,
    ) -> Result<SendableRecordBatchStream, Error>;
}

#[async_trait::async_trait]
impl<T: 'static, P: 'static> DbConnectionExt<T, P> for Box<dyn DbConnection<T, P>> {
    async fn get_tables(self, schema: &str) -> Result<Vec<String>, Error> {
        if self.as_sync().is_some() {
            let schema = schema.to_string();
            let offload = async move || -> Result<Vec<String>, Error> {
                tokio::task::spawn_blocking(move || {
                    self.as_sync()
                        .expect("as_sync() returned Some above")
                        .tables(&schema)
                })
                .await
                .map_err(|e| Error::UnableToGetTables {
                    source: Box::new(e),
                })?
            };
            run_async_with_tokio(offload).await
        } else if let Some(conn) = self.as_async() {
            conn.tables(schema).await
        } else {
            Err(Error::UnableToDowncastConnection {})
        }
    }

    async fn get_schemas(self) -> Result<Vec<String>, Error> {
        if self.as_sync().is_some() {
            let offload = async move || -> Result<Vec<String>, Error> {
                tokio::task::spawn_blocking(move || {
                    self.as_sync()
                        .expect("as_sync() returned Some above")
                        .schemas()
                })
                .await
                .map_err(|e| Error::UnableToGetSchemas {
                    source: Box::new(e),
                })?
            };
            run_async_with_tokio(offload).await
        } else if let Some(conn) = self.as_async() {
            conn.schemas().await
        } else {
            Err(Error::UnableToDowncastConnection {})
        }
    }

    async fn get_schema(
        self,
        table_reference: &datafusion::common::TableReference,
    ) -> Result<Arc<datafusion::arrow::datatypes::Schema>, Error> {
        if self.as_sync().is_some() {
            let table_reference = table_reference.clone();
            let offload =
                async move || -> Result<Arc<datafusion::arrow::datatypes::Schema>, Error> {
                    tokio::task::spawn_blocking(move || {
                        self.as_sync()
                            .expect("as_sync() returned Some above")
                            .get_schema(&table_reference)
                    })
                    .await
                    .map_err(|e| Error::UnableToGetSchema {
                        source: Box::new(e),
                    })?
                };
            run_async_with_tokio(offload).await
        } else if let Some(conn) = self.as_async() {
            conn.get_schema(table_reference).await
        } else {
            Err(Error::UnableToDowncastConnection {})
        }
    }

    async fn query_arrow(
        self,
        sql: String,
        projected_schema: Option<SchemaRef>,
    ) -> Result<SendableRecordBatchStream, Error> {
        if let Some(conn) = self.as_sync() {
            conn.query_arrow(&sql, &[], projected_schema)
                .context(UnableToQueryArrowSnafu {})
        } else if let Some(conn) = self.as_async() {
            conn.query_arrow(&sql, &[], projected_schema)
                .await
                .context(UnableToQueryArrowSnafu {})
        } else {
            Err(Error::UnableToDowncastConnection {})
        }
    }
}
