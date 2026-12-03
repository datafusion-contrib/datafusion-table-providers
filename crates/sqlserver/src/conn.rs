// SQL Server connection and schema introspection implementation for Tiberius.
// Discovers tables and schemas, builds Arrow schemas, and streams query results.

use std::{any::Any, io, sync::Arc};
use tokio::net::TcpStream;

use crate::arrow_sql_gen::{self, rows_to_arrow};
use crate::pool::SqlServerPooledConnection;
use arrow::datatypes::{Field, Schema, SchemaRef};
use async_stream::stream;
use datafusion::{
    common::TableReference, error::DataFusionError, execution::SendableRecordBatchStream,
    physical_plan::stream::RecordBatchStreamAdapter,
};
use datafusion_table_providers_common::sql::db_connection_pool::dbconnection::{
    AsyncDbConnection, DbConnection, Error as DbConnectionError, Result, TableSchemas,
    UnableToGetSchemaSnafu, UnableToGetSchemasSnafu, UnableToGetTablesSnafu, UndefinedTableSnafu,
    UnsupportedDataTypeSnafu,
};
use futures::{lock::Mutex, stream, StreamExt, TryStreamExt};
use snafu::{OptionExt, ResultExt, Snafu};
use tiberius::{Client, ColumnType, Row, ToSql};
use tokio_util::compat::Compat;

/// Errors that can occur during SQL Server connection operations and query execution.
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Query execution failed.\n{source}"))]
    QueryError { source: tiberius::error::Error },

    #[snafu(display("SQL Server returned a NULL value for '{field}'."))]
    NullMetadata { field: &'static str },

    #[snafu(display("Invalid IS_NULLABLE value {value:?} for column '{column_name}'."))]
    InvalidNullability { value: String, column_name: String },
}

/// The Tiberius client type used by the SQL Server connection pool.
pub type SqlServerClient = Client<Compat<TcpStream>>;

/// An active SQL Server connection with optional pre-registered Arrow schemas.
pub struct SqlServerConnection {
    /// Shared, asynchronously locked pooled Tiberius client used for catalog and data queries.
    pub conn: Arc<Mutex<SqlServerPooledConnection>>,
    /// Schemas supplied by the caller, keyed by their table reference.
    pub schemas: Arc<TableSchemas>,
}

impl SqlServerConnection {
    /// Wraps a pooled Tiberius client with an empty schema-override map.
    pub fn new(conn: SqlServerPooledConnection) -> Self {
        Self {
            conn: Arc::new(Mutex::new(conn)),
            schemas: Arc::default(),
        }
    }

    /// Bracket-quotes a SQL Server identifier and escapes closing brackets.
    fn quote_identifier(identifier: &str) -> String {
        format!("[{}]", identifier.replace(']', "]]"))
    }
}

/// Provides dynamic downcasting and async access to a SQL Server connection.
impl<'a> DbConnection<SqlServerPooledConnection, &'a dyn ToSql> for SqlServerConnection {
    /// Exposes this connection for dynamic downcasting.
    fn as_any(&self) -> &dyn Any {
        self
    }

    /// Exposes this connection as mutable `Any` for dynamic downcasting.
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    /// Exposes this connection through DataFusion's async connection trait.
    fn as_async(&self) -> Option<&dyn AsyncDbConnection<SqlServerPooledConnection, &'a dyn ToSql>> {
        Some(self)
    }
}

/// Implements the asynchronous database operations required by DataFusion.
#[async_trait::async_trait]
impl<'a> AsyncDbConnection<SqlServerPooledConnection, &'a dyn ToSql> for SqlServerConnection {
    /// Wraps a pooled Tiberius client with no schema overrides.
    fn new(conn: SqlServerPooledConnection) -> Self {
        Self::new(conn)
    }

    /// Wraps a pooled Tiberius client with the supplied schema overrides.
    fn new_with_schemas(conn: SqlServerPooledConnection, schemas: Arc<TableSchemas>) -> Self {
        Self {
            conn: Arc::new(Mutex::new(conn)),
            schemas,
        }
    }

    /// Lists base tables in a schema; query and row-decoding failures return `UnableToGetTables`.
    async fn tables(&self, schema: &str) -> Result<Vec<String>, DbConnectionError> {
        let query = "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES \
                     WHERE TABLE_SCHEMA = @P1 AND TABLE_TYPE = 'BASE TABLE' \
                     ORDER BY TABLE_NAME";
        let mut client = self.conn.lock().await;
        let query = client
            .query(query, &[&schema])
            .await
            .boxed()
            .context(UnableToGetTablesSnafu)?;

        let tables = query
            .into_first_result()
            .await
            .boxed()
            .context(UnableToGetTablesSnafu)?;

        tables
            .into_iter()
            .map(|row| {
                row.try_get::<&str, _>("TABLE_NAME")
                    .boxed()
                    .context(UnableToGetTablesSnafu)?
                    .map(str::to_owned)
                    .context(NullMetadataSnafu {
                        field: "TABLE_NAME",
                    })
                    .boxed()
                    .context(UnableToGetTablesSnafu)
            })
            .collect()
    }

    /// Lists schemas except `sys` and `INFORMATION_SCHEMA`; query and decoding failures return `UnableToGetSchemas`.
    async fn schemas(&self) -> Result<Vec<String>, DbConnectionError> {
        let query = "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA \
                     WHERE SCHEMA_NAME NOT IN ('sys', 'INFORMATION_SCHEMA') \
                     ORDER BY SCHEMA_NAME";

        let mut client = self.conn.lock().await;
        let query = client
            .simple_query(query)
            .await
            .boxed()
            .context(UnableToGetSchemasSnafu)?;

        let schemas = query
            .into_first_result()
            .await
            .boxed()
            .context(UnableToGetSchemasSnafu)?;

        schemas
            .into_iter()
            .map(|row| {
                row.try_get::<&str, _>("SCHEMA_NAME")
                    .boxed()
                    .context(UnableToGetSchemasSnafu)?
                    .map(str::to_owned)
                    .context(NullMetadataSnafu {
                        field: "SCHEMA_NAME",
                    })
                    .boxed()
                    .context(UnableToGetSchemasSnafu)
            })
            .collect()
    }

    /// Returns an override or infers Arrow fields from catalog columns; lookup, decoding, and unsupported-type errors propagate.
    async fn get_schema(
        &self,
        table_reference: &TableReference,
    ) -> Result<SchemaRef, DbConnectionError> {
        if let Some(schema) = self.schemas.get(table_reference) {
            return Ok(Arc::clone(schema));
        }

        let catalog = table_reference
            .catalog()
            .map(Self::quote_identifier)
            .map(|catalog| format!("{catalog}."))
            .unwrap_or_default();

        let query = format!(
            "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, \
            CAST(NUMERIC_PRECISION AS INT) AS NUMERIC_PRECISION, \
            CAST(NUMERIC_SCALE AS INT) AS NUMERIC_SCALE \
            FROM {catalog}INFORMATION_SCHEMA.COLUMNS \
            WHERE TABLE_NAME = @P1 AND TABLE_SCHEMA = COALESCE(@P2, SCHEMA_NAME()) \
            ORDER BY ORDINAL_POSITION"
        );

        let mut client = self.conn.lock().await;
        let query = client
            .query(
                &query,
                &[&table_reference.table(), &table_reference.schema()],
            )
            .await
            .boxed()
            .context(UnableToGetSchemaSnafu)?;

        let rows = query
            .into_first_result()
            .await
            .boxed()
            .context(UnableToGetSchemaSnafu)?;

        if rows.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("No catalog columns found for {table_reference}"),
            ))
            .boxed()
            .context(UndefinedTableSnafu {
                table_name: table_reference.to_string(),
            });
        }

        columns_meta_to_schema(&rows)
    }

    /// Executes parameterized T-SQL and streams Arrow batches; query and conversion failures appear in the stream.
    async fn query_arrow(
        &self,
        sql: &str,
        params: &[&'a dyn ToSql],
        projected_schema: Option<SchemaRef>,
    ) -> Result<SendableRecordBatchStream> {
        let params_vec = params
            .iter()
            .map(|param| own_sql_param(*param))
            .collect::<Vec<_>>();

        let conn = Arc::clone(&self.conn);
        let sql = sql.to_owned();
        // Convert borrowed `&'a dyn ToSql` params to owned `'static` values so they can move into `stream!`.

        // Async stream generator that fetches rows and yields RecordBatches.
        let mut stream = Box::pin(stream! {
            let mut client = conn.lock().await;
            let param_refs = params_vec.iter().map(|param| param as &dyn ToSql).collect::<Vec<_>>();
            let query = client.query(&sql, &param_refs).await.context(QuerySnafu)?;

            // Stream in 4,000-row chunks for vectorized Arrow batch construction.
            let mut chunked_stream = query.into_row_stream().try_chunks(4_000).boxed();

            while let Some(rows) = chunked_stream
                .try_next()
                .await
                .map_err(|e| e.1)
                .context(QuerySnafu)?
            {
                let rec = rows_to_arrow(&rows, &projected_schema)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                yield Ok::<_, Box<dyn std::error::Error + Send + Sync>>(rec);
            }
        });

        // Peek at the first chunk to extract the Arrow schema before returning the adapter.
        let Some(first_chunk) = stream.next().await else {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::new(Schema::empty()),
                stream::empty(),
            )));
        };
        let first_chunk = first_chunk?;
        let schema = first_chunk.schema();

        // Chain the first chunk with the remaining stream wrapped in RecordBatchStreamAdapter.
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream::once(async move { Ok(first_chunk) }).chain(stream.map(|batch| {
                batch.map_err(|e| DataFusionError::Execution(format!("Failed to fetch batch: {e}")))
            })),
        )))
    }

    /// Executes parameterized T-SQL and returns affected rows; driver errors return `UnableToQueryArrow`.
    async fn execute(&self, sql: &str, params: &[&'a dyn ToSql]) -> Result<u64> {
        let mut client = self.conn.lock().await;
        let result = client.execute(sql, params).await.context(QuerySnafu)?;
        Ok(result.total())
    }
}

/// Converts `INFORMATION_SCHEMA.COLUMNS` rows into an Arrow [`SchemaRef`].
fn columns_meta_to_schema(rows: &[Row]) -> std::result::Result<SchemaRef, DbConnectionError> {
    let mut fields = Vec::with_capacity(rows.len());
    for row in rows {
        let column_name = required_string(row, "COLUMN_NAME")?;
        let source_type = required_string(row, "DATA_TYPE")?;
        let nullable = required_string(row, "IS_NULLABLE")?;

        let precision = row
            .try_get::<i32, _>("NUMERIC_PRECISION")
            .boxed()
            .context(UnableToGetSchemaSnafu)?
            .and_then(|value| u8::try_from(value).ok());

        let scale = row
            .try_get::<i32, _>("NUMERIC_SCALE")
            .boxed()
            .context(UnableToGetSchemaSnafu)?
            .and_then(|value| i8::try_from(value).ok());

        let column_type = map_str_type_to_column_type(&source_type, precision).context(
            UnsupportedDataTypeSnafu {
                data_type: source_type.clone(),
                field_name: column_name.clone(),
            },
        )?;

        let arrow_type = arrow_sql_gen::map_column_to_data_type(column_type, precision, scale)
            .context(UnsupportedDataTypeSnafu {
                data_type: source_type.clone(),
                field_name: column_name.clone(),
            })?;

        let is_nullable = match nullable.to_ascii_uppercase().as_str() {
            "YES" => true,
            "NO" => false,
            _ => {
                return InvalidNullabilitySnafu {
                    value: nullable,
                    column_name,
                }
                .fail()
                .boxed()
                .context(UnableToGetSchemaSnafu);
            }
        };

        fields.push(Field::new(column_name, arrow_type, is_nullable));
    }

    Ok(Arc::new(Schema::new(fields)))
}

/// Reads a non-NULL catalog string; missing or invalid values return `UnableToGetSchema`.
fn required_string(
    row: &Row,
    field: &'static str,
) -> std::result::Result<String, DbConnectionError> {
    row.try_get::<&str, _>(field)
        .boxed()
        .context(UnableToGetSchemaSnafu)?
        .map(str::to_owned)
        .context(NullMetadataSnafu { field })
        .boxed()
        .context(UnableToGetSchemaSnafu)
}

/// Copies Tiberius parameter data into owned storage for the query stream.
fn own_sql_param(value: &dyn ToSql) -> tiberius::ColumnData<'static> {
    use std::borrow::Cow;
    use tiberius::ColumnData;

    match value.to_sql() {
        ColumnData::U8(value) => ColumnData::U8(value),
        ColumnData::I16(value) => ColumnData::I16(value),
        ColumnData::I32(value) => ColumnData::I32(value),
        ColumnData::I64(value) => ColumnData::I64(value),
        ColumnData::F32(value) => ColumnData::F32(value),
        ColumnData::F64(value) => ColumnData::F64(value),
        ColumnData::Bit(value) => ColumnData::Bit(value),
        ColumnData::String(value) => {
            ColumnData::String(value.map(|value| Cow::Owned(value.into_owned())))
        }
        ColumnData::Guid(value) => ColumnData::Guid(value),
        ColumnData::Binary(value) => {
            ColumnData::Binary(value.map(|value| Cow::Owned(value.into_owned())))
        }
        ColumnData::Numeric(value) => ColumnData::Numeric(value),
        ColumnData::Xml(value) => {
            ColumnData::Xml(value.map(|value| Cow::Owned(value.into_owned())))
        }
        ColumnData::DateTime(value) => ColumnData::DateTime(value),
        ColumnData::SmallDateTime(value) => ColumnData::SmallDateTime(value),
        ColumnData::Time(value) => ColumnData::Time(value),
        ColumnData::Date(value) => ColumnData::Date(value),
        ColumnData::DateTime2(value) => ColumnData::DateTime2(value),
        ColumnData::DateTimeOffset(value) => ColumnData::DateTimeOffset(value),
    }
}

/// Maps a catalog type name (and optional precision) to Tiberius `ColumnType`; returns `None` for unmapped types.
pub fn map_str_type_to_column_type(data_type: &str, precision: Option<u8>) -> Option<ColumnType> {
    let normalized = data_type.trim().to_ascii_lowercase();

    Some(match normalized.as_str() {
        "bit" => ColumnType::Bit,
        "tinyint" => ColumnType::Int1,
        "smallint" => ColumnType::Int2,
        "int" | "integer" => ColumnType::Int4,
        "bigint" => ColumnType::Int8,
        "real" => ColumnType::Float4,
        "float" if matches!(precision, Some(1..=24)) => ColumnType::Float4,
        "float" => ColumnType::Float8,
        "decimal" => ColumnType::Decimaln,
        "numeric" => ColumnType::Numericn,
        "money" => ColumnType::Money,
        "smallmoney" => ColumnType::Money4,
        "date" => ColumnType::Daten,
        "time" => ColumnType::Timen,
        "datetime" => ColumnType::Datetime,
        "smalldatetime" => ColumnType::Datetime4,
        "datetime2" => ColumnType::Datetime2,
        "datetimeoffset" => ColumnType::DatetimeOffsetn,
        "uniqueidentifier" => ColumnType::Guid,
        "char" => ColumnType::BigChar,
        "varchar" => ColumnType::BigVarChar,
        "sysname" | "nvarchar" => ColumnType::NVarchar,
        "nchar" => ColumnType::NChar,
        "text" => ColumnType::Text,
        "ntext" => ColumnType::NText,
        "xml" => ColumnType::Xml,
        "binary" => ColumnType::BigBinary,
        "varbinary" => ColumnType::BigVarBin,
        "timestamp" | "rowversion" => ColumnType::BigBinary,
        "image" => ColumnType::Image,
        "sql_variant" => ColumnType::SSVariant,
        "geography" | "geometry" | "hierarchyid" => ColumnType::Udt,
        _ => return None,
    })
}
