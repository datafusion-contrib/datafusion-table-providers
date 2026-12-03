// SQL Server federation pushdown and SQLExecutor implementation.
// Integrates with datafusion-federation to push down joins, projections,
// and filters across SQL Server tables with T-SQL limit normalization.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::unparser::dialect::Dialect;
use datafusion_federation::sql::{
    AstAnalyzer, RemoteTableRef, SQLExecutor, SQLFederationProvider, SQLTableSource,
};
use datafusion_federation::{FederatedTableProviderAdaptor, FederatedTableSource};
use datafusion_table_providers_common::sql::db_connection_pool::dbconnection::{
    get_schema, Error as DbError,
};
use datafusion_table_providers_common::sql::sql_provider_datafusion::{
    get_stream, to_execution_error,
};
use futures::TryStreamExt;
use snafu::ResultExt;

use super::sql_table::{apply_tsql_limit, strip_tsql_limit, SqlServerTable};

impl SqlServerTable {
    /// Creates an internal [`FederatedTableSource`] wrapping this table provider with SQL federation metadata.
    fn create_federated_table_source(
        self: Arc<Self>,
    ) -> DataFusionResult<Arc<dyn FederatedTableSource>> {
        let table_reference = self.base_table.table_reference.clone();
        let schema = self.base_table.schema();
        let fed_provider = Arc::new(SQLFederationProvider::new(self));
        Ok(Arc::new(SQLTableSource::new_with_schema(
            fed_provider,
            RemoteTableRef::from(table_reference),
            schema,
        )))
    }

    /// Creates a [`FederatedTableProviderAdaptor`] that wraps this table provider for federated query planning.
    ///
    /// Exposes this table to DataFusion's federation optimizer, allowing entire query subtrees
    /// (including cross-table joins) to be pushed down remotely to SQL Server.
    pub fn create_federated_table_provider(
        self: Arc<Self>,
    ) -> DataFusionResult<FederatedTableProviderAdaptor> {
        let table_source = Self::create_federated_table_source(Arc::clone(&self))?;
        Ok(FederatedTableProviderAdaptor::new_with_provider(
            table_source,
            self,
        ))
    }
}

#[async_trait]
impl SQLExecutor for SqlServerTable {
    /// Returns the logical name of this remote SQL table.
    fn name(&self) -> &str {
        self.base_table.name()
    }

    /// Returns the compute / connection context key used to evaluate join pushdown compatibility.
    fn compute_context(&self) -> Option<String> {
        self.base_table.compute_context()
    }

    /// Returns the dialect used by DataFusion's unparser for generating T-SQL queries.
    fn dialect(&self) -> Arc<dyn Dialect> {
        self.base_table.dialect_arc()
    }

    /// Returns an optional AST analyzer for query rewriting before SQL unparsing.
    fn ast_analyzer(&self) -> Option<AstAnalyzer> {
        None
    }

    /// Dispatches a pushed-down remote SQL query to SQL Server and streams the resulting Arrow record batches.
    ///
    /// Normalizes trailing ANSI `LIMIT n` clauses into T-SQL `TOP (n)` before execution.
    fn execute(
        &self,
        query: &str,
        schema: SchemaRef,
        _filters: &[Arc<dyn PhysicalExpr>],
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let (clean_sql, parsed_limit) = strip_tsql_limit(query);
        let tsql = apply_tsql_limit(&clean_sql, parsed_limit);

        let fut = get_stream(self.base_table.clone_pool(), tsql, Arc::clone(&schema));
        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    /// Returns table names inferred from the underlying database (unsupported on single table executor).
    async fn table_names(&self) -> DataFusionResult<Vec<String>> {
        Err(DataFusionError::NotImplemented(
            "table inference not implemented".to_string(),
        ))
    }

    /// Fetches the Arrow schema for a specific table name through a checked-out connection.
    async fn get_table_schema(&self, table_name: &str) -> DataFusionResult<SchemaRef> {
        let conn = self
            .base_table
            .clone_pool()
            .connect()
            .await
            .map_err(to_execution_error)?;
        
        get_schema(conn, &TableReference::from(table_name))
            .await
            .boxed()
            .map_err(|e| DbError::UnableToGetSchema { source: e })
            .map_err(to_execution_error)
    }
}
