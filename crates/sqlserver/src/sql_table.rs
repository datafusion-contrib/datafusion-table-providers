// DataFusion TableProvider and ExecutionPlan implementation for SQL Server (T-SQL).
// Wraps SqlTable to handle projection, filter, and sort pushdowns into
// physical query plans executed against SQL Server.

use std::fmt::{self, Display};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::TableReference;
use datafusion::config::ConfigOptions;
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
};
use datafusion::sql::sqlparser::ast; 
use datafusion::sql::unparser::dialect::{CustomDialect, CustomDialectBuilder, Dialect};
use datafusion_table_providers_common::sql::db_connection_pool::DbConnectionPool;
use datafusion_table_providers_common::sql::sql_provider_datafusion::{
    self, get_stream, to_execution_error, Result as SqlResult, SqlExec, SqlTable,
}; 
use futures::TryStreamExt;
use tiberius::ToSql;

use crate::pool::{SqlServerConnectionPool, SqlServerPooledConnection};

type BaseSqlExec = SqlExec<SqlServerPooledConnection, &'static dyn ToSql>;

/// A DataFusion [`TableProvider`] for an individual Microsoft SQL Server table.
pub struct SqlServerTable {
    pub(crate) base_table: SqlTable<SqlServerPooledConnection, &'static dyn ToSql>,
}

impl std::fmt::Debug for SqlServerTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlServerTable")
            .field("base_table", &self.base_table)
            .finish()
    }
}

impl SqlServerTable {
    /// Creates a new [`SqlServerTable`] bound to a connection pool and table reference.
    pub async fn new(
        pool: &Arc<SqlServerConnectionPool>,
        table_reference: impl Into<TableReference>,
    ) -> Result<Self, sql_provider_datafusion::Error> {
        let dyn_pool = Arc::clone(pool)
            as Arc<dyn DbConnectionPool<SqlServerPooledConnection, &'static dyn ToSql> + Send + Sync>;
        let base_table = SqlTable::new("sqlserver", &dyn_pool, table_reference)
            .await?
            .with_dialect(Arc::new(Self::dialect()));

        Ok(Self { base_table })
    }

    /// Returns a DataFusion unparser [`CustomDialect`] tailored for T-SQL.
    pub(crate) fn dialect() -> CustomDialect {
        CustomDialectBuilder::new()
            .with_identifier_quote_style('"')
            .with_supports_nulls_first_in_sort(false)
            .with_requires_derived_table_alias(true)
            .with_int64_cast_dtype(ast::DataType::BigInt(None))
            .with_int32_cast_dtype(ast::DataType::Int(None))
            .with_float64_ast_dtype(ast::DataType::Float(ast::ExactNumberInfo::None))
            .with_utf8_cast_dtype(ast::DataType::Nvarchar(None))
            .build()
    }

    /// Generates the physical execution plan (`SqlServerSQLExec`) for scanning the table.
    fn create_physical_plan(
        &self,
        projections: Option<&Vec<usize>>,
        schema: &SchemaRef,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let sql = self.base_table.scan_to_sql(projections, filters, limit)?;
        let (clean_sql, parsed_limit) = strip_tsql_limit(&sql);
        let sql = apply_tsql_limit(&clean_sql, limit.or(parsed_limit));
        Ok(Arc::new(SqlServerSQLExec::new(
            projections,
            schema,
            self.base_table.clone_pool(),
            sql,
            self.base_table.dialect_arc(),
        )?))
    }
}

#[async_trait]
impl TableProvider for SqlServerTable {
    fn schema(&self) -> SchemaRef {
        self.base_table.schema()
    }

    fn table_type(&self) -> TableType {
        self.base_table.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        self.base_table.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.create_physical_plan(projection, &self.schema(), filters, limit)
    }
}

impl Display for SqlServerTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SqlServerTable {}", self.base_table.name())
    }
}

/// Physical execution plan for executing a SQL query on SQL Server and streaming Arrow batches.
struct SqlServerSQLExec {
    base_exec: BaseSqlExec,
}

impl SqlServerSQLExec {
    fn new(
        projections: Option<&Vec<usize>>,
        schema: &SchemaRef,
        pool: Arc<dyn DbConnectionPool<SqlServerPooledConnection, &'static dyn ToSql> + Send + Sync>,
        sql: String,
        dialect: Arc<dyn Dialect + Send + Sync>,
    ) -> DataFusionResult<Self> {
        let base_exec = SqlExec::new(projections, schema, pool, sql, dialect)?;
        Ok(Self { base_exec })
    }

    fn sql(&self) -> SqlResult<String> {
        self.base_exec.sql()
    }
}

impl std::fmt::Debug for SqlServerSQLExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "SqlServerSQLExec sql={sql}")
    }
}

impl DisplayAs for SqlServerSQLExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "SqlServerSQLExec sql={sql}")
    }
}

impl ExecutionPlan for SqlServerSQLExec {
    fn name(&self) -> &'static str {
        "SqlServerSQLExec"
    }

    fn schema(&self) -> SchemaRef {
        self.base_exec.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.base_exec.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.base_exec.children()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        match self.base_exec.try_pushdown_sort(order)? {
            SortOrderPushdownResult::Exact { inner } => {
                let base_exec = inner
                    .downcast_ref::<BaseSqlExec>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast SqlExec in sort pushdown".to_string(),
                        )
                    })?
                    .clone();
                Ok(SortOrderPushdownResult::Exact {
                    inner: Arc::new(SqlServerSQLExec { base_exec }),
                })
            }
            SortOrderPushdownResult::Inexact { inner } => {
                let base_exec = inner
                    .downcast_ref::<BaseSqlExec>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast SqlExec in sort pushdown".to_string(),
                        )
                    })?
                    .clone();
                Ok(SortOrderPushdownResult::Inexact {
                    inner: Arc::new(SqlServerSQLExec { base_exec }),
                })
            }
            SortOrderPushdownResult::Unsupported => Ok(SortOrderPushdownResult::Unsupported),
        }
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn fetch(&self) -> Option<usize> {
        strip_tsql_limit(&self.sql().ok()?).1
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let limit = limit?;
        let sql = self.sql().ok()?;
        let (clean_sql, _) = strip_tsql_limit(&sql);
        let new_sql = apply_tsql_limit(&clean_sql, Some(limit));
        let base_exec = BaseSqlExec::new(
            None,
            &self.base_exec.schema(),
            self.base_exec.clone_pool(),
            new_sql,
            Arc::new(SqlServerTable::dialect()),
        )
        .ok()?;
        Some(Arc::new(SqlServerSQLExec { base_exec }))
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> DataFusionResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let result =
            self.base_exec
                .handle_child_pushdown_result(phase, child_pushdown_result, config)?;
        let updated_node = result
            .updated_node
            .map(|node| {
                let base_exec = node
                    .downcast_ref::<BaseSqlExec>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast SqlExec in filter pushdown".to_string(),
                        )
                    })?
                    .clone();
                Ok::<_, DataFusionError>(
                    Arc::new(SqlServerSQLExec { base_exec }) as Arc<dyn ExecutionPlan>
                )
            })
            .transpose()?;
        Ok(FilterPushdownPropagation {
            filters: result.filters,
            updated_node,
        })
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let sql = self.sql().map_err(to_execution_error)?;
        tracing::debug!("SqlServerSQLExec sql: {sql}");

        let fut = get_stream(self.base_exec.clone_pool(), sql, Arc::clone(&self.schema()));

        let stream = futures::stream::once(fut).try_flatten();
        let schema = Arc::clone(&self.schema());
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// Strips a leading `SELECT TOP (n)` or trailing `LIMIT n` from a SQL string, returning the
/// normalized SQL and the extracted limit if present.
pub(crate) fn strip_tsql_limit(sql: &str) -> (String, Option<usize>) {
    let trimmed = sql.trim();
    let mut current = trimmed.to_string();
    let mut extracted = None;

    // Strip trailing `LIMIT <n>` generated by DataFusion's unparser.
    let upper = current.to_ascii_uppercase();
    if let Some(pos) = upper.rfind(" LIMIT ") {
        let after = current[pos + " LIMIT ".len()..].trim();
        if let Ok(n) = after.parse::<usize>() {
            extracted = Some(n);
            current.truncate(pos);
        }
    }

    // Strip leading `SELECT TOP (<n>) ` if already rewritten. 
    let prefix = "SELECT TOP (";
    if let Some(rest_upper) = upper.strip_prefix(prefix) {
        if let Some(close_idx) = rest_upper.find(") ") {
            let num_start = prefix.len();
            let num_end = num_start + close_idx;
            let num_str = current[num_start..num_end].trim();
            if let Ok(n) = num_str.parse::<usize>() {
                extracted = Some(n);
                let after = &current[num_end + ") ".len()..];
                current = format!("SELECT {after}");
            }
        }
    }

    (current, extracted)
}

/// Injects `TOP (n)` after `SELECT ` when `limit` is `Some(n)`.
pub(crate) fn apply_tsql_limit(sql: &str, limit: Option<usize>) -> String {
    let Some(n) = limit else {
        return sql.to_string();
    };
    let trimmed = sql.trim_start();
    // Guard against non-SELECT queries (e.g. CTEs) and short strings before slicing after "SELECT ".
    if trimmed
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SELECT "))
    {
        format!("SELECT TOP ({n}) {}", &trimmed[7..])
    } else {
        sql.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tsql_limit_rewrite_roundtrip() {
        let (clean, lim) = strip_tsql_limit(r#"SELECT "a", "b" FROM "t" WHERE "a" > 1 LIMIT 25"#);
        assert_eq!(lim, Some(25));
        assert_eq!(clean, r#"SELECT "a", "b" FROM "t" WHERE "a" > 1"#);

        let tsql = apply_tsql_limit(&clean, lim);
        assert_eq!(tsql, r#"SELECT TOP (25) "a", "b" FROM "t" WHERE "a" > 1"#);

        let (clean2, lim2) = strip_tsql_limit(&tsql);
        assert_eq!(lim2, Some(25));
        assert_eq!(clean2, r#"SELECT "a", "b" FROM "t" WHERE "a" > 1"#);
        assert_eq!(
            apply_tsql_limit(&clean2, Some(10)),
            r#"SELECT TOP (10) "a", "b" FROM "t" WHERE "a" > 1"#
        );
    }
}
