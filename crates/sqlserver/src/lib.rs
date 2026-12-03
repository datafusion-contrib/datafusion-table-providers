// DataFusion Microsoft SQL Server (T-SQL) table provider.
// Provides connectivity and integration with DataFusion for querying
// Microsoft SQL Server databases.

pub mod arrow_sql_gen;
pub mod conn;
#[cfg(feature = "federation")]
pub mod federation;
pub mod pool;
pub mod sql_table;
