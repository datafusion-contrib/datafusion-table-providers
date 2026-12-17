use crate::{arrow_record_batch_gen::*, docker::ContainerManager};
use arrow::{
    array::{
        Array, Decimal128Array, Decimal128Builder, FixedSizeBinaryArray, Int32Array, Int64Array,
        ListArray, ListBuilder, RecordBatch, StringArray, StringBuilder, StructArray, UInt64Array,
    },
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use arrow_schema::extension::{ExtensionType, Json, Uuid};
use datafusion::logical_expr::CreateExternalTable;
use datafusion::physical_plan::collect;
use datafusion::{catalog::TableProvider, execution::context::SessionContext};
use datafusion::{catalog::TableProviderFactory, logical_expr::dml::InsertOp};
use datafusion::{
    common::{Constraints, TableReference, ToDFSchema},
    datasource::memory::MemorySourceConfig,
};

use datafusion_federation::schema_cast::record_convert::try_cast_to;

use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::{
    postgres::{DynPostgresConnectionPool, PostgresTableProviderFactory},
    sql::{db_connection_pool::dbconnection::AsyncDbConnection, sql_provider_datafusion::SqlTable},
    UnsupportedTypeAction,
};

use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion_table_providers_postgres::PostgresTableFactory;
use linktime::{ctor, dtor};
use rstest::rstest;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

mod common;
mod schema;

async fn arrow_postgres_round_trip(
    port: u16,
    arrow_record: RecordBatch,
    source_schema: SchemaRef,
    table_name: &str,
) {
    let factory = PostgresTableProviderFactory::new();
    let ctx = SessionContext::new();
    let cmd = CreateExternalTable {
        schema: Arc::new(arrow_record.schema().to_dfschema().expect("to df schema")),
        name: table_name.into(),
        locations: vec![],
        file_type: "".to_string(),
        table_partition_cols: vec![],
        if_not_exists: false,
        definition: None,
        order_exprs: vec![],
        unbounded: false,
        options: common::get_pg_params(port),
        constraints: Constraints::default(),
        column_defaults: HashMap::new(),
        temporary: false,
        or_replace: false,
    };
    let table_provider = factory
        .create(&ctx.state(), &cmd)
        .await
        .expect("table provider created");

    let ctx = SessionContext::new();
    let mem_exec = MemorySourceConfig::try_new_exec(
        &[vec![arrow_record.clone()]],
        arrow_record.schema(),
        None,
    )
    .expect("memory exec created");
    let insert_plan = table_provider
        .insert_into(&ctx.state(), mem_exec, InsertOp::Append)
        .await
        .expect("insert plan created");

    let _ = collect(insert_plan, ctx.task_ctx())
        .await
        .expect("insert done");
    ctx.register_table(table_name, table_provider)
        .expect("Table should be registered");
    let sql = format!("SELECT * FROM {table_name}");
    let df = ctx
        .sql(&sql)
        .await
        .expect("DataFrame should be created from query");

    let record_batch = df.collect().await.expect("RecordBatch should be collected");

    tracing::debug!("Original Arrow Record Batch: {:?}", arrow_record.columns());
    tracing::debug!(
        "Postgres returned Record Batch: {:?}",
        record_batch[0].columns()
    );

    let casted_result =
        try_cast_to(record_batch[0].clone(), source_schema).expect("Failed to cast record batch");

    // Check results
    assert_eq!(record_batch.len(), 1);
    assert_eq!(record_batch[0].num_rows(), arrow_record.num_rows());
    assert_eq!(record_batch[0].num_columns(), arrow_record.num_columns());

    assert_eq!(arrow_record, casted_result);
}

static CONTAINER_MANAGER_INSTANCE: Mutex<Option<ContainerManager>> = Mutex::new(None);

/// Locks the shared container manager, ignoring poisoning so one failed test
/// does not cascade into every other test that needs the container.
fn lock_container_manager() -> std::sync::MutexGuard<'static, Option<ContainerManager>> {
    CONTAINER_MANAGER_INSTANCE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

#[ctor(unsafe)]
fn global_setup() {
    let mut guard = lock_container_manager();
    *guard = Some(ContainerManager::default());
}

#[dtor(unsafe)]
fn global_teardown() {
    let mut guard = CONTAINER_MANAGER_INSTANCE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(container_manager) = guard.take() {
        drop(container_manager);
    }
}

#[rstest]
#[case::binary(get_arrow_binary_record_batch(), "binary")]
#[case::int(get_arrow_int_record_batch(), "int")]
#[case::float(get_arrow_float_record_batch(), "float")]
#[case::utf8(get_arrow_utf8_record_batch(), "utf8")]
#[case::time(get_arrow_time_record_batch(), "time")]
#[case::timestamp(get_arrow_timestamp_record_batch(), "timestamp")]
#[case::date(get_arrow_date_record_batch(), "date")]
#[case::struct_type(get_arrow_struct_record_batch(), "struct")]
#[case::decimal(get_arrow_decimal_record_batch(), "decimal")]
#[case::interval(get_arrow_interval_record_batch(), "interval")]
#[case::duration(get_arrow_duration_record_batch(), "duration")]
#[case::list(get_arrow_list_record_batch(), "list")]
#[case::null(get_arrow_null_record_batch(), "null")]
#[case::bytea_array(get_arrow_bytea_array_record_batch(), "bytea_array")]
#[case::uuid(get_arrow_uuid_record_batch(), "uuid")]
#[test_log::test(tokio::test)]
async fn test_arrow_postgres_roundtrip(
    #[case] arrow_result: (RecordBatch, SchemaRef),
    #[case] table_name: &str,
) {
    run_arrow_postgres_roundtrip(arrow_result, table_name).await;
}

// Holding the lock while starting the container keeps tests from starting it concurrently.
#[allow(clippy::await_holding_lock)]
async fn run_arrow_postgres_roundtrip(arrow_result: (RecordBatch, SchemaRef), table_name: &str) {
    let mut guard = lock_container_manager();
    let container_manager = guard.as_mut().unwrap();
    container_manager
        .start_container(common::start_postgres_docker_container)
        .await;

    arrow_postgres_round_trip(
        container_manager.port,
        arrow_result.0,
        arrow_result.1,
        &format!("{table_name}_types"),
    )
    .await;
}

#[rstest]
#[test_log::test(tokio::test)]
// Holding the lock while starting the container keeps tests from starting it concurrently.
#[allow(clippy::await_holding_lock)]
async fn test_arrow_postgres_one_way() {
    let port = {
        let mut guard = lock_container_manager();
        let container_manager = guard.as_mut().unwrap();
        container_manager
            .start_container(common::start_postgres_docker_container)
            .await;
        container_manager.port
    };

    test_postgres_enum_type(port).await;
    test_postgres_numeric_type(port).await;
    test_postgres_numeric_array_type(port).await;
    test_postgres_varchar_array_type(port).await;
    test_postgres_jsonb_type(port).await;
    test_postgres_json_type(port).await;
    test_postgres_json_array_type(port).await;
    test_postgres_uuid_type(port).await;
    test_postgres_jsonb_list_struct_with_projected_schema(port).await;
    test_postgres_json_list_struct_with_projected_schema(port).await;
    test_postgres_composite_array_list_struct(port).await;
    test_postgres_sort_limit(port).await;
    test_postgres_unconstrained_numeric_precision(port).await;
    test_postgres_limit_pushdown(port).await;
    test_postgres_connection_pool_with_schema(port).await;
    test_postgres_delete_from(port).await;
    test_postgres_update(port).await;
    test_postgres_update_and_delete_without_a_filter(port).await;
}

#[test_log::test(tokio::test)]
async fn test_postgres_abandoned_stream_cancels_query() {
    use datafusion_table_providers::util::secrets::to_secret_map;
    use futures::StreamExt;
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    let port = {
        let mut guard = lock_container_manager();
        let container_manager = guard.as_mut().unwrap();
        container_manager
            .start_container(common::start_postgres_docker_container)
            .await;
        container_manager.port
    };
    let observer_pool = common::get_postgres_connection_pool(port).await.unwrap();
    let observer = observer_pool.connect_direct().await.unwrap();
    let mut params = common::get_pg_params(port);
    params.insert("connection_pool_size".into(), "1".into());
    let pool = PostgresConnectionPool::new(to_secret_map(params))
        .await
        .unwrap();

    let conn = pool.connect_direct().await.unwrap();
    let pid: i32 = conn
        .conn
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let mut stream = timeout(
        Duration::from_secs(5),
        conn.query_arrow(
            "SELECT i FROM generate_series(1, 5000) AS i
             CROSS JOIN LATERAL pg_sleep(CASE WHEN i = 4500 THEN 60 ELSE 0 END)",
            &[],
            None,
        ),
    )
    .await
    .expect("first batch should arrive before pg_sleep finishes")
    .unwrap();
    drop(conn);
    assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 4000);
    assert!(
        timeout(Duration::from_millis(100), pool.connect_direct())
            .await
            .is_err(),
        "the live stream should keep the only pool slot checked out"
    );
    drop(stream);

    let replacement = timeout(Duration::from_secs(5), pool.connect_direct())
        .await
        .expect("the abandoned query should release the pool slot")
        .unwrap();
    let replacement_pid: i32 = replacement
        .conn
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    assert_ne!(pid, replacement_pid);
    timeout(Duration::from_secs(5), async {
        loop {
            let session_exists: bool = observer
                .conn
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
                    &[&pid],
                )
                .await
                .unwrap()
                .get(0);
            if !session_exists {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("PostgreSQL should stop the abandoned query and close its session");

    let mut completed = replacement
        .query_arrow("SELECT 1 AS value", &[], None)
        .await
        .unwrap();
    assert_eq!(completed.next().await.unwrap().unwrap().num_rows(), 1);
    drop(completed);
    drop(replacement);
    let reused = pool.connect_direct().await.unwrap();
    let reused_pid: i32 = reused
        .conn
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(replacement_pid, reused_pid);
}

/// Test PostgresTableWriter::delete_from() with a filter
async fn test_postgres_delete_from(port: u16) {
    let ctx = SessionContext::new();
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");
    seed(&pool, "dml_delete_test").await;

    let factory = PostgresTableFactory::new(Arc::new(pool));
    let provider = factory
        .read_write_table_provider(TableReference::bare("dml_delete_test"))
        .await
        .expect("a read-write provider should be built");
    ctx.register_table("dml_delete_test", provider)
        .expect("Table should be registered");

    let deleted = count_of(
        &ctx,
        "DELETE FROM dml_delete_test WHERE id > 17",
        "DELETE should execute",
    )
    .await;
    assert_eq!(deleted, 3, "ids 18, 19 and 20 are the three rows over 17");

    let left = rows_of(&ctx, "SELECT id FROM dml_delete_test").await;
    assert_eq!(
        left,
        (1..=17).collect::<Vec<i32>>(),
        "every row at or below the filter must survive; a DELETE that lost its WHERE clause would \
         report a plausible count and empty the table"
    );
}

/// Test PostgresTableWriter::update() with a filter
async fn test_postgres_update(port: u16) {
    let ctx = SessionContext::new();
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");
    seed(&pool, "dml_update_test").await;

    let factory = PostgresTableFactory::new(Arc::new(pool));
    let provider = factory
        .read_write_table_provider(TableReference::bare("dml_update_test"))
        .await
        .expect("a read-write provider should be built");
    ctx.register_table("dml_update_test", provider)
        .expect("Table should be registered");

    let updated = count_of(
        &ctx,
        "UPDATE dml_update_test SET label = 'changed', id = 99 WHERE id = 4",
        "UPDATE should execute",
    )
    .await;
    assert_eq!(updated, 1, "one row carries id 4");

    let changed = labels_of(&ctx, "SELECT label FROM dml_update_test WHERE id = 99").await;
    assert_eq!(
        changed,
        vec!["changed".to_owned()],
        "both assignments must land: the row must now carry id 99 AND the new label"
    );
    let untouched = labels_of(&ctx, "SELECT label FROM dml_update_test WHERE id = 5").await;
    assert_eq!(
        untouched,
        vec!["row-05".to_owned()],
        "a row outside the filter must be unchanged; an UPDATE that lost its WHERE clause would change \
         every row and still report a count"
    );
}

/// Test PostgresTableWriter's update() and delete_from() without filters
async fn test_postgres_update_and_delete_without_a_filter(port: u16) {
    let ctx = SessionContext::new();
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");
    seed(&pool, "dml_unfiltered_test").await;

    let factory = PostgresTableFactory::new(Arc::new(pool));
    let provider = factory
        .read_write_table_provider(TableReference::bare("dml_unfiltered_test"))
        .await
        .expect("a read-write provider should be built");
    ctx.register_table("dml_unfiltered_test", provider)
        .expect("Table should be registered");

    let updated = count_of(
        &ctx,
        "UPDATE dml_unfiltered_test SET label = 'all'",
        "an unfiltered UPDATE should execute",
    )
    .await;
    assert_eq!(
        updated, 20,
        "an UPDATE with no WHERE clause applies to every row"
    );

    let deleted = count_of(
        &ctx,
        "DELETE FROM dml_unfiltered_test",
        "an unfiltered DELETE should execute",
    )
    .await;
    assert_eq!(
        deleted, 20,
        "a DELETE with no WHERE clause applies to every row"
    );
    assert!(
        rows_of(&ctx, "SELECT id FROM dml_unfiltered_test")
            .await
            .is_empty(),
        "the table must be empty afterwards"
    );
}

/// Twenty rows, `id` 1..=20 with a matching label, in a table dropped first so a rerun starts clean.
async fn seed(pool: &PostgresConnectionPool, table: &str) {
    let db_conn = pool
        .connect_direct()
        .await
        .expect("Connection should be established");
    let _ = db_conn
        .conn
        .execute(&format!("DROP TABLE IF EXISTS {table}"), &[])
        .await
        .expect("table should be droppable");
    let _ = db_conn
        .conn
        .execute(
            &format!("CREATE TABLE {table} (id INT NOT NULL, label TEXT NOT NULL)"),
            &[],
        )
        .await
        .expect("CREATE TABLE should succeed");
    let values: Vec<String> = (1..=20).map(|i| format!("({i}, 'row-{i:02}')")).collect();
    let _ = db_conn
        .conn
        .execute(
            &format!(
                "INSERT INTO {table} (id, label) VALUES {}",
                values.join(",")
            ),
            &[],
        )
        .await
        .expect("INSERT should succeed");
}

/// The single count a DML statement answers with.
async fn count_of(ctx: &SessionContext, sql: &str, expectation: &str) -> u64 {
    let batches = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{expectation}: it would not plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{expectation}: it would not run: {error}"));
    let mut total = 0u64;
    for batch in &batches {
        let column = batch.column(0);
        if let Some(counts) = column.as_any().downcast_ref::<UInt64Array>() {
            for index in 0..counts.len() {
                total += counts.value(index);
            }
        } else if let Some(counts) = column.as_any().downcast_ref::<Int64Array>() {
            for index in 0..counts.len() {
                total += u64::try_from(counts.value(index)).unwrap_or_default();
            }
        }
    }
    total
}

/// Every `id` a query returns, ascending, so a comparison is order-independent.
async fn rows_of(ctx: &SessionContext, sql: &str) -> Vec<i32> {
    let batches = ctx
        .sql(sql)
        .await
        .expect("the read should plan")
        .collect()
        .await
        .expect("the read should run");
    let mut got = Vec::new();
    for batch in &batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column is Int32");
        for index in 0..column.len() {
            got.push(column.value(index));
        }
    }
    got.sort_unstable();
    got
}

/// Every label a query returns.
async fn labels_of(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx
        .sql(sql)
        .await
        .expect("the read should plan")
        .collect()
        .await
        .expect("the read should run");
    let mut got = Vec::new();
    for batch in &batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("label column is Utf8");
        for index in 0..column.len() {
            got.push(column.value(index).to_owned());
        }
    }
    got
}

/// A pool created with `with_schema` must return the schema provided for a table from
/// `get_schema` instead of inferring it from the database.
async fn test_postgres_connection_pool_with_schema(port: u16) {
    let table_reference = TableReference::bare("with_schema_table");

    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");
    let conn = pool.connect_direct().await.expect("connect should work");
    conn.conn
        .execute(
            "CREATE TABLE with_schema_table (id INTEGER, name TEXT)",
            &[],
        )
        .await
        .expect("table should be created");
    conn.conn
        .execute(
            "INSERT INTO with_schema_table VALUES (1, NULL), (2, 'a')",
            &[],
        )
        .await
        .expect("row should be inserted");

    // the schema is inferred from the database when none is provided
    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let conn = sqltable_pool.connect().await.expect("connect should work");
    let inferred = conn
        .as_async()
        .expect("should be async connection")
        .get_schema(&table_reference)
        .await
        .expect("schema should be inferred");
    assert_eq!(
        inferred.fields.len(),
        2,
        "There should be 2 fields in the inferred table"
    );
    let field1 = inferred.field(0);
    assert_eq!(field1.name(), "id");
    assert_eq!(field1.data_type(), &DataType::Int32);
    assert!(field1.is_nullable());
    let field2 = inferred.field(1);
    assert_eq!(field2.name(), "name");
    assert_eq!(field2.data_type(), &DataType::Utf8); // PostgresConnection::get_schema() infers it correctly
    assert!(field2.is_nullable());

    // the provided schemas are used as-is, each one for its own table
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::LargeUtf8, true),
    ]));
    // not created in the database, so its schema can only come from the pool
    let other_table_reference = TableReference::bare("other_table");
    let other_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Float64,
        true,
    )]));
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created")
        .with_schema(table_reference.clone(), Arc::clone(&schema))
        .with_schema(other_table_reference.clone(), Arc::clone(&other_schema));

    let direct_conn = pool.connect_direct().await.expect("connect should work");
    let actual = AsyncDbConnection::get_schema(&direct_conn, &table_reference)
        .await
        .expect("schema should be returned");
    assert_eq!(actual, schema);
    let actual = AsyncDbConnection::get_schema(&direct_conn, &other_table_reference)
        .await
        .expect("schema should be returned");
    assert_eq!(actual, other_schema);

    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let conn = sqltable_pool.connect().await.expect("connect should work");
    let conn = conn.as_async().expect("should be async connection");
    let actual = conn
        .get_schema(&table_reference)
        .await
        .expect("schema should be returned");
    assert_eq!(actual, schema);
    let actual = conn
        .get_schema(&other_table_reference)
        .await
        .expect("schema should be returned");
    assert_eq!(actual, other_schema);

    // the schema of a table without a provided schema is still inferred
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created")
        .with_schema(other_table_reference, other_schema);
    let direct_conn = pool.connect_direct().await.expect("connect should work");
    let actual = AsyncDbConnection::get_schema(&direct_conn, &table_reference)
        .await
        .expect("schema should be inferred");
    assert_eq!(actual, inferred);
}

/// An unconstrained `numeric` column (what `max()`, `avg()` and arithmetic over `numeric`
/// return) has no fixed scale, so the Arrow column scale must not be taken from the first
/// row: every later row carrying more decimals was rounded down to it.
///
/// The fixture order matters — a whole number first, longer values after. Ordered the other
/// way round the values happen to survive even without the fix.
async fn test_postgres_unconstrained_numeric_precision(port: u16) {
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");
    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let conn = sqltable_pool.connect().await.expect("connect should work");
    let async_conn = conn.as_async().expect("should be async connection");

    // No projected schema: the scale can only come from the column itself.
    let stream = async_conn
        .query_arrow(
            "SELECT v FROM (VALUES (20::numeric),(17.685::numeric),(15.334::numeric)) t(v)",
            &[],
            None,
        )
        .await
        .expect("query should work");
    let batches: Vec<RecordBatch> = futures::StreamExt::collect::<Vec<_>>(stream)
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("batches should be readable");

    let scale: u32 = 20;
    let expected: Vec<i128> = vec![
        20 * 10i128.pow(scale),
        17_685 * 10i128.pow(scale - 3),
        15_334 * 10i128.pow(scale - 3),
    ];

    let got: Vec<i128> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("v should be Decimal128");
            assert_eq!(
                column.scale(),
                20,
                "unconstrained numeric must use the fixed default scale, not the first row's"
            );
            (0..column.len())
                .map(|i| column.value(i))
                .collect::<Vec<_>>()
        })
        .collect();

    assert_eq!(
        got, expected,
        "every numeric value must survive exactly, independent of row order"
    );
}

async fn test_postgres_sort_limit(port: u16) {
    let ctx = SessionContext::new();
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");

    let db_conn = pool
        .connect_direct()
        .await
        .expect("Connection should be established");

    // Prepare table: 20 rows with id = 1..=20.
    let _ = db_conn
        .conn
        .execute("DROP TABLE IF EXISTS sort_limit_test", &[])
        .await
        .expect("table should be droppable");
    let _ = db_conn
        .conn
        .execute(
            "CREATE TABLE sort_limit_test (id INT NOT NULL, label TEXT NOT NULL)",
            &[],
        )
        .await
        .expect("CREATE TABLE should succeed");
    let values: Vec<String> = (1..=20).map(|i| format!("({i}, 'row-{i:02}')")).collect();
    let insert_stmt = format!(
        "INSERT INTO sort_limit_test (id, label) VALUES {}",
        values.join(",")
    );
    let _ = db_conn
        .conn
        .execute(&insert_stmt, &[])
        .await
        .expect("INSERT should succeed");

    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let table = SqlTable::new("postgres", &sqltable_pool, "sort_limit_test")
        .await
        .expect("Table should be created");
    ctx.register_table("sort_limit_test", Arc::new(table))
        .expect("Table should be registered");

    // 1. ORDER BY DESC + LIMIT 5 must return exactly 5 rows, top-down.
    let df = ctx
        .sql("SELECT id FROM sort_limit_test ORDER BY id DESC LIMIT 5")
        .await
        .expect("SQL should parse");
    let batches = df.collect().await.expect("query should succeed");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5, "LIMIT 5 must return exactly 5 rows");
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("id column is Int32");
    let got: Vec<i32> = (0..col.len()).map(|i| col.value(i)).collect();
    assert_eq!(got, vec![20, 19, 18, 17, 16]);

    // 2. ORDER BY + LIMIT with WHERE.
    let df = ctx
        .sql("SELECT id FROM sort_limit_test WHERE id > 10 ORDER BY id ASC LIMIT 3")
        .await
        .expect("SQL should parse");
    let batches = df.collect().await.expect("query should succeed");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3);
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let got: Vec<i32> = (0..col.len()).map(|i| col.value(i)).collect();
    assert_eq!(got, vec![11, 12, 13]);

    // 3. Bare LIMIT (no ORDER BY) must still cap rows.
    let df = ctx
        .sql("SELECT id FROM sort_limit_test LIMIT 7")
        .await
        .expect("SQL should parse");
    let batches = df.collect().await.expect("query should succeed");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 7);
}

/// The `PostgresTableWriter` must report the read provider's filter support,
/// otherwise DataFusion keeps the filter above the scan and cannot push the
/// LIMIT down into the generated SQL.
async fn test_postgres_limit_pushdown(port: u16) {
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");

    let db_conn = pool
        .connect_direct()
        .await
        .expect("Connection should be established");

    let table_name = "limit_pushdown";
    // Prepare table: 20 rows with id = 1..=20.
    let _ = db_conn
        .conn
        .execute(&format!("DROP TABLE IF EXISTS {table_name}"), &[])
        .await
        .expect("table should be droppable");
    let _ = db_conn
        .conn
        .execute(
            &format!("CREATE TABLE {table_name} (id INT NOT NULL, label TEXT NOT NULL)"),
            &[],
        )
        .await
        .expect("CREATE TABLE should succeed");
    let values: Vec<String> = (1..=20).map(|i| format!("({i}, 'row-{i:02}')")).collect();
    let insert_stmt = format!(
        "INSERT INTO {table_name} (id, label) VALUES {}",
        values.join(",")
    );
    let _ = db_conn
        .conn
        .execute(&insert_stmt, &[])
        .await
        .expect("INSERT should succeed");

    let table_factory = PostgresTableFactory::new(Arc::new(pool));
    let table_provider = table_factory
        .read_write_table_provider(TableReference::bare(table_name))
        .await
        .expect("failed to create a table provider");

    let ctx = SessionContext::new();
    ctx.register_table(table_name, table_provider)
        .expect("Table should be registered");

    let df = ctx
        .sql(&format!("SELECT * FROM {table_name} WHERE id > 2 LIMIT 3"))
        .await
        .expect("select failed");

    let plan = df
        .create_physical_plan()
        .await
        .expect("Should create physical plan");
    let plan_str = format!(
        "{}",
        DisplayableExecutionPlan::new(plan.as_ref()).indent(true)
    );
    assert!(!plan_str.contains("LimitExec"), "{plan_str}");
    assert!(plan_str.contains("LIMIT 3"), "{plan_str}");

    let batches = df.collect().await.expect("Should collect results");
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
}

async fn test_postgres_enum_type(port: u16) {
    let extra_stmt = Some("CREATE TYPE mood AS ENUM ('happy', 'sad', 'neutral');");
    let create_table_stmt = "
    CREATE TABLE person_mood (
    mood_status mood NOT NULL
    );";

    let insert_table_stmt = "
    INSERT INTO person_mood (mood_status) VALUES ('happy'), ('sad'), ('neutral');
    ";

    let (expected_record, _) = get_arrow_dictionary_array_record_batch();

    arrow_postgres_one_way(
        port,
        "person_mood",
        create_table_stmt,
        insert_table_stmt,
        extra_stmt,
        expected_record,
        UnsupportedTypeAction::default(),
    )
    .await;
}

async fn test_postgres_numeric_type(port: u16) {
    let extra_stmt = None;
    let create_table_stmt = "
    CREATE TABLE numeric_values (
    first_column NUMERIC,  -- No precision specified
    second_column NUMERIC  -- No precision specified
);";

    let insert_table_stmt = "
    INSERT INTO numeric_values (first_column, second_column) VALUES
(1.0917217805754313, 0.00000000000000000000),
(0.97824560830666753739, 1220.9175000000000000),
(1.0917217805754313, 52.9533333333333333);
    ";

    let schema = Arc::new(Schema::new(vec![
        Field::new("first_column", DataType::Decimal128(38, 20), true),
        Field::new("second_column", DataType::Decimal128(38, 20), true),
    ]));

    let expected_record = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(
                Decimal128Array::from(vec![
                    109172178057543130000i128,
                    97824560830666753739i128,
                    109172178057543130000i128,
                ])
                .with_precision_and_scale(38, 20)
                .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![
                    0i128,
                    122091750000000000000000i128,
                    5295333333333333330000i128,
                ])
                .with_precision_and_scale(38, 20)
                .unwrap(),
            ),
        ],
    )
    .expect("Failed to created arrow record batch");

    arrow_postgres_one_way(
        port,
        "numeric_values",
        create_table_stmt,
        insert_table_stmt,
        extra_stmt,
        expected_record,
        UnsupportedTypeAction::default(),
    )
    .await;
}

async fn test_postgres_numeric_array_type(port: u16) {
    let create_table_stmt = "
    CREATE TABLE numeric_array_values (
    numeric_values NUMERIC[]
);";

    let insert_table_stmt = "
    INSERT INTO numeric_array_values (numeric_values) VALUES
(ARRAY[1.2300::NUMERIC, 42::NUMERIC, NULL::NUMERIC, -0.0045::NUMERIC]),
(NULL),
(ARRAY[]::NUMERIC[]),
(ARRAY[100.1::NUMERIC]);
    ";

    let decimal_item_type = DataType::Decimal128(38, 20);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "numeric_values",
        DataType::List(Arc::new(Field::new(
            "item",
            decimal_item_type.clone(),
            true,
        ))),
        true,
    )]));

    let mut numeric_array_builder = ListBuilder::new(
        Decimal128Builder::new()
            .with_precision_and_scale(38, 20)
            .expect("Failed to create Decimal128Builder with expected precision and scale"),
    );

    numeric_array_builder
        .values()
        .append_value(123000000000000000000);
    numeric_array_builder
        .values()
        .append_value(4200000000000000000000);
    numeric_array_builder.values().append_null();
    numeric_array_builder
        .values()
        .append_value(-450000000000000000);
    numeric_array_builder.append(true);
    numeric_array_builder.append_null();
    numeric_array_builder.append(true);
    numeric_array_builder
        .values()
        .append_value(10010000000000000000000);
    numeric_array_builder.append(true);

    let expected_record = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(numeric_array_builder.finish())],
    )
    .expect("Failed to create expected record batch for NUMERIC[]");

    arrow_postgres_one_way(
        port,
        "numeric_array_values",
        create_table_stmt,
        insert_table_stmt,
        None,
        expected_record,
        UnsupportedTypeAction::default(),
    )
    .await;
}

async fn test_postgres_varchar_array_type(port: u16) {
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");
    let conn = pool.connect_direct().await.expect("connect should work");
    let stream = conn
        .query_arrow(
            "SELECT names FROM (VALUES
                 (1, ARRAY['alpha', 'beta']::VARCHAR[]), (2, '{}'::VARCHAR[]), (3, NULL)
             ) AS t(id, names)
             ORDER BY id",
            &[],
            None,
        )
        .await
        .expect("VARCHAR[] query should work");
    let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(stream)
        .await
        .expect("batches should be readable");

    let mut names = ListBuilder::new(StringBuilder::new());
    names.append_value([Some("alpha"), Some("beta")]);
    names.append(true);
    names.append_null();
    let expected = RecordBatch::try_from_iter([("names", Arc::new(names.finish()) as _)])
        .expect("expected batch should be valid");
    assert_eq!(batches, vec![expected]);
}

async fn test_postgres_jsonb_type(port: u16) {
    let create_table_stmt = "
    CREATE TABLE jsonb_values (
        id INT PRIMARY KEY,
        data JSONB
    );";

    let insert_table_stmt = r#"
    INSERT INTO jsonb_values (id, data) VALUES
    (1, '{"name": "John", "age": 30}'),
    (2, '{"name": "Jane", "age": 25}'),
    (3, '[1, 2, 3]'),
    (4, 'null'),
    (5, '{"nested": {"key": "value"}}');
    "#;

    let expected_values: Vec<Value> = vec![
        serde_json::from_str(r#"{"name":"John","age":30}"#).unwrap(),
        serde_json::from_str(r#"{"name":"Jane","age":25}"#).unwrap(),
        serde_json::from_str("[1,2,3]").unwrap(),
        serde_json::from_str("null").unwrap(),
        serde_json::from_str(r#"{"nested":{"key":"value"}}"#).unwrap(),
    ];
    let batches = query_postgres_one_way(
        port,
        "jsonb_values",
        create_table_stmt,
        insert_table_stmt,
        None,
        UnsupportedTypeAction::String,
        Some("SELECT data FROM jsonb_values ORDER BY id"),
    )
    .await;
    assert_eq!(batches.len(), 1);

    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("column should be StringArray");

    assert_eq!(col.len(), expected_values.len());
    for (i, expected) in expected_values.iter().enumerate() {
        let actual: Value =
            serde_json::from_str(col.value(i)).expect("actual value should be valid JSON");
        assert_eq!(&actual, expected, "mismatch at row {i}");
    }
}

/// Guards that plain JSON columns (not JSONB) still round-trip as Utf8 through
/// `JsonbRawString` without the serde_json::Value intermediate.
async fn test_postgres_json_type(port: u16) {
    let create_table_stmt = "
    CREATE TABLE json_values (
        id INT PRIMARY KEY,
        data JSON
    );";

    let insert_table_stmt = r#"
    INSERT INTO json_values (id, data) VALUES
    (1, '{"name": "Alice"}'),
    (2, '[1, 2]'),
    (3, 'null');
    "#;

    let expected_values: Vec<Value> = vec![
        serde_json::from_str(r#"{"name":"Alice"}"#).unwrap(),
        serde_json::from_str("[1,2]").unwrap(),
        serde_json::from_str("null").unwrap(),
    ];
    let batches = query_postgres_one_way(
        port,
        "json_values",
        create_table_stmt,
        insert_table_stmt,
        None,
        UnsupportedTypeAction::String,
        Some("SELECT data FROM json_values ORDER BY id"),
    )
    .await;
    assert_eq!(batches.len(), 1);

    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("column should be StringArray");

    assert_eq!(col.len(), expected_values.len());
    for (i, expected) in expected_values.iter().enumerate() {
        let actual: Value =
            serde_json::from_str(col.value(i)).expect("actual value should be valid JSON");
        assert_eq!(&actual, expected, "mismatch at row {i}");
    }
}

/// `json[]` items and plain `json` columns both carry the `arrow.json` extension, in the
/// table schema and in the decoded batches alike.
async fn test_postgres_json_array_type(port: u16) {
    let create_table_stmt = "
    CREATE TABLE json_array_values (
        id INT PRIMARY KEY,
        doc JSON,
        docs JSON[]
    );";

    let insert_table_stmt = r#"
    INSERT INTO json_array_values (id, doc, docs) VALUES
    (1, '{"a": 1}', ARRAY['{"b": 2}', '[3]']::JSON[]),
    (2, NULL, NULL);
    "#;

    let batches = query_postgres_one_way(
        port,
        "json_array_values",
        create_table_stmt,
        insert_table_stmt,
        None,
        UnsupportedTypeAction::Error,
        Some("SELECT doc, docs FROM json_array_values ORDER BY id"),
    )
    .await;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];

    assert_eq!(
        batch.schema().field(0).extension_type_name(),
        Some(Json::NAME)
    );
    let DataType::List(item_field) = batch.schema().field(1).data_type().clone() else {
        panic!("json[] should map to a list");
    };
    assert_eq!(item_field.extension_type_name(), Some(Json::NAME));

    let docs = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("column should be ListArray");
    assert!(docs.is_null(1));
    let items = docs.value(0);
    let items = items
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("items should be StringArray");
    let items: Vec<Value> = items
        .iter()
        .map(|v| serde_json::from_str(v.expect("item should not be null")).unwrap())
        .collect();
    assert_eq!(items, vec![json!({"b": 2}), json!([3])]);
}

/// `uuid` columns and `uuid[]` items are read as `FixedSizeBinary(16)` with the `arrow.uuid`
/// extension, in the table schema and in the decoded batches alike.
async fn test_postgres_uuid_type(port: u16) {
    let create_table_stmt = "
    CREATE TABLE uuid_values (
        id INT PRIMARY KEY,
        u UUID,
        us UUID[]
    );";

    let insert_table_stmt = "
    INSERT INTO uuid_values (id, u, us) VALUES
    (1, '8f2bfa59-4e30-4b0a-8b9a-3c1e26f9a0b1',
        ARRAY['e9c0b2a0-6c1e-11ee-8c99-0242ac120002', NULL]::UUID[]),
    (2, NULL, NULL);
    ";

    let batches = query_postgres_one_way(
        port,
        "uuid_values",
        create_table_stmt,
        insert_table_stmt,
        None,
        UnsupportedTypeAction::Error,
        Some("SELECT u, us FROM uuid_values ORDER BY id"),
    )
    .await;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];

    let schema = batch.schema();
    assert_eq!(schema.field(0).data_type(), &DataType::FixedSizeBinary(16));
    assert_eq!(schema.field(0).extension_type_name(), Some(Uuid::NAME));
    let DataType::List(item_field) = schema.field(1).data_type().clone() else {
        panic!("uuid[] should map to a list");
    };
    assert_eq!(item_field.data_type(), &DataType::FixedSizeBinary(16));
    assert_eq!(item_field.extension_type_name(), Some(Uuid::NAME));

    let u = batch
        .column(0)
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .expect("column should be FixedSizeBinaryArray");
    assert_eq!(
        u.value(0),
        0x8f2bfa59_4e30_4b0a_8b9a_3c1e26f9a0b1_u128.to_be_bytes()
    );
    assert!(u.is_null(1));

    let us = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("column should be ListArray");
    assert!(us.is_null(1));
    let items = us.value(0);
    let items = items
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .expect("items should be FixedSizeBinaryArray");
    assert_eq!(items.len(), 2);
    assert_eq!(
        items.value(0),
        0xe9c0b2a0_6c1e_11ee_8c99_0242ac120002_u128.to_be_bytes()
    );
    assert!(items.is_null(1));

    // A schema declaring the columns as strings keeps reading them as strings.
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");
    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let string_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("u", DataType::Utf8, true),
        Field::new(
            "us",
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        ),
    ]));
    let table = SqlTable::new_with_schema("postgres", &sqltable_pool, string_schema, "uuid_values");
    let ctx = SessionContext::new();
    ctx.register_table("uuid_values", Arc::new(table))
        .expect("Table should be registered");
    let batches = ctx
        .sql("SELECT u, us FROM uuid_values ORDER BY id")
        .await
        .expect("DataFrame should be created from query")
        .collect()
        .await
        .expect("RecordBatch should be collected");
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).extension_type_name(), None);

    let u = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("column should be StringArray");
    assert_eq!(u.value(0), "8f2bfa59-4e30-4b0a-8b9a-3c1e26f9a0b1");
    assert!(u.is_null(1));

    let us = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("column should be ListArray");
    assert!(us.is_null(1));
    let items = us.value(0);
    let items = items
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("items should be StringArray");
    assert_eq!(
        items.iter().collect::<Vec<_>>(),
        vec![Some("e9c0b2a0-6c1e-11ee-8c99-0242ac120002"), None]
    );
}

async fn test_postgres_json_list_struct_projected(port: u16, sql_type: &str) {
    let table_name = format!("{sql_type}_list_struct_values").to_lowercase();

    let create_table_stmt = format!(
        "CREATE TABLE {table_name} (
            id INT PRIMARY KEY,
            data {sql_type}
        );"
    );

    let insert_table_stmt = format!(
        r#"INSERT INTO {table_name} (id, data) VALUES
            (1, '[{{"id":"u1","email":"one@example.com"}},{{"id":"u2","email":"two@example.com"}}]'),
            (2, '[]'),
            (3, null);
        "#
    );

    let ctx = SessionContext::new();

    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created")
        .with_unsupported_type_action(UnsupportedTypeAction::String);

    let db_conn = pool
        .connect_direct()
        .await
        .expect("Connection should be established");

    let _ = db_conn
        .conn
        .execute(&create_table_stmt, &[])
        .await
        .expect("Postgres table should be created");

    let _ = db_conn
        .conn
        .execute(&insert_table_stmt, &[])
        .await
        .expect("Postgres table data should be inserted");

    let projected_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new(
            "data",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(
                    vec![
                        Field::new("id", DataType::Utf8, true),
                        Field::new("email", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                true,
            ))),
            true,
        ),
    ]));

    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let table = SqlTable::new_with_schema(
        "postgres",
        &sqltable_pool,
        Arc::clone(&projected_schema),
        &table_name,
    );
    ctx.register_table(table_name.as_str(), Arc::new(table))
        .expect("Table should be registered");

    let df = ctx
        .sql(&format!("SELECT id, data FROM {table_name} ORDER BY id"))
        .await
        .expect("DataFrame should be created from query");

    let record_batch = df.collect().await.expect("RecordBatch should be collected");
    assert_eq!(record_batch.len(), 1);
    assert_eq!(record_batch[0].num_rows(), 3);

    let data_col = record_batch[0]
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("data should decode to ListArray");

    assert!(!data_col.is_null(0));
    assert_eq!(data_col.value_length(0), 2);
    assert!(!data_col.is_null(1));
    assert_eq!(data_col.value_length(1), 0);
    assert!(data_col.is_null(2));

    let row_one_values = data_col.value(0);
    let row_one_struct = row_one_values
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("row 1 values should be StructArray");
    let ids = row_one_struct
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("id field should be StringArray");
    let emails = row_one_struct
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("email field should be StringArray");

    assert_eq!(ids.value(0), "u1");
    assert_eq!(ids.value(1), "u2");
    assert_eq!(emails.value(0), "one@example.com");
    assert_eq!(emails.value(1), "two@example.com");
}

/// Reads a native PostgreSQL array-of-composite column (`composite_type[]`) back as an
/// Arrow `List<Struct>`, including the empty-array and NULL cases.
async fn test_postgres_composite_array_list_struct(port: u16) {
    let table_name = "composite_array_list_struct_values".to_string();

    let create_type_stmt = "
        CREATE TYPE line_item AS (
            sku TEXT,
            qty INT,
            price DOUBLE PRECISION
        );";
    let create_table_stmt = format!(
        "CREATE TABLE {table_name} (
            id INT PRIMARY KEY,
            items line_item[]
        );"
    );
    let insert_table_stmt = format!(
        "INSERT INTO {table_name} (id, items) VALUES
            (1, ARRAY[ROW('a', 2, 9.99), ROW('b', 1, 4.50)]::line_item[]),
            (2, ARRAY[]::line_item[]),
            (3, NULL);"
    );

    let ctx = SessionContext::new();

    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created");

    let db_conn = pool
        .connect_direct()
        .await
        .expect("Connection should be established");

    // The container is shared across the module (`#[fixture] #[once]`), so make setup
    // idempotent: drop any artifacts left by a prior run before recreating them. The
    // table must go first — it depends on the composite type.
    let _ = db_conn
        .conn
        .execute(&format!("DROP TABLE IF EXISTS {table_name};"), &[])
        .await
        .expect("Existing table should be dropped");
    let _ = db_conn
        .conn
        .execute("DROP TYPE IF EXISTS line_item;", &[])
        .await
        .expect("Existing composite type should be dropped");

    let _ = db_conn
        .conn
        .execute(create_type_stmt, &[])
        .await
        .expect("Postgres composite type should be created");
    let _ = db_conn
        .conn
        .execute(&create_table_stmt, &[])
        .await
        .expect("Postgres table should be created");
    let _ = db_conn
        .conn
        .execute(&insert_table_stmt, &[])
        .await
        .expect("Postgres table data should be inserted");

    let item_struct = DataType::Struct(
        vec![
            Field::new("sku", DataType::Utf8, true),
            Field::new("qty", DataType::Int32, true),
            Field::new("price", DataType::Float64, true),
        ]
        .into(),
    );
    let expected_items_type = DataType::List(Arc::new(Field::new("item", item_struct, true)));

    // Register via `SqlTable::new` (no explicit schema) so `get_schema` auto-infers the
    // composite array as List<Struct> from the catalog, exercising the schema SQL +
    // `parse_array_type` composite-element path end to end.
    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let table = SqlTable::new("postgres", &sqltable_pool, table_name.clone())
        .await
        .expect("SqlTable should infer schema");

    let inferred = table
        .schema()
        .field_with_name("items")
        .expect("items field inferred")
        .data_type()
        .clone();
    assert_eq!(
        inferred, expected_items_type,
        "composite array should auto-infer to List<Struct>"
    );

    ctx.register_table(table_name.as_str(), Arc::new(table))
        .expect("Table should be registered");

    let df = ctx
        .sql(&format!("SELECT id, items FROM {table_name} ORDER BY id"))
        .await
        .expect("DataFrame should be created from query");

    let record_batch = df.collect().await.expect("RecordBatch should be collected");
    assert_eq!(record_batch.len(), 1);
    assert_eq!(record_batch[0].num_rows(), 3);

    let items_col = record_batch[0]
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("items should decode to ListArray");

    // row 0: two structs, row 1: empty list (not null), row 2: NULL.
    assert!(!items_col.is_null(0));
    assert_eq!(items_col.value_length(0), 2);
    assert!(!items_col.is_null(1));
    assert_eq!(items_col.value_length(1), 0);
    assert!(items_col.is_null(2));

    let row_zero = items_col.value(0);
    let structs = row_zero
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("list values should be StructArray");

    let skus = structs
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("sku field should be StringArray");
    let qtys = structs
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::Int32Array>()
        .expect("qty field should be Int32Array");
    let prices = structs
        .column(2)
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .expect("price field should be Float64Array");

    assert_eq!(skus.value(0), "a");
    assert_eq!(skus.value(1), "b");
    assert_eq!(qtys.value(0), 2);
    assert_eq!(qtys.value(1), 1);
    assert!((prices.value(0) - 9.99).abs() < f64::EPSILON);
    assert!((prices.value(1) - 4.50).abs() < f64::EPSILON);
}

async fn test_postgres_jsonb_list_struct_with_projected_schema(port: u16) {
    test_postgres_json_list_struct_projected(port, "JSONB").await;
}

async fn test_postgres_json_list_struct_with_projected_schema(port: u16) {
    test_postgres_json_list_struct_projected(port, "JSON").await;
}

/// Validates that [`PostgresConnectionPool::new_with_password_provider`] produces
/// a working pool by creating a table, inserting, and querying through the provider path.
#[rstest]
#[test_log::test(tokio::test)]
// Holding the lock while starting the container keeps tests from starting it concurrently.
#[allow(clippy::await_holding_lock)]
async fn test_password_provider_pool() {
    let port = {
        let mut guard = lock_container_manager();
        let container_manager = guard.as_mut().unwrap();
        container_manager
            .start_container(common::start_postgres_docker_container)
            .await;
        container_manager.port
    };

    let pool = common::get_postgres_pool_with_password_provider(port)
        .await
        .expect("Pool with password provider should be created");

    // Verify pool works: get a connection, create a table, insert, query
    let conn = pool
        .connect_direct()
        .await
        .expect("Connection should be established");

    conn.conn
        .execute(
            "CREATE TABLE IF NOT EXISTS password_provider_test (id INT, name TEXT)",
            &[],
        )
        .await
        .expect("Table should be created");

    conn.conn
        .execute(
            "INSERT INTO password_provider_test VALUES (1, 'hello')",
            &[],
        )
        .await
        .expect("Insert should succeed");

    let rows = conn
        .conn
        .query("SELECT id, name FROM password_provider_test", &[])
        .await
        .expect("Query should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    assert_eq!(rows[0].get::<_, String>(1), "hello");

    // Also verify it works through the SqlTable (DataFusion) path
    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let table = SqlTable::new("postgres", &sqltable_pool, "password_provider_test")
        .await
        .expect("SqlTable should be created");

    let ctx = SessionContext::new();
    ctx.register_table("password_provider_test", Arc::new(table))
        .expect("Table should be registered");

    let df = ctx
        .sql("SELECT * FROM password_provider_test")
        .await
        .expect("Query should execute");
    let batches = df.collect().await.expect("Results should be collected");

    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
}

async fn arrow_postgres_one_way(
    port: u16,
    table_name: &str,
    create_table_stmt: &str,
    insert_table_stmt: &str,
    extra_stmt: Option<&str>,
    expected_record: RecordBatch,
    unsupported_type_action: UnsupportedTypeAction,
) {
    let record_batch = query_postgres_one_way(
        port,
        table_name,
        create_table_stmt,
        insert_table_stmt,
        extra_stmt,
        unsupported_type_action,
        None,
    )
    .await;

    assert_eq!(record_batch[0], expected_record);
}

async fn query_postgres_one_way(
    port: u16,
    table_name: &str,
    create_table_stmt: &str,
    insert_table_stmt: &str,
    extra_stmt: Option<&str>,
    unsupported_type_action: UnsupportedTypeAction,
    query: Option<&str>,
) -> Vec<RecordBatch> {
    tracing::debug!("Running tests on {table_name}");
    let ctx = SessionContext::new();

    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("Postgres connection pool should be created")
        .with_unsupported_type_action(unsupported_type_action);

    let db_conn = pool
        .connect_direct()
        .await
        .expect("Connection should be established");

    if let Some(extra_stmt) = extra_stmt {
        let _ = db_conn
            .conn
            .execute(extra_stmt, &[])
            .await
            .expect("Statement should be created");
    }

    let _ = db_conn
        .conn
        .execute(create_table_stmt, &[])
        .await
        .expect("Postgres table should be created");

    let _ = db_conn
        .conn
        .execute(insert_table_stmt, &[])
        .await
        .expect("Postgres table data should be inserted");

    // Register datafusion table, test row -> arrow conversion
    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let table = SqlTable::new("postgres", &sqltable_pool, table_name)
        .await
        .expect("Table should be created");
    ctx.register_table(table_name, Arc::new(table))
        .expect("Table should be registered");
    let sql = query
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("SELECT * FROM {table_name}"));
    let df = ctx
        .sql(&sql)
        .await
        .expect("DataFrame should be created from query");

    df.collect().await.expect("RecordBatch should be collected")
}

#[rstest]
#[test_log::test(tokio::test)]
// Holding the lock while starting the container keeps tests from starting it concurrently.
#[allow(clippy::await_holding_lock)]
async fn test_postgres_io_runtime_segregation() {
    let port = {
        let mut guard = lock_container_manager();
        let container_manager = guard.as_mut().unwrap();
        container_manager
            .start_container(common::start_postgres_docker_container)
            .await;
        container_manager.port
    };

    // Create a separate IO runtime
    let io_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("IO runtime should be created");

    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("pool created")
        .with_io_runtime(io_runtime.handle().clone());

    // Verify the pool works through the IO runtime
    let sqltable_pool: Arc<DynPostgresConnectionPool> = Arc::new(pool);
    let conn = sqltable_pool.connect().await.expect("connect should work");
    let async_conn = conn.as_async().expect("should be async connection");
    // Execute a simple query to confirm IO runtime is functional
    let stream = async_conn
        .query_arrow("SELECT 1 AS val", &[], None)
        .await
        .expect("query should work");
    let batches: Vec<_> = futures::StreamExt::collect(stream).await;
    assert!(!batches.is_empty(), "should return results via IO runtime");

    io_runtime.shutdown_background();
}
