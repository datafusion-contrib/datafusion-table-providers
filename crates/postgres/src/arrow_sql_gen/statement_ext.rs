use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion_table_providers_common::sql::arrow_sql_gen::statement::CreateTableBuilder;
use sea_query::{ColumnType, PostgresQueryBuilder};

use crate::arrow_sql_gen::builder::TypeBuilder;
use crate::arrow_sql_gen::{get_postgres_composite_type_name, map_field_to_column_type_postgres};

/// Extends [`CreateTableBuilder`] with the ability to build a PostgreSQL-specific
/// `CREATE TABLE` statement, including any composite types (i.e. structs) that
/// need to be created ahead of the table itself.
pub trait CreateTableBuilderPostgresExt {
    fn build_postgres(self) -> Vec<String>;
}

impl CreateTableBuilderPostgresExt for CreateTableBuilder {
    fn build_postgres(self) -> Vec<String> {
        let schema = self.schema();
        let table_name = self.table_name().to_string();

        let main_table_creation = self
            .build(PostgresQueryBuilder, &|f: &Arc<Field>| -> ColumnType {
                map_field_to_column_type_postgres(f, &table_name)
            });

        // Postgres supports composite types (i.e. Structs) but needs to have the type defined first
        // https://www.postgresql.org/docs/current/rowtypes.html
        let mut creation_stmts = Vec::new();
        for field in schema.fields() {
            let DataType::Struct(struct_inner_fields) = field.data_type() else {
                continue;
            };
            let type_builder = TypeBuilder::new(
                get_postgres_composite_type_name(&table_name, field.name()),
                struct_inner_fields,
            );
            creation_stmts.push(type_builder.build());
        }

        creation_stmts.push(main_table_creation);
        creation_stmts
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;
    use arrow_schema::extension::{Json, Uuid};

    #[test]
    fn extension_fields_create_matching_columns() {
        let uuid_field = |name: &str| {
            Field::new(name, DataType::FixedSizeBinary(16), false).with_extension_type(Uuid)
        };
        let json_field = |name: &str| {
            Field::new(name, DataType::Utf8, true).with_extension_type(Json::default())
        };
        let schema = Schema::new(vec![
            uuid_field("id"),
            Field::new("bytes", DataType::FixedSizeBinary(16), true),
            Field::new("ids", DataType::List(Arc::new(uuid_field("item"))), true),
            json_field("doc"),
            Field::new("docs", DataType::List(Arc::new(json_field("item"))), true),
            Field::new("text", DataType::Utf8, true),
        ]);
        let stmts = CreateTableBuilder::new(Arc::new(schema), "extensions").build_postgres();
        assert_eq!(
            stmts,
            vec![
                r#"CREATE TABLE IF NOT EXISTS "extensions" ( "id" uuid NOT NULL, "bytes" bytea, "ids" uuid[], "doc" json, "docs" json[], "text" text )"#
            ]
        );
    }
}
