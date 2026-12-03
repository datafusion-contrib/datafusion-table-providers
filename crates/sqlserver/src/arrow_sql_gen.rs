// TDS-to-Arrow type mapping and row conversion utilities for SQL Server.
// Translates Tiberius `ColumnType` metadata into Arrow `DataType` definitions
// and converts TDS result rows into Arrow `RecordBatch` chunks.

use std::sync::Arc;

use arrow::{
    array::{
        ArrayBuilder, ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
        Decimal256Builder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
        Int64Builder, NullBuilder, RecordBatch, RecordBatchOptions, StringBuilder,
        Time64NanosecondBuilder, TimestampNanosecondBuilder, UInt8Builder,
    },
    datatypes::{DataType, Field, SchemaRef, TimeUnit, i256},
};

use bigdecimal::{BigDecimal, ToPrimitive, num_bigint};
use chrono::Timelike;
use datafusion_table_providers_common::sql::arrow_sql_gen::arrow::map_data_type_to_array_builder_optional;
use snafu::prelude::*;
use tiberius::{ColumnType, Row, error::Error as TiberiusError};

macro_rules! handle_primitive_type {
    ($builder:expr, $type:expr, $builder_ty:ty, $value_ty:ty, $row:expr, $index:expr, $column_name:expr) => {{
        let Some(builder) = $builder else {
            return NoBuilderForIndexSnafu { index: $index }.fail();
        };
        let Some(builder) = builder.as_any_mut().downcast_mut::<$builder_ty>() else {
            return FailedToDowncastBuilderSnafu {
                sqlserver_type: format!("{:?}", $type),
            }
            .fail();
        };
        let v = $row
            .try_get::<$value_ty, usize>($index)
            .context(FailedToGetRowValueSnafu {
                column: $column_name,
                sqlserver_type: $type,
            })?;

        match v {
            Some(v) => builder.append_value(v),
            None => builder.append_null(),
        }
    }};
}
/// Errors encountered while converting SQL Server TDS rows into Arrow record batches.
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to build record batch: {source}"))]
    FailedToBuildRecordBatch { source: arrow::error::ArrowError },

    #[snafu(display("No builder for index: {index}"))]
    NoBuilderForIndex { index: usize },

    #[snafu(display("No arrow field for index: {index}"))]
    NoArrowFieldForIndex { index: usize },

    #[snafu(display("Failed to downcast builder for type: {sqlserver_type}"))]
    FailedToDowncastBuilder { sqlserver_type: String },

    #[snafu(display("Failed to get row value for column: {column} with type: {sqlserver_type:?}"))]
    FailedToGetRowValue {
        column: String,
        sqlserver_type: ColumnType,
        source: TiberiusError,
    },

    #[snafu(display("Failed to convert BigDecimal {big_decimal} to i128"))]
    FailedToConvertBigDecimalToI128 { big_decimal: BigDecimal },

    #[snafu(display("Unsupported SQL Server column type: {sqlserver_type}"))]
    UnsupportedColumnType { sqlserver_type: String },

    #[snafu(display("Field {field_name} not found in result"))]
    FieldNotFoundInResult { field_name: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Converts a slice of SQL Server TDS [`Row`]s into an Apache Arrow [`RecordBatch`].
///
/// Assumes all rows conform to the same column layout. When `projected_schema` is supplied,
/// the resulting batch columns are aligned to match the projected schema field ordering.
///
/// # Parameters
/// - `rows`: Slice of TDS result rows returned by Tiberius.
/// - `projected_schema`: Optional expected Arrow schema to project and align against.
///
/// # Returns
/// An Arrow [`RecordBatch`] containing the columnar representation of `rows`.
///
/// # Errors
/// Returns [`Error`] if builder downcasting, value extraction, or record batch creation fails.
pub fn rows_to_arrow(rows: &[Row], projected_schema: &Option<SchemaRef>) -> Result<RecordBatch> {
    let mut arrow_fields: Vec<Option<Field>> = Vec::new();
    let mut arrow_columns_builders: Vec<Option<Box<dyn ArrayBuilder>>> = Vec::new();
    let mut column_types: Vec<ColumnType> = Vec::new();
    let mut column_names: Vec<String> = Vec::new();

    if !rows.is_empty() {
        let row = &rows[0];
        for column in row.columns().iter() {
            let column_name = column.name();
            let column_type = column.column_type();

            let (decimal_precision, decimal_scale) = match column_type {
                ColumnType::Decimaln | ColumnType::Numericn => projected_schema
                    .as_ref()
                    .and_then(|s| get_decimal_column_precision_and_scale(column_name, s))
                    .map(|(p, s)| (Some(p), Some(s)))
                    .unwrap_or((Some(38), Some(0))),
                _ => (None, None),
            };

            let data_type = map_column_to_data_type(column_type, decimal_precision, decimal_scale);

            arrow_fields.push(
                data_type
                    .clone()
                    .map(|dt| Field::new(column_name, dt, true)),
            );
            arrow_columns_builders
                .push(map_data_type_to_array_builder_optional(data_type.as_ref()));
            column_types.push(column_type);
            column_names.push(column_name.to_string());
        }
    }

    for row in rows {
        for (i, sqlserver_type) in column_types.iter().enumerate() {
            let Some(builder) = arrow_columns_builders.get_mut(i) else {
                return NoBuilderForIndexSnafu { index: i }.fail();
            };

            let column_name = column_names.get(i).cloned().unwrap_or_default();

            match *sqlserver_type {
                ColumnType::Null => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<NullBuilder>() else {
                        return FailedToDowncastBuilderSnafu {
                            sqlserver_type: format!("{sqlserver_type:?}"),
                        }
                        .fail();
                    };
                    builder.append_null();
                }
                column_type @ (ColumnType::Bit | ColumnType::Bitn) => {
                    handle_primitive_type!(
                        builder,
                        column_type,
                        BooleanBuilder,
                        bool,
                        row,
                        i,
                        column_name
                    );
                }
                ColumnType::Int1 => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Int1,
                        UInt8Builder,
                        u8,
                        row,
                        i,
                        column_name
                    );
                }
                ColumnType::Int2 => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Int2,
                        Int16Builder,
                        i16,
                        row,
                        i,
                        column_name
                    );
                }
                ColumnType::Int4 => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Int4,
                        Int32Builder,
                        i32,
                        row,
                        i,
                        column_name
                    );
                }
                ColumnType::Int8 => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Int8,
                        Int64Builder,
                        i64,
                        row,
                        i,
                        column_name
                    );
                }
                // Fallback for variable-length integer container (INTN) in the rare event
                // Tiberius does not normalize it to Int1/Int2/Int4/Int8 (e.g. non-standard wire length).
                // Decoded as i64 to safely accommodate integers up to 8 bytes.
                ColumnType::Intn => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Intn,
                        Int64Builder,
                        i64,
                        row,
                        i,
                        column_name
                    );
                }
                ColumnType::Float4 => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Float4,
                        Float32Builder,
                        f32,
                        row,
                        i,
                        column_name
                    );
                }
                column_type @ (ColumnType::Float8 | ColumnType::Money | ColumnType::Money4) => {
                    handle_primitive_type!(
                        builder,
                        column_type,
                        Float64Builder,
                        f64,
                        row,
                        i,
                        column_name
                    );
                }
                // Fallback for variable-length float container (FLOATN) in the rare event
                // Tiberius does not normalize it to Float4/Float8 (e.g. non-standard wire length).
                // Decoded as f64 to safely accommodate 4 or 8-byte floating point values.
                ColumnType::Floatn => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Floatn,
                        Float64Builder,
                        f64,
                        row,
                        i,
                        column_name
                    );
                }
                column_type @ (ColumnType::Decimaln | ColumnType::Numericn) => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };

                    let arrow_field = match arrow_fields.get(i) {
                        Some(Some(field)) => field,
                        _ => return NoArrowFieldForIndexSnafu { index: i }.fail(),
                    };

                    match arrow_field.data_type() {
                        DataType::Decimal128(_, target_scale) => {
                            let Some(builder) =
                                builder.as_any_mut().downcast_mut::<Decimal128Builder>()
                            else {
                                return FailedToDowncastBuilderSnafu {
                                    sqlserver_type: format!("{column_type:?}"),
                                }
                                .fail();
                            };

                            let val = row.try_get::<BigDecimal, usize>(i).context(
                                FailedToGetRowValueSnafu {
                                    column: column_name,
                                    sqlserver_type: column_type,
                                },
                            )?;

                            let Some(val) = val else {
                                builder.append_null();
                                continue;
                            };

                            let Some(val_i128) = to_decimal_128(&val, *target_scale as i64) else {
                                return FailedToConvertBigDecimalToI128Snafu { big_decimal: val }
                                    .fail();
                            };

                            builder.append_value(val_i128);
                        }
                        DataType::Decimal256(_, _) => {
                            let Some(builder) =
                                builder.as_any_mut().downcast_mut::<Decimal256Builder>()
                            else {
                                return FailedToDowncastBuilderSnafu {
                                    sqlserver_type: format!("{column_type:?}"),
                                }
                                .fail();
                            };

                            let val = row.try_get::<BigDecimal, usize>(i).context(
                                FailedToGetRowValueSnafu {
                                    column: column_name,
                                    sqlserver_type: column_type,
                                },
                            )?;

                            let Some(val) = val else {
                                builder.append_null();
                                continue;
                            };

                            let val_i256 = to_decimal_256(&val);

                            builder.append_value(val_i256);
                        }
                        _ => unreachable!(),
                    }
                }
                column_type @ (ColumnType::BigVarChar
                | ColumnType::BigChar
                | ColumnType::NVarchar
                | ColumnType::NChar
                | ColumnType::Text
                | ColumnType::NText
                | ColumnType::Xml) => {
                    handle_primitive_type!(
                        builder,
                        column_type,
                        StringBuilder,
                        &str,
                        row,
                        i,
                        column_name
                    );
                }

                // 2. All binary columns (VARBINARY, BINARY, IMAGE)
                column_type @ (ColumnType::BigVarBin
                | ColumnType::BigBinary
                | ColumnType::Image) => {
                    handle_primitive_type!(
                        builder,
                        column_type,
                        BinaryBuilder,
                        &[u8],
                        row,
                        i,
                        column_name
                    );
                }

                // 3. GUID (UNIQUEIDENTIFIER)
                ColumnType::Guid => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<StringBuilder>() else {
                        return FailedToDowncastBuilderSnafu {
                            sqlserver_type: format!("{:?}", ColumnType::Guid),
                        }
                        .fail();
                    };

                    let v = row.try_get::<tiberius::Uuid, usize>(i).context(
                        FailedToGetRowValueSnafu {
                            column: column_name,
                            sqlserver_type: ColumnType::Guid,
                        },
                    )?;

                    match v {
                        Some(uuid) => builder.append_value(uuid.to_string()),
                        None => builder.append_null(),
                    }
                }
                ColumnType::Daten => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder.as_any_mut().downcast_mut::<Date32Builder>() else {
                        return FailedToDowncastBuilderSnafu {
                            sqlserver_type: format!("{:?}", ColumnType::Daten),
                        }
                        .fail();
                    };

                    let v = row.try_get::<chrono::NaiveDate, usize>(i).context(
                        FailedToGetRowValueSnafu {
                            column: column_name,
                            sqlserver_type: ColumnType::Daten,
                        },
                    )?;

                    match v {
                        Some(v) => {
                            // Days since Unix epoch (1970-01-01)
                            let days = v
                                .signed_duration_since(
                                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
                                )
                                .num_days();
                            builder.append_value(days as i32);
                        }
                        None => builder.append_null(),
                    }
                }

                ColumnType::Timen => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<Time64NanosecondBuilder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            sqlserver_type: format!("{:?}", ColumnType::Timen),
                        }
                        .fail();
                    };

                    let v = row.try_get::<chrono::NaiveTime, usize>(i).context(
                        FailedToGetRowValueSnafu {
                            column: column_name,
                            sqlserver_type: ColumnType::Timen,
                        },
                    )?;

                    match v {
                        Some(value) => {
                            let nanos = i64::from(value.num_seconds_from_midnight())
                                * 1_000_000_000
                                + i64::from(value.nanosecond());
                            builder.append_value(nanos);
                        }
                        None => builder.append_null(),
                    }
                }

                column_type @ (ColumnType::Datetime
                | ColumnType::Datetime4
                | ColumnType::Datetimen
                | ColumnType::Datetime2) => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<TimestampNanosecondBuilder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            sqlserver_type: format!("{column_type:?}"),
                        }
                        .fail();
                    };

                    let v = row.try_get::<chrono::NaiveDateTime, usize>(i).context(
                        FailedToGetRowValueSnafu {
                            column: column_name,
                            sqlserver_type: column_type,
                        },
                    )?;

                    match v {
                        Some(v) => {
                            if let Some(nanos) = v.and_utc().timestamp_nanos_opt() {
                                builder.append_value(nanos);
                            } else {
                                builder.append_null();
                            }
                        }
                        None => builder.append_null(),
                    }
                }

                ColumnType::DatetimeOffsetn => {
                    let Some(builder) = builder else {
                        return NoBuilderForIndexSnafu { index: i }.fail();
                    };
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<TimestampNanosecondBuilder>()
                    else {
                        return FailedToDowncastBuilderSnafu {
                            sqlserver_type: format!("{:?}", ColumnType::DatetimeOffsetn),
                        }
                        .fail();
                    };

                    let v = row
                        .try_get::<chrono::DateTime<chrono::FixedOffset>, usize>(i)
                        .context(FailedToGetRowValueSnafu {
                            column: column_name,
                            sqlserver_type: ColumnType::DatetimeOffsetn,
                        })?;

                    match v {
                        Some(v) => {
                            if let Some(nanos) = v.to_utc().timestamp_nanos_opt() {
                                builder.append_value(nanos);
                            } else {
                                builder.append_null();
                            }
                        }
                        None => builder.append_null(),
                    }
                }
                // Unsupported dynamic, CLR, or spatial types (Udt covers GEOMETRY, GEOGRAPHY,
                // HIERARCHYID, and custom .NET classes; SSVariant covers polymorphic sql_variant).
                ColumnType::Udt | ColumnType::SSVariant => {
                    return UnsupportedColumnTypeSnafu {
                        sqlserver_type: format!("{sqlserver_type:?}"),
                    }
                    .fail();
                }
            }
        }
    }

    let columns = arrow_columns_builders
        .into_iter()
        .filter_map(|builder| builder.map(|mut b| b.finish()))
        .collect::<Vec<ArrayRef>>();
    let arrow_fields = arrow_fields.into_iter().flatten().collect::<Vec<Field>>();
    let options = &RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let batch = RecordBatch::try_new_with_options(
        Arc::new(arrow::datatypes::Schema::new(arrow_fields)),
        columns,
        options,
    )
    .map_err(|err| Error::FailedToBuildRecordBatch { source: err })?;

    // When SqlTable is created with new_with_schema, the projected schema field
    // order may differ from SQL Server's physical column order. Reorder the result
    // columns to match the projected schema. After upgrading to DataFusion 52,
    // the new BatchCoalescer assumes column order matches the plan schema and
    // panics on type mismatch.
    if let Some(schema) = projected_schema {
        let batch_schema = batch.schema();

        let needs_reorder = schema.fields().len() != batch_schema.fields().len()
            || schema
                .fields()
                .iter()
                .zip(batch_schema.fields())
                .any(|(expected, actual)| expected.name() != actual.name());

        if needs_reorder {
            let mut reordered_columns = Vec::with_capacity(schema.fields().len());
            let mut reordered_fields = Vec::with_capacity(schema.fields().len());

            for field in schema.fields() {
                let idx = batch_schema.index_of(field.name()).map_err(|_| {
                    Error::FieldNotFoundInResult {
                        field_name: field.name().clone(),
                    }
                })?;

                reordered_columns.push(batch.column(idx).clone());
                reordered_fields.push(batch_schema.field(idx).clone());
            }

            let options = &RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));

            return RecordBatch::try_new_with_options(
                Arc::new(arrow::datatypes::Schema::new(reordered_fields)),
                reordered_columns,
                options,
            )
            .map_err(|err| Error::FailedToBuildRecordBatch { source: err });
        }
    }

    Ok(batch)
}

/// Maps a Tiberius TDS [`ColumnType`] to its corresponding Arrow [`DataType`].
///
/// Handles fixed-width and variable-length SQL Server types, including unsigned
/// `TINYINT` (`Int1` -> `UInt8`), `MONEY`/`SMALLMONEY` (`Float64`, matching Tiberius
/// decoding), `DECIMAL`/`NUMERIC` with optional precision and scale, temporal types,
/// `UNIQUEIDENTIFIER` (`Utf8`), strings, and binary types.
///
/// # Parameters
/// - `column_type`: The TDS wire protocol column type reported by Tiberius.
/// - `decimal_precision`: Optional precision (`1..=38`) for `Decimaln` / `Numericn` columns.
/// - `decimal_scale`: Optional scale (`0..=precision`) for `Decimaln` / `Numericn` columns.
///
/// # Returns
/// `Some(DataType)` when a canonical Arrow mapping exists, or `None` for unsupported
/// dynamic/CLR TDS types (`Udt` and `SSVariant`).
pub fn map_column_to_data_type(
    column_type: ColumnType,
    decimal_precision: Option<u8>,
    decimal_scale: Option<i8>,
) -> Option<DataType> {
    match column_type {
        ColumnType::Null => Some(DataType::Null),
        ColumnType::Bit | ColumnType::Bitn => Some(DataType::Boolean),
        // SQL Server TINYINT is unsigned (0..=255); Tiberius decodes it as ColumnData::U8.
        ColumnType::Int1 => Some(DataType::UInt8),
        ColumnType::Int2 => Some(DataType::Int16),
        ColumnType::Int4 => Some(DataType::Int32),
        ColumnType::Int8 => Some(DataType::Int64),
        ColumnType::Float4 => Some(DataType::Float32),
        ColumnType::Float8 => Some(DataType::Float64),
        // Tiberius decodes MONEY and SMALLMONEY into ColumnData::F64.
        ColumnType::Money | ColumnType::Money4 => Some(DataType::Float64),
        ColumnType::Decimaln | ColumnType::Numericn => {
            let precision = decimal_precision.unwrap_or(38);
            let scale = decimal_scale.unwrap_or(0);
            if precision > 38 {
                Some(DataType::Decimal256(precision, scale))
            } else {
                Some(DataType::Decimal128(precision, scale))
            }
        }
        ColumnType::Daten => Some(DataType::Date32),
        ColumnType::Timen => Some(DataType::Time64(TimeUnit::Nanosecond)),
        ColumnType::Datetime
        | ColumnType::Datetime4
        | ColumnType::Datetimen
        | ColumnType::Datetime2 => Some(DataType::Timestamp(TimeUnit::Nanosecond, None)),
        ColumnType::DatetimeOffsetn => Some(DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("UTC".into()),
        )),
        ColumnType::Guid
        | ColumnType::BigVarChar
        | ColumnType::BigChar
        | ColumnType::NVarchar
        | ColumnType::NChar
        | ColumnType::Text
        | ColumnType::NText
        | ColumnType::Xml => Some(DataType::Utf8),
        ColumnType::BigVarBin | ColumnType::BigBinary | ColumnType::Image => Some(DataType::Binary),
        // Fallback for variable-length integer and float containers (INTN / FLOATN)
        // in the rare event Tiberius does not normalize them to Int1..Int8 or Float4/Float8.
        ColumnType::Intn => Some(DataType::Int64),
        ColumnType::Floatn => Some(DataType::Float64),
        // Unsupported dynamic/CLR types.
        ColumnType::Udt | ColumnType::SSVariant => None,
    }
}

fn to_decimal_128(decimal: &BigDecimal, scale: i64) -> Option<i128> {
    (decimal * 10i128.pow(scale.try_into().unwrap_or_default())).to_i128()
}

fn to_decimal_256(decimal: &BigDecimal) -> i256 {
    let (bigint_value, _) = decimal.as_bigint_and_exponent();
    let mut bigint_bytes = bigint_value.to_signed_bytes_le();

    let is_negative = bigint_value.sign() == num_bigint::Sign::Minus;
    let fill_byte = if is_negative { 0xFF } else { 0x00 };

    if bigint_bytes.len() > 32 {
        bigint_bytes.truncate(32);
    } else {
        bigint_bytes.resize(32, fill_byte);
    };

    let mut array = [0u8; 32];
    array.copy_from_slice(&bigint_bytes);

    i256::from_le_bytes(array)
}
/// Extracts decimal precision and scale from an existing Arrow schema for a given column name.
fn get_decimal_column_precision_and_scale(
    column_name: &str,
    projected_schema: &SchemaRef,
) -> Option<(u8, i8)> {
    let field = projected_schema.field_with_name(column_name).ok()?;
    match field.data_type() {
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            Some((*precision, *scale))
        }
        _ => None,
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies that supported SQL Server TDS column types map to their expected Arrow types.
    #[test]
    fn map_column_to_data_type_supported() {
        let cases = [
            (ColumnType::Null, None, None, DataType::Null),
            (ColumnType::Bit, None, None, DataType::Boolean),
            (ColumnType::Bitn, None, None, DataType::Boolean),
            (ColumnType::Int1, None, None, DataType::UInt8),
            (ColumnType::Int2, None, None, DataType::Int16),
            (ColumnType::Int4, None, None, DataType::Int32),
            (ColumnType::Int8, None, None, DataType::Int64),
            (ColumnType::Float4, None, None, DataType::Float32),
            (ColumnType::Float8, None, None, DataType::Float64),
            (ColumnType::Money, None, None, DataType::Float64),
            (ColumnType::Money4, None, None, DataType::Float64),
            (
                ColumnType::Decimaln,
                Some(18),
                Some(4),
                DataType::Decimal128(18, 4),
            ),
            (
                ColumnType::Numericn,
                None,
                None,
                DataType::Decimal128(38, 0),
            ),
            (ColumnType::Daten, None, None, DataType::Date32),
            (
                ColumnType::Timen,
                None,
                None,
                DataType::Time64(TimeUnit::Nanosecond),
            ),
            (
                ColumnType::Datetime2,
                None,
                None,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ),
            (
                ColumnType::DatetimeOffsetn,
                None,
                None,
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            ),
            (ColumnType::Guid, None, None, DataType::Utf8),
            (ColumnType::NVarchar, None, None, DataType::Utf8),
            (ColumnType::BigVarChar, None, None, DataType::Utf8),
            (ColumnType::BigVarBin, None, None, DataType::Binary),
            (ColumnType::Image, None, None, DataType::Binary),
            (ColumnType::Intn, None, None, DataType::Int64),
            (ColumnType::Floatn, None, None, DataType::Float64),
        ];

        for (col_type, precision, scale, expected) in cases {
            assert_eq!(
                map_column_to_data_type(col_type, precision, scale),
                Some(expected),
                "unexpected mapping for {col_type:?}"
            );
        }
    }

    /// Verifies that unsupported TDS column types return `None`.
    #[test]
    fn map_column_to_data_type_unsupported() {
        for col_type in [ColumnType::Udt, ColumnType::SSVariant] {
            assert_eq!(
                map_column_to_data_type(col_type, None, None),
                None,
                "expected None for unsupported column type {col_type:?}"
            );
        }
    }

    /// Verifies that converting an empty row set produces an empty RecordBatch without error.
    #[test]
    fn test_rows_to_arrow_empty() {
        let batch = rows_to_arrow(&[], &None).expect("empty rows should produce a valid batch");
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 0);
    }
}
