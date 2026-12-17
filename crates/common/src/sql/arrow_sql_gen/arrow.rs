use std::sync::Arc;

use datafusion::arrow::{
    array::{
        types::Int8Type, ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Date64Builder,
        Decimal128Builder, Decimal256Builder, Decimal32Builder, Decimal64Builder,
        FixedSizeBinaryBuilder, FixedSizeListBuilder, Float32Builder, Float64Builder, Int16Builder,
        Int32Builder, Int64Builder, Int8Builder, IntervalMonthDayNanoBuilder,
        IntervalYearMonthBuilder, LargeBinaryBuilder, LargeStringBuilder, ListBuilder, NullBuilder,
        StringBuilder, StringDictionaryBuilder, StructBuilder, Time64NanosecondBuilder,
        TimestampMicrosecondBuilder, TimestampMillisecondBuilder, TimestampNanosecondBuilder,
        TimestampSecondBuilder, UInt16Builder, UInt32Builder, UInt64Builder, UInt8Builder,
    },
    datatypes::{DataType, IntervalUnit, TimeUnit, UInt16Type},
};

pub fn map_data_type_to_array_builder_optional(
    data_type: Option<&DataType>,
) -> Option<Box<dyn ArrayBuilder>> {
    data_type.map(map_data_type_to_array_builder)
}

#[allow(clippy::too_many_lines)]
pub fn map_data_type_to_array_builder(data_type: &DataType) -> Box<dyn ArrayBuilder> {
    match data_type {
        DataType::Int8 => Box::new(Int8Builder::new()),
        DataType::Int16 => Box::new(Int16Builder::new()),
        DataType::Int32 => Box::new(Int32Builder::new()),
        DataType::Int64 => Box::new(Int64Builder::new()),
        DataType::UInt8 => Box::new(UInt8Builder::new()),
        DataType::UInt16 => Box::new(UInt16Builder::new()),
        DataType::UInt32 => Box::new(UInt32Builder::new()),
        DataType::UInt64 => Box::new(UInt64Builder::new()),
        DataType::Float32 => Box::new(Float32Builder::new()),
        DataType::Float64 => Box::new(Float64Builder::new()),
        DataType::Utf8 => Box::new(StringBuilder::new()),
        DataType::LargeUtf8 => Box::new(LargeStringBuilder::new()),
        DataType::Boolean => Box::new(BooleanBuilder::new()),
        DataType::Binary => Box::new(BinaryBuilder::new()),
        DataType::LargeBinary => Box::new(LargeBinaryBuilder::new()),
        DataType::Interval(interval_unit) => match interval_unit {
            IntervalUnit::YearMonth => Box::new(IntervalYearMonthBuilder::new()),
            IntervalUnit::DayTime | IntervalUnit::MonthDayNano => {
                Box::new(IntervalMonthDayNanoBuilder::new())
            }
        },
        DataType::Decimal32(precision, scale) => Box::new(
            Decimal32Builder::new()
                .with_precision_and_scale(*precision, *scale)
                .unwrap_or_default(),
        ),
        DataType::Decimal64(precision, scale) => Box::new(
            Decimal64Builder::new()
                .with_precision_and_scale(*precision, *scale)
                .unwrap_or_default(),
        ),
        DataType::Decimal128(precision, scale) => Box::new(
            Decimal128Builder::new()
                .with_precision_and_scale(*precision, *scale)
                .unwrap_or_default(),
        ),
        DataType::Decimal256(precision, scale) => Box::new(
            Decimal256Builder::new()
                .with_precision_and_scale(*precision, *scale)
                .unwrap_or_default(),
        ),
        DataType::Timestamp(time_unit, time_zone) => match time_unit {
            TimeUnit::Microsecond => {
                Box::new(TimestampMicrosecondBuilder::new().with_timezone_opt(time_zone.clone()))
            }
            TimeUnit::Second => {
                Box::new(TimestampSecondBuilder::new().with_timezone_opt(time_zone.clone()))
            }
            TimeUnit::Millisecond => {
                Box::new(TimestampMillisecondBuilder::new().with_timezone_opt(time_zone.clone()))
            }
            TimeUnit::Nanosecond => {
                Box::new(TimestampNanosecondBuilder::new().with_timezone_opt(time_zone.clone()))
            }
        },
        DataType::Dictionary(ref key_type, ref value_type) => match (&**key_type, &**value_type) {
            (DataType::Int8, DataType::Utf8) => {
                Box::new(StringDictionaryBuilder::<Int8Type>::new())
            }
            (DataType::UInt16, DataType::Utf8) => {
                Box::new(StringDictionaryBuilder::<UInt16Type>::new())
            }
            _ => unimplemented!("Unimplemented dictionary type"),
        },
        DataType::Date32 => Box::new(Date32Builder::new()),
        DataType::Date64 => Box::new(Date64Builder::new()),
        // For time format, always use nanosecond
        DataType::Time64(TimeUnit::Nanosecond) => Box::new(Time64NanosecondBuilder::new()),
        DataType::FixedSizeBinary(s) => Box::new(FixedSizeBinaryBuilder::new(*s)),
        // We can't recursively call map_data_type_to_array_builder here because downcasting will not work if the
        // values_builder is boxed.
        DataType::List(values_field) | DataType::LargeList(values_field) => {
            // The item field is part of the list `DataType`, so the built arrays must carry the
            // requested one, extension metadata included.
            macro_rules! list {
                ($values:expr) => {
                    Box::new(ListBuilder::new($values).with_field(Arc::clone(values_field)))
                };
            }
            match values_field.data_type() {
                DataType::Int8 => list!(Int8Builder::new()),
                DataType::Int16 => list!(Int16Builder::new()),
                DataType::Int32 => list!(Int32Builder::new()),
                DataType::Int64 => list!(Int64Builder::new()),
                DataType::UInt32 => list!(UInt32Builder::new()),
                DataType::Float32 => list!(Float32Builder::new()),
                DataType::Float64 => list!(Float64Builder::new()),
                DataType::Decimal128(precision, scale) => list!(Decimal128Builder::new()
                    .with_precision_and_scale(*precision, *scale)
                    .unwrap_or_default()),
                DataType::Utf8 => list!(StringBuilder::new()),
                DataType::Boolean => list!(BooleanBuilder::new()),
                DataType::Binary => list!(BinaryBuilder::new()),
                DataType::FixedSizeBinary(size) => list!(FixedSizeBinaryBuilder::new(*size)),
                // List of struct (e.g. PostgreSQL composite arrays). The list values
                // builder must be a concrete `StructBuilder` (not a boxed `dyn
                // ArrayBuilder`) so callers can downcast to `ListBuilder<StructBuilder>`;
                // its inner field builders are themselves boxed, which `StructBuilder`
                // expects.
                DataType::Struct(struct_fields) => {
                    let field_builders = struct_fields
                        .iter()
                        .map(|f| map_data_type_to_array_builder(f.data_type()))
                        .collect();
                    list!(StructBuilder::new(struct_fields.clone(), field_builders))
                }
                _ => unimplemented!("Unsupported list value data type {:?}", data_type),
            }
        }
        DataType::FixedSizeList(values_field, size) => {
            macro_rules! fixed_size_list {
                ($values:expr) => {
                    Box::new(
                        FixedSizeListBuilder::new($values, *size)
                            .with_field(Arc::clone(values_field)),
                    )
                };
            }
            match values_field.data_type() {
                DataType::Int8 => fixed_size_list!(Int8Builder::new()),
                DataType::Int16 => fixed_size_list!(Int16Builder::new()),
                DataType::Int32 => fixed_size_list!(Int32Builder::new()),
                DataType::Int64 => fixed_size_list!(Int64Builder::new()),
                DataType::UInt32 => fixed_size_list!(UInt32Builder::new()),
                DataType::Float32 => fixed_size_list!(Float32Builder::new()),
                DataType::Float64 => fixed_size_list!(Float64Builder::new()),
                DataType::Utf8 => fixed_size_list!(StringBuilder::new()),
                DataType::Boolean => fixed_size_list!(BooleanBuilder::new()),
                _ => unimplemented!("Unsupported list value data type {:?}", data_type),
            }
        }
        DataType::Null => Box::new(NullBuilder::new()),
        DataType::Struct(fields) => {
            let mut field_builders = Vec::with_capacity(fields.len());
            for field in fields {
                field_builders.push(map_data_type_to_array_builder(field.data_type()));
            }
            Box::new(StructBuilder::new(fields.clone(), field_builders))
        }
        _ => unimplemented!("Unsupported data type {:?}", data_type),
    }
}
