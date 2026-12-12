use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{RecordBatch, StringArray, UInt64Array};
use arrow::buffer::Buffer;
use arrow::datatypes::{DataType as ArrowType, Field as ArrowField, Schema, SchemaRef, TimeUnit};
use arrow::ipc::convert::fb_to_schema;
use arrow::ipc::reader::read_record_batch;
use arrow::ipc::{Message, root_as_message};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use prokrust_connector_sdk::wire::{DataType, Field, RowSchema, TypeKind};
use prokrust_connector_sdk::{Failure, Result};

pub(crate) struct Decoder {
    arrow_schema: SchemaRef,
    pub schema: RowSchema,
}

impl Decoder {
    pub fn new(serialized_schema: Bytes) -> Result<Self> {
        let (message, offset) = ipc_message(&serialized_schema)?;
        if offset != serialized_schema.len() {
            return Err(malformed_arrow());
        }
        let arrow_schema = Arc::new(fb_to_schema(
            message.header_as_schema().ok_or_else(malformed_arrow)?,
        ));
        let schema = RowSchema {
            fields: row_fields(arrow_schema.fields(), 0)?,
            ..Default::default()
        };
        if schema.fields.is_empty() {
            return Err(malformed_arrow());
        }
        Ok(Self {
            arrow_schema,
            schema,
        })
    }

    pub fn batch(&self, serialized_batch: Bytes, row_count: usize) -> Result<RecordBatch> {
        let (message, body_offset) = ipc_message(&serialized_batch)?;
        let body = Buffer::from(serialized_batch.slice(body_offset..));
        let batch = read_record_batch(
            &body,
            message
                .header_as_record_batch()
                .ok_or_else(malformed_arrow)?,
            self.arrow_schema.clone(),
            &HashMap::new(),
            None,
            &message.version(),
        )
        .map_err(|_| malformed_arrow())?;
        if batch.num_rows() != row_count {
            return Err(malformed_arrow());
        }
        Ok(batch)
    }
}

fn ipc_message(bytes: &[u8]) -> Result<(Message<'_>, usize)> {
    // Google returns individual encapsulated messages. Accept both Arrow IPC
    // prefix variants and require exactly one complete message per API field.
    let start = usize::from(bytes.starts_with(&[0xff; 4])) * 4;
    let length = bytes
        .get(start..start + 4)
        .and_then(|length| length.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(malformed_arrow)?;
    let offset = (start + 4)
        .checked_add(length as usize)
        .ok_or_else(malformed_arrow)?;
    let header = bytes.get(start + 4..offset).ok_or_else(malformed_arrow)?;
    let message = root_as_message(header).map_err(|_| malformed_arrow())?;
    if usize::try_from(message.bodyLength()).ok() != Some(bytes.len() - offset) {
        return Err(malformed_arrow());
    }
    Ok((message, offset))
}

fn row_fields(fields: &arrow::datatypes::Fields, depth: usize) -> Result<Vec<Field>> {
    let mut names = HashSet::with_capacity(fields.len());
    fields
        .iter()
        .map(|field| {
            if !names.insert(field.name()) {
                return Err(malformed_arrow());
            }
            row_field(field, depth)
        })
        .collect()
}

fn row_field(field: &ArrowField, depth: usize) -> Result<Field> {
    if depth >= 16 || field.name().is_empty() {
        return Err(malformed_arrow());
    }
    let mut result = DataType::default();
    let kind = match field.data_type() {
        ArrowType::Boolean => TypeKind::Boolean,
        ArrowType::Int64 => TypeKind::Int64,
        ArrowType::UInt64 => TypeKind::Uint64,
        ArrowType::Float64 => TypeKind::Float64,
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => TypeKind::Utf8,
        ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView => TypeKind::Binary,
        ArrowType::Date32 => TypeKind::Date32,
        ArrowType::Timestamp(TimeUnit::Microsecond, None) => TypeKind::LocalDatetimeMicros,
        ArrowType::Timestamp(TimeUnit::Microsecond, Some(zone))
            if matches!(zone.as_ref(), "UTC" | "+00:00") =>
        {
            TypeKind::TimestampMicrosUtc
        }
        ArrowType::Timestamp(TimeUnit::Nanosecond, Some(zone))
            if matches!(zone.as_ref(), "UTC" | "+00:00") =>
        {
            TypeKind::TimestampNanosUtc
        }
        ArrowType::Decimal128(precision, scale) if *scale >= 0 => {
            result.decimal_precision = Some(u32::from(*precision));
            result.decimal_scale = Some(*scale as u32);
            TypeKind::Decimal128
        }
        ArrowType::List(child) | ArrowType::LargeList(child) => {
            result.list_element = row_field(child, depth + 1)?.into();
            TypeKind::List
        }
        ArrowType::Struct(fields) => {
            result.struct_fields = row_fields(fields, depth + 1)?;
            TypeKind::Struct
        }
        _ => {
            return Err(Failure::invalid(
                "SOURCE_TYPE_UNSUPPORTED",
                "BigQuery Arrow schema contains a type unsupported by the connector protocol",
            ));
        }
    };
    result.kind = kind.into();
    Ok(Field {
        name: field.name().clone(),
        nullable: field.is_nullable(),
        r#type: result.into(),
        ..Default::default()
    })
}

pub(crate) fn logical_pair(
    batch: &RecordBatch,
    source_id: &str,
    offset: u64,
) -> Result<(Bytes, Bytes)> {
    let end = offset
        .checked_add(batch.num_rows() as u64)
        .ok_or_else(malformed_arrow)?;
    let lineage_schema = Arc::new(Schema::new(vec![
        ArrowField::new("source_id", ArrowType::Utf8, false),
        ArrowField::new("source_row", ArrowType::UInt64, false),
    ]));
    let lineage = RecordBatch::try_new(
        lineage_schema,
        vec![
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                source_id,
                batch.num_rows(),
            ))),
            Arc::new(UInt64Array::from_iter_values(offset..end)),
        ],
    )
    .map_err(|_| malformed_arrow())?;
    Ok((parquet(batch)?, parquet(&lineage)?))
}

fn parquet(batch: &RecordBatch) -> Result<Bytes> {
    let options = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(options))
        .map_err(|_| malformed_arrow())?;
    writer.write(batch).map_err(|_| malformed_arrow())?;
    writer
        .into_inner()
        .map(Bytes::from)
        .map_err(|_| malformed_arrow())
}

fn malformed_arrow() -> Failure {
    Failure::corrupted("BigQuery Arrow schema or record batch is invalid")
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow::array::Int64Array;
    use arrow::ipc::writer::{
        CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;

    #[test]
    fn independent_arrow_messages_produce_aligned_parquet_rows_and_lineage() {
        let schema = Arc::new(Schema::new(vec![ArrowField::new(
            "amount",
            ArrowType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let generator = IpcDataGenerator::default();
        let options = IpcWriteOptions::default();
        let mut dictionaries = DictionaryTracker::new(false);
        let encoded_schema =
            generator.schema_to_bytes_with_dictionary_tracker(&schema, &mut dictionaries, &options);
        let (_, encoded_batch) = generator
            .encode(
                &batch,
                &mut dictionaries,
                &options,
                &mut CompressionContext::default(),
            )
            .unwrap();
        let encode = |message| {
            let mut output = Cursor::new(Vec::new());
            write_message(&mut output, message, &options).unwrap();
            Bytes::from(output.into_inner())
        };
        let decoder = Decoder::new(encode(encoded_schema)).unwrap();
        assert_eq!(decoder.schema.fields[0].name, "amount");
        let batch = decoder.batch(encode(encoded_batch), 3).unwrap();
        let (data, lineage) = logical_pair(&batch, "source-a", 40).unwrap();
        let read = |bytes| {
            ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
        };
        let data = read(data);
        let lineage = read(lineage);
        assert_eq!(data.column(0).as_ref(), batch.column(0).as_ref());
        assert_eq!(
            lineage
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values(),
            &[40, 41, 42]
        );
    }

    #[test]
    fn rejects_big_numeric_without_lossy_conversion() {
        let field = ArrowField::new("amount", ArrowType::Decimal256(76, 38), true);
        assert_eq!(
            row_field(&field, 0).unwrap_err().reason(),
            "SOURCE_TYPE_UNSUPPORTED"
        );
    }
}
