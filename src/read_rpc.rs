//! BigQuery Storage v1 ReadRows wire subset. The official client handles
//! session creation. Its gRPC transport inherits Tonic's 4 MiB response cap,
//! while Google permits 128 MiB per ReadRows response. Use a bounded direct
//! stream for this RPC and consume only fields needed by the connector.
//!
//! Wire tags follow the official googleapis Storage v1 storage.proto and
//! arrow.proto files, verified against google-cloud-bigquery 0.18.0.

use bytes::Bytes;

#[derive(prost::Message)]
pub(crate) struct ReadRowsRequest {
    #[prost(string, tag = "1")]
    pub read_stream: String,
    #[prost(int64, tag = "2")]
    pub offset: i64,
}

#[derive(prost::Message)]
pub(crate) struct ReadRowsResponse {
    #[prost(int64, tag = "6")]
    pub row_count: i64,
    #[prost(int64, optional, tag = "9")]
    pub uncompressed_byte_size: Option<i64>,
    #[prost(oneof = "Rows", tags = "3, 4")]
    pub rows: Option<Rows>,
    #[prost(oneof = "Schema", tags = "7, 8")]
    pub schema: Option<Schema>,
}

#[derive(prost::Oneof)]
pub(crate) enum Rows {
    #[prost(message, tag = "3")]
    Avro(Payload),
    #[prost(message, tag = "4")]
    Arrow(Payload),
}

#[derive(prost::Oneof)]
pub(crate) enum Schema {
    #[prost(message, tag = "7")]
    Avro(Payload),
    #[prost(message, tag = "8")]
    Arrow(Payload),
}

#[derive(prost::Message)]
pub(crate) struct Payload {
    #[prost(bytes = "bytes", tag = "1")]
    pub data: Bytes,
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn response_decodes_arrow_schema_batch_row_count_and_compression_fields() {
        // Google wire fields 2 (stats) and 5 (throttle) are skipped.
        let bytes = &[
            0x12, 0x00, 0x22, 0x05, 0x0a, 0x03, 1, 2, 3, 0x2a, 0x00, 0x30, 0x02, 0x42, 0x03, 0x0a,
            0x01, 4, 0x48, 0x00,
        ][..];
        let response = ReadRowsResponse::decode(bytes).unwrap();
        assert_eq!(response.row_count, 2);
        assert_eq!(response.uncompressed_byte_size, Some(0));
        assert!(
            matches!(response.rows, Some(Rows::Arrow(payload)) if payload.data.as_ref() == [1, 2, 3])
        );
        assert!(
            matches!(response.schema, Some(Schema::Arrow(payload)) if payload.data.as_ref() == [4])
        );
    }
}
