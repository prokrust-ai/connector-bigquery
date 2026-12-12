use std::fmt::{self, Debug, Formatter};
use std::time::Duration;

use bytes::Bytes;
use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider, EntityTag};
use google_cloud_bigquery::client::Read;
use google_cloud_bigquery::model::{DataFormat, ReadSession, read_session};
use google_cloud_gax::error::{Error as GaxError, rpc::Code};
use google_cloud_gax::retry_policy::NeverRetry;
use google_cloud_wkt::Timestamp;
use prokrust_connector_sdk::{AttemptContext, Failure, Result};
use reqwest::Url;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::Deserialize;
use tokio::sync::OnceCell;
use tonic::client::Grpc;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Streaming};

use crate::auth::{Source, metadata, source_unavailable};
use crate::read_rpc::{ReadRowsRequest, ReadRowsResponse};
use crate::{Config, source_changed, source_not_found};

const API_ENDPOINT: &str = "https://bigquery.googleapis.com/bigquery/v2/projects";
const READ_ENDPOINT: &str = "https://bigquerystorage.googleapis.com";
const READ_ROWS_RPC: &str = "/google.cloud.bigquery.storage.v1.BigQueryRead/ReadRows";
const MAX_READ_RESPONSE: usize = 128 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Dataset {
    pub dataset_reference: DatasetReference,
    pub location: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DatasetReference {
    pub project_id: String,
    pub dataset_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TableReference {
    pub project_id: String,
    pub dataset_id: String,
    pub table_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Table {
    pub table_reference: TableReference,
    pub location: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub creation_time: String,
    pub num_rows: Option<String>,
    pub num_bytes: Option<String>,
    pub schema: Option<TableSchema>,
}

#[derive(Deserialize)]
pub(crate) struct TableSchema {
    pub fields: Vec<TableField>,
}

#[derive(Deserialize)]
pub(crate) struct TableField {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub mode: Option<String>,
    pub precision: Option<String>,
    pub scale: Option<String>,
    #[serde(default)]
    pub fields: Vec<TableField>,
}

#[derive(Deserialize)]
pub(crate) struct TableItem {
    #[serde(rename = "tableReference")]
    pub table_reference: TableReference,
    #[serde(rename = "type")]
    pub kind: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TablePage {
    #[serde(default)]
    pub tables: Vec<TableItem>,
    pub next_page_token: Option<String>,
}

pub(crate) struct Api {
    http: Source,
    config: Config,
    project_url: Url,
    read_channel: OnceCell<Channel>,
}

impl Api {
    pub fn new(config: Config) -> Result<Self> {
        let mut project_url = Url::parse(API_ENDPOINT).expect("fixed BigQuery endpoint");
        project_url
            .path_segments_mut()
            .expect("HTTPS URL has path segments")
            .push(&config.project);
        Ok(Self {
            http: Source::new(&config)?,
            config,
            project_url,
            read_channel: OnceCell::new(),
        })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    fn resource_url(&self, path: &[&str]) -> Url {
        let mut url = self.project_url.clone();
        url.path_segments_mut()
            .expect("HTTPS URL has path segments")
            .extend(path.iter().copied());
        url
    }

    pub async fn dataset(&self, dataset: &str, context: &AttemptContext) -> Result<Dataset> {
        let request = self
            .http
            .get(self.resource_url(&["datasets", dataset]))
            .query(&[("fields", "datasetReference(projectId,datasetId),location")]);
        let result: Dataset = metadata(
            self.http.request(request, &self.config, context).await?,
            context,
        )
        .await?;
        if result.dataset_reference.project_id != self.config.project
            || result.dataset_reference.dataset_id != dataset
            || !result.location.eq_ignore_ascii_case(&self.config.location)
        {
            return Err(scope_mismatch());
        }
        Ok(result)
    }

    pub async fn tables(
        &self,
        dataset: &str,
        limit: u32,
        cursor: Option<&str>,
        context: &AttemptContext,
    ) -> Result<TablePage> {
        let mut request = self
            .http
            .get(self.resource_url(&["datasets", dataset, "tables"]))
            .query(&[
                (
                    "fields",
                    "nextPageToken,tables(tableReference(projectId,datasetId,tableId),type)",
                ),
                ("maxResults", limit.to_string().as_str()),
            ]);
        if let Some(cursor) = cursor {
            request = request.query(&[("pageToken", cursor)]);
        }
        metadata(
            self.http.request(request, &self.config, context).await?,
            context,
        )
        .await
    }

    pub async fn table(
        &self,
        dataset: &str,
        table: &str,
        context: &AttemptContext,
    ) -> Result<Table> {
        let request = self.http.get(self.resource_url(&["datasets", dataset, "tables", table])).query(&[(
            "fields",
            "tableReference(projectId,datasetId,tableId),location,type,creationTime,numRows,numBytes,schema(fields)",
        )]);
        let result: Table = metadata(
            self.http.request(request, &self.config, context).await?,
            context,
        )
        .await?;
        if result.table_reference.project_id != self.config.project
            || result.table_reference.dataset_id != dataset
            || result.table_reference.table_id != table
            || !result.location.eq_ignore_ascii_case(&self.config.location)
        {
            return Err(scope_mismatch());
        }
        if result.kind != "TABLE" {
            return Err(Failure::invalid(
                "SOURCE_TABLE_UNSUPPORTED",
                "BigQuery connector requires a native physical table",
            ));
        }
        Ok(result)
    }

    async fn read_client(&self, context: &AttemptContext) -> Result<Read> {
        let token = self.http.token(&self.config, context).await?;
        let mut value =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| source_unavailable())?;
        value.set_sensitive(true);
        Read::builder()
            .with_endpoint(READ_ENDPOINT)
            .with_credentials(Bearer { value })
            .with_retry_policy(NeverRetry)
            .with_attempt_timeout(Duration::from_secs(900))
            .build()
            .await
            .map_err(|_| source_unavailable())
    }

    pub async fn create_read_session(
        &self,
        table: &str,
        snapshot_time: Timestamp,
        projected: Vec<String>,
        max_streams: i32,
        context: &AttemptContext,
    ) -> Result<ReadSession> {
        let client = self.read_client(context).await?;
        context.source_request()?;
        let session = client
            .create_read_session()
            .set_parent(format!("projects/{}", self.config.billing_project))
            .set_read_session(
                ReadSession::new()
                    .set_data_format(DataFormat::Arrow)
                    .set_table(table)
                    .set_table_modifiers(
                        read_session::TableModifiers::new().set_snapshot_time(snapshot_time),
                    )
                    .set_read_options(
                        read_session::TableReadOptions::new().set_selected_fields(projected),
                    ),
            )
            .set_max_stream_count(max_streams)
            .send()
            .await
            .map_err(read_error)?;
        let response = serde_json::to_vec(&session)
            .map_err(|_| Failure::corrupted("invalid BigQuery session metadata"))?;
        context.source_bytes(response.len() as u64)?;
        Ok(session)
    }

    pub async fn read_rows(
        &self,
        stream: &str,
        context: &AttemptContext,
    ) -> Result<Streaming<ReadRowsResponse>> {
        let token = self.http.token(&self.config, context).await?;
        let channel = self
            .read_channel
            .get_or_try_init(|| async {
                let endpoint = Endpoint::from_static(READ_ENDPOINT)
                    .connect_timeout(Duration::from_secs(10))
                    .tls_config(ClientTlsConfig::new().with_enabled_roots())
                    .map_err(|_| source_unavailable())?;
                Ok(endpoint.connect_lazy())
            })
            .await?;
        let mut grpc = Grpc::new(channel.clone()).max_decoding_message_size(MAX_READ_RESPONSE);
        let mut request = Request::new(ReadRowsRequest {
            read_stream: stream.to_owned(),
            offset: 0,
        });
        let mut auth = format!("Bearer {token}")
            .parse::<tonic::metadata::MetadataValue<_>>()
            .map_err(|_| source_unavailable())?;
        auth.set_sensitive(true);
        let routing = format!("read_stream={stream}")
            .parse()
            .map_err(|_| source_changed())?;
        request.metadata_mut().insert("authorization", auth);
        request
            .metadata_mut()
            .insert("x-goog-request-params", routing);
        context.source_request()?;
        grpc.ready().await.map_err(|_| source_unavailable())?;
        grpc.server_streaming(
            request,
            http::uri::PathAndQuery::from_static(READ_ROWS_RPC),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map(tonic::Response::into_inner)
        .map_err(stream_error)
    }
}

struct Bearer {
    value: HeaderValue,
}

impl Debug for Bearer {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("BigQuery source bearer credential")
    }
}

impl CredentialsProvider for Bearer {
    async fn headers(
        &self,
        _extensions: http::Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, google_cloud_gax::error::CredentialsError>
    {
        let mut data = HeaderMap::new();
        data.insert(AUTHORIZATION, self.value.clone());
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data,
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        Some("googleapis.com".into())
    }
}

fn read_error(error: GaxError) -> Failure {
    match error.status().map(|status| status.code) {
        Some(Code::NotFound) => source_not_found(),
        Some(Code::PermissionDenied | Code::Unauthenticated) => Failure::new(
            connectrpc::ErrorCode::PermissionDenied,
            "SOURCE_ACCESS_DENIED",
            "BigQuery rejected the admitted credentials or resource scope",
        ),
        Some(Code::InvalidArgument | Code::FailedPrecondition) => Failure::new(
            connectrpc::ErrorCode::FailedPrecondition,
            "SOURCE_REQUEST_REJECTED",
            "BigQuery rejected the requested read session",
        ),
        _ => source_unavailable(),
    }
}

pub(crate) fn stream_error(error: tonic::Status) -> Failure {
    match error.code() {
        tonic::Code::NotFound | tonic::Code::FailedPrecondition => source_changed(),
        tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => Failure::new(
            connectrpc::ErrorCode::PermissionDenied,
            "SOURCE_ACCESS_DENIED",
            "BigQuery rejected the admitted credentials or pinned stream",
        ),
        tonic::Code::OutOfRange => Failure::new(
            connectrpc::ErrorCode::ResourceExhausted,
            "SOURCE_RESPONSE_LIMIT",
            "BigQuery read response exceeded the connector message limit",
        ),
        tonic::Code::InvalidArgument => source_changed(),
        _ => source_unavailable(),
    }
}

fn scope_mismatch() -> Failure {
    Failure::new(
        connectrpc::ErrorCode::PermissionDenied,
        "SOURCE_IDENTITY_MISMATCH",
        "BigQuery resource does not match the admitted project, dataset, table or location",
    )
}

pub(crate) fn arrow_schema(session: &ReadSession) -> Result<Bytes> {
    match session.schema.as_ref() {
        Some(read_session::Schema::ArrowSchema(schema)) => Ok(schema.serialized_schema.clone()),
        _ => Err(Failure::corrupted(
            "BigQuery read session lacks an Arrow schema",
        )),
    }
}
