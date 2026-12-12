mod arrow_data;
mod auth;
mod bigquery;
mod read_rpc;

use std::collections::HashSet;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use buffa_types::google::protobuf::Timestamp;
use bytes::Bytes;
use connectrpc::ErrorCode;
use google_cloud_bigquery::model::{DataFormat, ReadSession};
use google_cloud_wkt::Timestamp as GoogleTime;
use prokrust_connector_sdk::protocol::sha256_hex;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, OutputWriter, PartitionWriter, PartitionedSource, PlanDefinition,
    Result, SelectorSchemas, SourceDiscovery, make_selector, now,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use arrow_data::{Decoder, logical_pair};
use bigquery::{Api, Table, TableField, arrow_schema, stream_error};

pub const CAPABILITIES: &[&str] = &[
    "probe",
    "browse",
    "inspect",
    "logical-rows",
    "atomic-source-snapshot",
    "source-byte-budget",
    "source-row-budget",
    "staged-byte-budget",
    "source-request-budget",
];
pub const SELECTOR_SCHEMA: &str = include_str!("../descriptor/selector-v1.json");
pub const CONNECTION_SCHEMA: &str = include_str!("../descriptor/connection-v1.json");
const MAX_STREAMS: usize = 128;
const MAX_DESCRIPTOR: usize = 64 * 1024;
const MAX_ARROW_SCHEMA: usize = 32 * 1024;
const MAX_ROWS_PER_FILE: usize = 8192;
const MAX_CURSOR: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    project: String,
    billing_project: String,
    location: String,
    datasets: Vec<String>,
    expected_service_account_email: String,
    #[serde(default)]
    auth_mode: AuthMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credentials_secret_ref: Option<SecretReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    federation_audience: Option<String>,
}

#[derive(Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum AuthMode {
    #[default]
    ServiceAccountKey,
    Impersonation,
    Federation,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SecretReference {
    name: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Selection {
    Dataset { dataset: String },
    Table { dataset: String, table: String },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FrozenSession {
    version: u32,
    dataset: String,
    table: String,
    table_created_at_ms: String,
    session: String,
    snapshot_at: PinTime,
    expires_at: PinTime,
    projected: Vec<String>,
    arrow_schema: String,
    streams: Vec<String>,
    estimated_bytes: Option<String>,
    estimated_rows: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PinTime {
    seconds: i64,
    nanos: i32,
}

impl PinTime {
    fn wire(self) -> Timestamp {
        Timestamp {
            seconds: self.seconds,
            nanos: self.nanos,
            ..Default::default()
        }
    }

    fn google(self) -> Result<GoogleTime> {
        GoogleTime::new(self.seconds, self.nanos).map_err(|_| source_changed())
    }

    fn milliseconds(self) -> Option<u64> {
        let seconds = u64::try_from(self.seconds).ok()?;
        let nanos = u64::try_from(self.nanos).ok()?;
        seconds.checked_mul(1000)?.checked_add(nanos / 1_000_000)
    }
}

impl From<&Timestamp> for PinTime {
    fn from(value: &Timestamp) -> Self {
        Self {
            seconds: value.seconds,
            nanos: value.nanos,
        }
    }
}

impl From<GoogleTime> for PinTime {
    fn from(value: GoogleTime) -> Self {
        Self {
            seconds: value.seconds(),
            nanos: value.nanos(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StreamPartition {
    stream: String,
    snapshot_digest: String,
}

pub struct BigQuery {
    api: Api,
}

impl BigQuery {
    pub fn new(config: Config) -> Result<Self> {
        let schema = SelectorSchemas::new([("config-v1", CONNECTION_SCHEMA)])?;
        let serialized = serde_json::to_value(&config).map_err(|_| invalid_config())?;
        if schema
            .validate(&make_selector("config-v1", &serialized)?)
            .is_err()
            || config
                .credentials_secret_ref
                .as_ref()
                .is_some_and(|reference| {
                    reference.name.starts_with("connector-")
                        || reference
                            .name
                            .starts_with("prokrust-connector-runtime-artifact-")
                })
        {
            return Err(invalid_config());
        }
        Ok(Self {
            api: Api::new(config)?,
        })
    }

    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn selection(&self, selector: &Selector) -> Result<Selection> {
        let value: Selection =
            serde_json::from_slice(&selector.canonical_json).map_err(|_| invalid_selection())?;
        let (dataset, table) = match &value {
            Selection::Dataset { dataset } => (dataset, None),
            Selection::Table { dataset, table } => (dataset, Some(table.as_str())),
        };
        if self.api.config().datasets.contains(dataset) && table.is_none_or(valid_table) {
            Ok(value)
        } else {
            Err(invalid_selection())
        }
    }

    fn table_path(&self, dataset: &str, table: &str) -> String {
        format!(
            "projects/{}/datasets/{dataset}/tables/{table}",
            self.api.config().project
        )
    }

    fn locator(&self, dataset: &str, table: &str) -> String {
        format!("bigquery://{}/{dataset}/{table}", self.api.config().project)
    }

    fn source_identity(&self, frozen: &FrozenSession) -> Result<String> {
        let config = self.api.config();
        let bytes = canonical(&(
            &config.project,
            &config.billing_project,
            &config.location,
            &config.expected_service_account_email,
            &frozen.dataset,
            &frozen.table,
            &frozen.table_created_at_ms,
        ))?;
        let locator = self.locator(&frozen.dataset, &frozen.table);
        Ok(format!("{locator}#source={}", sha256_hex(&bytes)))
    }

    fn validate_frozen(&self, frozen: &FrozenSession, view: &SourceView) -> Result<()> {
        if frozen.version != 1
            || !self.api.config().datasets.contains(&frozen.dataset)
            || !valid_table(&frozen.table)
            || !valid_session(
                &self.api.config().billing_project,
                &self.api.config().location,
                &frozen.session,
            )
            || frozen.streams.is_empty()
            || frozen.streams.len() > MAX_STREAMS
            || frozen.streams.windows(2).any(|pair| pair[0] >= pair[1])
            || frozen
                .streams
                .iter()
                .any(|stream| !valid_stream(&frozen.session, stream))
            || !valid_snapshot_time(frozen.snapshot_at, &frozen.table_created_at_ms)
            || frozen.expires_at <= frozen.snapshot_at
            || frozen.expires_at <= PinTime::from(&now())
            || view.consistency.as_known() != Some(Consistency::AtomicSourceSnapshot)
            || view.source_identity != self.source_identity(frozen)?
            || view.expires_at.as_option() != Some(&frozen.expires_at.wire())
        {
            return Err(source_changed());
        }
        frozen.snapshot_at.google()?;
        frozen.expires_at.google()?;
        Ok(())
    }

    async fn freeze(
        &self,
        dataset: String,
        table: String,
        input: &ExecutionInput,
        context: &AttemptContext,
    ) -> Result<(FrozenSession, SourceView)> {
        let table_metadata = self.api.table(&dataset, &table, context).await?;
        let snapshot_time =
            PinTime::from(input.accepted_at.as_option().ok_or_else(source_changed)?);
        if !valid_snapshot_time(snapshot_time, &table_metadata.creation_time) {
            return Err(source_changed());
        }
        let projected = input.planning_options.projected_source_fields.clone();
        validate_projection(&table_metadata, &projected)?;
        let max_streams = stream_count(&table_metadata, &input.planning_options);
        let table_path = self.table_path(&dataset, &table);
        let session = self
            .api
            .create_read_session(
                &table_path,
                snapshot_time.google()?,
                projected.clone(),
                max_streams,
                context,
            )
            .await?;
        if session.table != table_path
            || session.data_format != DataFormat::Arrow
            || session.streams.len() > max_streams as usize
            || session
                .table_modifiers
                .as_ref()
                .and_then(|m| m.snapshot_time)
                .is_some_and(|echo| PinTime::from(echo) != snapshot_time)
        {
            return Err(source_changed());
        }
        let frozen = freeze_response(
            session,
            dataset,
            table,
            table_metadata.creation_time,
            snapshot_time,
            projected,
        )?;
        let view = SourceView {
            consistency: Consistency::AtomicSourceSnapshot.into(),
            source_identity: self.source_identity(&frozen)?,
            snapshot_descriptor: canonical(&frozen)?,
            resolved_at: now().into(),
            expires_at: frozen.expires_at.wire().into(),
            ..Default::default()
        };
        self.validate_frozen(&frozen, &view)?;
        Ok((frozen, view))
    }
}

fn freeze_response(
    session: ReadSession,
    dataset: String,
    table: String,
    table_created_at_ms: String,
    snapshot_at: PinTime,
    projected: Vec<String>,
) -> Result<FrozenSession> {
    let schema = arrow_schema(&session)?;
    if schema.is_empty() || schema.len() > MAX_ARROW_SCHEMA {
        return Err(Failure::invalid(
            "SOURCE_SCHEMA_LIMIT",
            "BigQuery Arrow schema exceeds the connector planning limit",
        ));
    }
    let mut streams = session
        .streams
        .into_iter()
        .map(|stream| stream.name)
        .collect::<Vec<_>>();
    streams.sort_unstable();
    Ok(FrozenSession {
        version: 1,
        dataset,
        table,
        table_created_at_ms,
        session: session.name,
        snapshot_at,
        expires_at: session.expire_time.ok_or_else(source_changed)?.into(),
        projected,
        arrow_schema: STANDARD.encode(schema),
        streams,
        estimated_bytes: (session.estimated_total_bytes_scanned > 0)
            .then(|| session.estimated_total_bytes_scanned.to_string()),
        estimated_rows: (session.estimated_row_count > 0)
            .then(|| session.estimated_row_count.to_string()),
    })
}

#[async_trait]
impl SourceDiscovery for BigQuery {
    async fn probe(&self, context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        context.source_rows(0)?;
        let dataset = &self.api.config().datasets[0];
        self.api.dataset(dataset, context).await?;
        self.api.tables(dataset, 1, None, context).await?;
        Ok(ProbeConnectionResponse {
            usable: true,
            ..Default::default()
        })
    }

    async fn browse(
        &self,
        parent: Option<&Selector>,
        page_size: u32,
        cursor: Bytes,
        context: &AttemptContext,
    ) -> Result<BrowseSourcesResponse> {
        context.source_rows(0)?;
        match parent.map(|value| self.selection(value)).transpose()? {
            None => browse_datasets(&self.api.config().datasets, page_size, &cursor),
            Some(Selection::Table { .. }) => Ok(BrowseSourcesResponse::default()),
            Some(Selection::Dataset { dataset }) => {
                let cursor = if cursor.is_empty() {
                    None
                } else {
                    Some(
                        std::str::from_utf8(&cursor)
                            .ok()
                            .filter(|value| valid_cursor(value))
                            .ok_or_else(invalid_selection)?,
                    )
                };
                self.api.dataset(&dataset, context).await?;
                let page = self
                    .api
                    .tables(&dataset, page_size, cursor, context)
                    .await?;
                if page.tables.len() > page_size as usize
                    || page
                        .next_page_token
                        .as_deref()
                        .is_some_and(|next| !valid_cursor(next) || Some(next) == cursor)
                {
                    return Err(Failure::corrupted("invalid BigQuery table listing page"));
                }
                let mut entries = Vec::new();
                for item in page.tables {
                    let reference = item.table_reference;
                    if reference.project_id != self.api.config().project
                        || reference.dataset_id != dataset
                    {
                        return Err(source_changed());
                    }
                    let name = reference.table_id;
                    if valid_table(&name) {
                        entries.push(SourceEntry {
                            display_name: name.clone(),
                            category: item.kind.clone(),
                            selector: make_selector(
                                "v1",
                                &json!({"kind":"table", "dataset":dataset, "table":name}),
                            )?
                            .into(),
                            selectable: item.kind == "TABLE",
                            ..Default::default()
                        });
                    }
                }
                Ok(BrowseSourcesResponse {
                    entries,
                    next_page_token: page.next_page_token.unwrap_or_default().into_bytes(),
                    ..Default::default()
                })
            }
        }
    }

    async fn inspect(
        &self,
        selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        context.source_rows(0)?;
        let Selection::Table { dataset, table } = self.selection(selector)? else {
            return Err(invalid_selection());
        };
        let table = self.api.table(&dataset, &table, context).await?;
        let schema = table
            .schema
            .as_ref()
            .and_then(|schema| inspect_fields(&schema.fields, 0));
        let diagnostics = schema
            .is_none()
            .then(|| Diagnostic {
                code: "SOURCE_TYPE_UNSUPPORTED".into(),
                field_path: "schema".into(),
                message: "BigQuery table schema has a type unsupported by the connector protocol"
                    .into(),
                ..Default::default()
            })
            .into_iter()
            .collect();
        Ok(InspectSourceResponse {
            schema: schema
                .map(|fields| RowSchema {
                    fields,
                    ..Default::default()
                })
                .into(),
            detected_formats: vec!["parquet".into()],
            metadata: SourceMetadata {
                estimated_bytes: table.num_bytes.and_then(|value| value.parse().ok()),
                estimated_rows: table.num_rows.and_then(|value| value.parse().ok()),
                basis: "bigquery-table-metadata".into(),
                ..Default::default()
            }
            .into(),
            diagnostics,
            ..Default::default()
        })
    }
}

fn browse_datasets(
    datasets: &[String],
    page_size: u32,
    cursor: &[u8],
) -> Result<BrowseSourcesResponse> {
    let mut datasets = datasets.iter().collect::<Vec<_>>();
    datasets.sort_unstable();
    let start = if cursor.is_empty() {
        0
    } else {
        std::str::from_utf8(cursor)
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|offset| *offset < datasets.len())
            .ok_or_else(invalid_selection)?
    };
    let end = (start + page_size as usize).min(datasets.len());
    let entries = datasets[start..end]
        .iter()
        .map(|dataset| {
            Ok(SourceEntry {
                display_name: (*dataset).clone(),
                category: "dataset".into(),
                selector: make_selector("v1", &json!({"kind":"dataset", "dataset":dataset}))?
                    .into(),
                selectable: false,
                ..Default::default()
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(BrowseSourcesResponse {
        entries,
        next_page_token: if end < datasets.len() {
            end.to_string().into_bytes()
        } else {
            vec![]
        },
        ..Default::default()
    })
}

#[async_trait]
impl PartitionedSource for BigQuery {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        context.source_rows(0)?;
        if !input
            .planning_options
            .accepted_consistency
            .contains(&Consistency::AtomicSourceSnapshot.into())
        {
            return Err(Failure::invalid(
                "SOURCE_VIEW_UNSUPPORTED",
                "BigQuery Storage Read requires an atomic session snapshot",
            ));
        }
        let Selection::Table { dataset, table } = self.selection(&input.selector)? else {
            return Err(invalid_selection());
        };
        let (frozen, source_view) = match input.planning_options.required_source_view.as_option() {
            None => self.freeze(dataset, table, input, context).await?,
            Some(view) => {
                let frozen = parse_frozen(view)?;
                self.validate_frozen(&frozen, view)?;
                if frozen.dataset != dataset
                    || frozen.table != table
                    || frozen.projected != input.planning_options.projected_source_fields
                {
                    return Err(source_changed());
                }
                (frozen, view.clone())
            }
        };
        let decoder = Decoder::new(decode_arrow_schema(&frozen)?)?;
        validate_projected_schema(&decoder.schema, &frozen.projected)?;
        let digest = sha256_hex(&source_view.snapshot_descriptor);
        let count = frozen.streams.len() as u64;
        let auth_bytes = match self.api.config().auth_mode {
            AuthMode::ServiceAccountKey => auth::MAX_TOKEN_BYTES,
            AuthMode::Impersonation | AuthMode::Federation => {
                2 * prokrust_connector_sdk::google_source::MAX_TOKEN_RESPONSE_BYTES
            }
        };
        let bytes = estimate_per_stream(&frozen.estimated_bytes, count)
            .map(|estimate| estimate.saturating_add(auth_bytes as u64));
        let rows = estimate_per_stream(&frozen.estimated_rows, count);
        for stream in frozen.streams {
            partitions
                .append(
                    canonical(&StreamPartition {
                        stream,
                        snapshot_digest: digest.clone(),
                    })?,
                    bytes,
                    rows,
                )
                .await?;
        }
        Ok(PlanDefinition {
            source_view,
            output_kind: OutputKind::LogicalRows,
            schema: Some(decoder.schema),
            max_parallelism: count as u32,
            release_descriptor: Bytes::new(),
            projected_source_fields: frozen.projected,
        })
    }

    async fn stage(
        &self,
        plan: &ScanPlan,
        partition: &Partition,
        output: &mut OutputWriter,
        context: &AttemptContext,
    ) -> Result<()> {
        let view = &plan.source_view;
        let frozen = parse_frozen(view)?;
        self.validate_frozen(&frozen, view)?;
        let part = verify_partition(&frozen, view, partition)?;
        let schema = decode_arrow_schema(&frozen)?;
        let decoder = Decoder::new(schema.clone())?;
        if plan.schema.as_option() != Some(&decoder.schema) {
            return Err(source_changed());
        }
        let source = SourceObject {
            source_id: sha256_hex(&canonical(&(
                &view.source_identity,
                &part.snapshot_digest,
                &part.stream,
            ))?),
            original_locator: self.locator(&frozen.dataset, &frozen.table),
            version: part.snapshot_digest,
            ..Default::default()
        };
        context.source_rows(0)?;
        let mut stream = self.api.read_rows(&part.stream, context).await?;
        let mut offset = 0u64;
        while let Some(response) = stream.message().await.map_err(stream_error)? {
            if response.uncompressed_byte_size.is_some_and(|size| size > 0) {
                return Err(Failure::corrupted(
                    "unexpected BigQuery response compression",
                ));
            }
            if let Some(response_schema) = response.schema {
                let read_rpc::Schema::Arrow(response_schema) = response_schema else {
                    return Err(source_changed());
                };
                context.source_bytes(response_schema.data.len() as u64)?;
                if response_schema.data != schema {
                    return Err(source_changed());
                }
            }
            let row_count = usize::try_from(response.row_count).map_err(|_| source_changed())?;
            match response.rows {
                None if row_count == 0 => continue,
                Some(read_rpc::Rows::Arrow(batch)) => {
                    let bytes = batch.data;
                    context.source_bytes(bytes.len() as u64)?;
                    context.source_rows(row_count as u64)?;
                    let batch = decoder.batch(bytes, row_count)?;
                    for start in (0..row_count).step_by(MAX_ROWS_PER_FILE) {
                        context.check()?;
                        let count = MAX_ROWS_PER_FILE.min(row_count - start);
                        let (data, lineage) =
                            logical_pair(&batch.slice(start, count), &source.source_id, offset)?;
                        output
                            .logical(
                                data,
                                lineage,
                                SourceInventory {
                                    sources: vec![source.clone()],
                                    ..Default::default()
                                },
                                count as u64,
                            )
                            .await?;
                        offset = offset
                            .checked_add(count as u64)
                            .ok_or_else(source_changed)?;
                    }
                }
                _ => return Err(source_changed()),
            }
        }
        Ok(())
    }

    async fn release(&self, _input: &ExecutionInput, _plan: Option<&ScanPlan>) -> Result<()> {
        // BigQuery automatically expires read-only sessions. No delete RPC exists.
        Ok(())
    }
}

fn verify_partition(
    frozen: &FrozenSession,
    view: &SourceView,
    partition: &Partition,
) -> Result<StreamPartition> {
    let part: StreamPartition =
        serde_json::from_slice(&partition.read_descriptor).map_err(|_| source_changed())?;
    let ordinal = usize::try_from(partition.ordinal).map_err(|_| source_changed())?;
    if frozen.streams.get(ordinal) != Some(&part.stream)
        || part.snapshot_digest != sha256_hex(&view.snapshot_descriptor)
    {
        return Err(source_changed());
    }
    Ok(part)
}

fn parse_frozen(view: &SourceView) -> Result<FrozenSession> {
    if view.snapshot_descriptor.len() > MAX_DESCRIPTOR {
        return Err(source_changed());
    }
    let frozen = serde_json::from_slice(&view.snapshot_descriptor).map_err(|_| source_changed())?;
    if canonical(&frozen)? != view.snapshot_descriptor {
        return Err(source_changed());
    }
    Ok(frozen)
}

fn decode_arrow_schema(frozen: &FrozenSession) -> Result<Bytes> {
    let schema = STANDARD
        .decode(&frozen.arrow_schema)
        .map_err(|_| source_changed())?;
    if schema.is_empty() || schema.len() > MAX_ARROW_SCHEMA {
        return Err(source_changed());
    }
    Ok(schema.into())
}

fn canonical(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json_canonicalizer::to_vec(value).map_err(|_| source_changed())?;
    if bytes.len() > MAX_DESCRIPTOR {
        return Err(Failure::invalid(
            "SOURCE_SNAPSHOT_LIMIT",
            "BigQuery read session exceeds the connector descriptor limit",
        ));
    }
    Ok(bytes)
}

fn valid_cursor(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_CURSOR && !value.contains(char::is_control)
}

fn valid_table(value: &str) -> bool {
    resource_part(value) && value.len() <= 256
}

fn resource_part(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn valid_session(project: &str, location: &str, value: &str) -> bool {
    let parts = value.split('/').collect::<Vec<_>>();
    matches!(parts.as_slice(), ["projects", p, "locations", l, "sessions", name]
        if *p == project && l.eq_ignore_ascii_case(location) && resource_part(name) && name.len() <= 256)
}

fn valid_stream(session: &str, value: &str) -> bool {
    value
        .strip_prefix(session)
        .and_then(|rest| rest.strip_prefix("/streams/"))
        .is_some_and(|name| resource_part(name) && name.len() <= 256)
}

fn valid_snapshot_time(snapshot: PinTime, table_created: &str) -> bool {
    table_created
        .parse::<u64>()
        .ok()
        .zip(snapshot.milliseconds())
        .is_some_and(|(creation, snapshot)| creation > 0 && snapshot >= creation)
}

fn stream_count(table: &Table, options: &PlanningOptions) -> i32 {
    let size_based = || {
        let target = options
            .target_partition_bytes
            .filter(|target| *target > 0)?;
        let bytes = table.num_bytes.as_deref()?.parse::<u64>().ok()?;
        Some(bytes.div_ceil(target))
    };
    options
        .desired_parallelism
        .map(u64::from)
        .or_else(size_based)
        .unwrap_or(16)
        .clamp(1, MAX_STREAMS as u64) as i32
}

fn validate_projection(table: &Table, projected: &[String]) -> Result<()> {
    if projected.is_empty() {
        return Ok(());
    }
    let names = table
        .schema
        .as_ref()
        .ok_or_else(source_changed)?
        .fields
        .iter()
        .map(|field| field.name.as_str())
        .collect::<HashSet<_>>();
    let requested = projected.iter().collect::<HashSet<_>>();
    if requested.len() != projected.len()
        || projected.iter().any(|name| !names.contains(name.as_str()))
    {
        return Err(Failure::invalid(
            "SOURCE_PROJECTION_INVALID",
            "BigQuery projection must name distinct top-level fields in the source table",
        ));
    }
    Ok(())
}

fn validate_projected_schema(schema: &RowSchema, projected: &[String]) -> Result<()> {
    if !projected.is_empty() {
        let names = schema
            .fields
            .iter()
            .map(|field| &field.name)
            .collect::<HashSet<_>>();
        let requested = projected.iter().collect::<HashSet<_>>();
        if names != requested {
            return Err(source_changed());
        }
    }
    Ok(())
}

fn estimate_per_stream(value: &Option<String>, streams: u64) -> Option<u64> {
    value
        .as_deref()?
        .parse::<u64>()
        .ok()
        .map(|value| value.div_ceil(streams))
}

fn inspect_fields(fields: &[TableField], depth: usize) -> Option<Vec<Field>> {
    fields
        .iter()
        .map(|field| inspect_field(field, depth))
        .collect()
}

fn inspect_field(field: &TableField, depth: usize) -> Option<Field> {
    if depth >= 16 || field.name.is_empty() {
        return None;
    }
    let mut data_type = DataType::default();
    data_type.kind = match field.kind.as_str() {
        "BOOLEAN" | "BOOL" => TypeKind::Boolean,
        "INTEGER" | "INT64" => TypeKind::Int64,
        "FLOAT" | "FLOAT64" => TypeKind::Float64,
        "STRING" | "GEOGRAPHY" | "JSON" => TypeKind::Utf8,
        "BYTES" => TypeKind::Binary,
        "DATE" => TypeKind::Date32,
        "DATETIME" => TypeKind::LocalDatetimeMicros,
        "TIMESTAMP" => TypeKind::TimestampMicrosUtc,
        "NUMERIC" => {
            data_type.decimal_precision =
                Some(field.precision.as_deref().unwrap_or("38").parse().ok()?);
            let default_scale = if field.precision.is_some() { "0" } else { "9" };
            data_type.decimal_scale = Some(
                field
                    .scale
                    .as_deref()
                    .unwrap_or(default_scale)
                    .parse()
                    .ok()?,
            );
            TypeKind::Decimal128
        }
        "RECORD" | "STRUCT" => {
            data_type.struct_fields = inspect_fields(&field.fields, depth + 1)?;
            TypeKind::Struct
        }
        _ => return None,
    }
    .into();
    if field.mode.as_deref() == Some("REPEATED") {
        data_type = DataType {
            kind: TypeKind::List.into(),
            list_element: Field {
                name: "item".into(),
                nullable: false,
                r#type: data_type.into(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
    }
    Some(Field {
        name: field.name.clone(),
        nullable: matches!(field.mode.as_deref(), None | Some("NULLABLE")),
        r#type: data_type.into(),
        ..Default::default()
    })
}

fn invalid_config() -> Failure {
    Failure::invalid(
        "SOURCE_CONFIG_INVALID",
        "invalid immutable BigQuery connection configuration",
    )
}

fn invalid_selection() -> Failure {
    Failure::invalid(
        "SELECTOR_INVALID",
        "BigQuery selector is outside the admitted project or dataset scope",
    )
}

fn source_changed() -> Failure {
    Failure::new(
        ErrorCode::FailedPrecondition,
        "SOURCE_CHANGED",
        "BigQuery table or pinned read session is unavailable or changed",
    )
}

fn source_not_found() -> Failure {
    Failure::new(
        ErrorCode::NotFound,
        "SOURCE_NOT_FOUND",
        "configured BigQuery source is missing",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_source_impersonation_never_accepts_a_key_mount() {
        let mut config = json!({
            "project": "source-project", "billingProject": "billing-project", "location": "us",
            "datasets": ["sales"], "expectedServiceAccountEmail": "reader@source-project.iam.gserviceaccount.com",
            "authMode": "impersonation"
        });
        let source = |value| BigQuery::new(serde_json::from_value(value).unwrap());
        assert!(source(config.clone()).is_ok());
        config["credentialsSecretRef"] = json!({"name":"source-credentials"});
        assert!(source(config.clone()).is_err());
        config["authMode"] = json!("serviceAccountKey");
        assert!(source(config).is_ok());
    }

    #[test]
    fn federation_requires_exact_provider_and_excludes_secret_credentials() {
        let audience = "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/example-pool/providers/sample-provider";
        let mut config = json!({
            "project": "bigquery-public-data", "billingProject": "example-billing", "location": "us",
            "datasets": ["thelook_ecommerce"], "expectedServiceAccountEmail": "reader@source-project.iam.gserviceaccount.com",
            "authMode": "federation", "federationAudience": audience
        });
        let source = |value| BigQuery::new(serde_json::from_value(value).unwrap());
        assert!(source(config.clone()).is_ok());
        config["credentialsSecretRef"] = json!({"name":"source-credentials"});
        assert!(source(config.clone()).is_err());
        config
            .as_object_mut()
            .unwrap()
            .remove("credentialsSecretRef");
        config["federationAudience"] = json!("https://attacker.example/token");
        assert!(source(config.clone()).is_err());
        config.as_object_mut().unwrap().remove("federationAudience");
        assert!(source(config.clone()).is_err());
        config["federationAudience"] = json!(audience);
        config["authMode"] = json!("impersonation");
        assert!(source(config).is_err());
    }

    fn provider() -> BigQuery {
        let config = serde_json::from_value(json!({
            "project": "source-project",
            "billingProject": "billing-project",
            "location": "us",
            "datasets": ["sales", "analytics"],
            "expectedServiceAccountEmail": "reader@source-project.iam.gserviceaccount.com",
            "credentialsSecretRef": {"name": "source-credentials"}
        }))
        .unwrap();
        BigQuery::new(config).unwrap()
    }

    fn frozen() -> FrozenSession {
        let snapshot_at = PinTime::from(&now());
        let session = "projects/billing-project/locations/us/sessions/session-id";
        FrozenSession {
            version: 1,
            dataset: "sales".into(),
            table: "orders".into(),
            table_created_at_ms: "1590000000000".into(),
            session: session.into(),
            snapshot_at,
            expires_at: PinTime {
                seconds: snapshot_at.seconds + 3600,
                nanos: snapshot_at.nanos,
            },
            projected: vec!["total".into()],
            arrow_schema: "test".into(),
            streams: vec![
                format!("{session}/streams/first"),
                format!("{session}/streams/second"),
            ],
            estimated_bytes: Some("5000000".into()),
            estimated_rows: Some("10000".into()),
        }
    }

    fn source_view(provider: &BigQuery, frozen: &FrozenSession) -> SourceView {
        SourceView {
            consistency: Consistency::AtomicSourceSnapshot.into(),
            source_identity: provider.source_identity(frozen).unwrap(),
            snapshot_descriptor: canonical(frozen).unwrap(),
            resolved_at: now().into(),
            expires_at: frozen.expires_at.wire().into(),
            ..Default::default()
        }
    }

    #[test]
    fn adopted_session_pins_the_exact_scope_stream_and_ordinal() {
        let provider = provider();
        let mut frozen = frozen();
        let view = source_view(&provider, &frozen);
        let restored = parse_frozen(&view).unwrap();
        provider.validate_frozen(&restored, &view).unwrap();
        assert_eq!(canonical(&restored).unwrap(), view.snapshot_descriptor);
        let mut partition = Partition {
            read_descriptor: canonical(&StreamPartition {
                stream: frozen.streams[1].clone(),
                snapshot_digest: sha256_hex(&view.snapshot_descriptor),
            })
            .unwrap(),
            ordinal: 1,
            ..Default::default()
        };
        assert!(verify_partition(&restored, &view, &partition).is_ok());
        partition.ordinal = 0;
        assert!(verify_partition(&restored, &view, &partition).is_err());
        frozen.streams[0] = "projects/unapproved/locations/us/sessions/id/streams/first".into();
        assert!(provider.validate_frozen(&frozen, &view).is_err());
    }

    #[test]
    fn frozen_view_rejects_expiry_and_different_table_incarnation() {
        let provider = provider();
        let mut frozen = frozen();
        let original = source_view(&provider, &frozen);
        frozen.table_created_at_ms = "1590000000001".into();
        assert!(provider.validate_frozen(&frozen, &original).is_err());
        frozen.snapshot_at.seconds -= 7200;
        frozen.expires_at.seconds -= 7200;
        let expired = source_view(&provider, &frozen);
        assert_eq!(
            provider
                .validate_frozen(&frozen, &expired)
                .unwrap_err()
                .reason(),
            "SOURCE_CHANGED"
        );
    }

    #[test]
    fn only_admitted_datasets_and_exact_native_table_ids_become_selectors() {
        let provider = provider();
        let schema = BigQuery::schemas().unwrap();
        let dataset = browse_datasets(&provider.api.config().datasets, 1, &[]).unwrap();
        assert_eq!(dataset.entries[0].display_name, "analytics");
        assert!(!dataset.entries[0].selectable);
        schema.validate(&dataset.entries[0].selector).unwrap();
        let page =
            browse_datasets(&provider.api.config().datasets, 1, &dataset.next_page_token).unwrap();
        assert_eq!(page.entries[0].display_name, "sales");
        assert!(page.next_page_token.is_empty());
        for value in [
            json!({"kind":"table","dataset":"unapproved","table":"orders"}),
            json!({"kind":"table","dataset":"sales","table":"orders/../secret"}),
            json!({"kind":"table","dataset":"sales","table":"orders$20261001"}),
        ] {
            assert!(
                provider
                    .selection(&make_selector("v1", &value).unwrap())
                    .is_err()
            );
        }
        assert!(
            schema
                .validate(&make_selector("v1", &json!({"kind":"table","dataset":"sales"})).unwrap())
                .is_err()
        );
    }

    #[test]
    fn projected_arrow_schema_must_match_requested_columns_without_aliases() {
        let schema = RowSchema {
            fields: vec![Field {
                name: "amount".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(validate_projected_schema(&schema, &["amount".into()]).is_ok());
        assert!(validate_projected_schema(&schema, &["different".into()]).is_err());
    }
}
