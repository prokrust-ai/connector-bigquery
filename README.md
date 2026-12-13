# Google BigQuery connector

The provider uses the BigQuery Storage Read API for native physical tables. It opens an atomic Arrow session at the operation's accepted timestamp, pins the table incarnation, session expiry, projected schema and exact streams, then assigns each stream to one platform partition. Retries use the same stream and offsets. The runtime stages aligned Parquet data and lineage files with source identity derived from the pinned session and stream. Sessions expire upstream without a cleanup call. [BigQuery Storage Read API](https://docs.cloud.google.com/bigquery/docs/reference/storage)

## Installation

Install the `BigQueryConnection` CRD once through the matching `prokrust-crds` chart. Install the controller chart in the Prokrust installation namespace with immutable image and descriptor digests. Supply workspace RoleBindings and a runtime ServiceAccount. Use `controllerApiServerEndpoints` to grant the controller Kubernetes API access when the installation denies egress by default. Configure runtime egress for `oauth2.googleapis.com`, `bigquery.googleapis.com`, `bigquerystorage.googleapis.com` and the workspace artifact store. Enable the descriptor through installation configuration. Drain connection roots before uninstalling the controller.

```yaml
apiVersion: google.sources.prokrust.ai/v1beta1
kind: BigQueryConnection
metadata:
  name: sample-source
spec:
  project: source-project
  billingProject: read-billing-project
  location: us
  datasets: [analytics]
  expectedServiceAccountEmail: reader@source-project.iam.gserviceaccount.com
  credentialsSecretRef:
    name: sample-source-credentials
```

The workspace source Secret contains `service-account.json`. The runtime validates the configured email, exchanges a signed assertion only with Google OAuth and reads a new Secret projection after rotation. It uses that credential for BigQuery and the platform's separate artifact credential for staging. Give the principal BigQuery Read Session User on the billing project and the necessary dataset metadata and table read permissions in the source project. [Google service account OAuth](https://developers.google.com/identity/protocols/oauth2/service-account) · [BigQuery IAM roles](https://docs.cloud.google.com/iam/docs/roles-permissions/bigquery)

## Selection and limits

Use `{schemaVersion: v1, config: {kind: table, dataset: analytics, table: events}}`. Connections admit up to 16 datasets. Browse starts with the admitted datasets and pages over each dataset's tables. Probe checks metadata access and location for the first admitted dataset. Inspect estimates come from table metadata and can lag the source.

V1 supports native physical tables with identifier characters `A-Z`, `a-z`, `0-9`, `_` and `-`. The source schema must fit the protocol's supported Arrow types. The reader rejects unsupported types such as `TIME` and `BIGNUMERIC` during planning. Top-level column projection uses the exact source column names. A plan allows up to 128 streams and 32 KiB of encoded Arrow schema within its 64 KiB snapshot descriptor. A required view can be reused until its pinned session expires. [BigQuery Arrow schema mappings](https://docs.cloud.google.com/bigquery/docs/reference/storage#arrow_schema_details)

Source-byte accounting counts delivered Arrow schema and batch payloads, BigQuery session metadata, REST metadata and successful OAuth token responses. Source-request accounting counts RPCs and token exchanges. The connector disables automatic request retry and reports decoded row usage. The SDK accounts for staged bytes. Provider billing metrics are unavailable, and a transport message may be buffered before its bytes are charged. [BigQuery Storage Read quotas](https://docs.cloud.google.com/bigquery/quotas#storage-read-api)

## Workload identity

For GKE workload impersonation, set `authMode: impersonation` and omit `credentialsSecretRef`. The runtime requests a short-lived token for the admitted source account with the BigQuery Storage Read API scope. The source account's IAM grants restrict reads to the admitted dataset and read sessions. The runtime's own workload credentials are used separately for artifacts and the fixed IAM token exchange. [BigQuery Storage Read API scopes](https://github.com/googleapis/googleapis/blob/master/google/cloud/bigquery/storage/v1/storage.proto) · [GKE workload identity](https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity)

For Kubernetes workload federation outside GKE, use `authMode: federation`, omit `credentialsSecretRef`, and set `federationAudience` to the exact `//iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL/providers/PROVIDER` resource. Retain the explicitly admitted `expectedServiceAccountEmail`. The installation sets `runtimeSourceTokenAudience` to the audience trusted by that provider and includes the same string in `runtimeTokenAudiences`; runtime root protection must remain enabled. The controller projects a rotating 900-second token at a fixed source-identity path. The runtime exchanges it only with `https://sts.googleapis.com/v1/token`, then calls the fixed Google IAM Credentials API for the admitted source account. No arbitrary credential files, endpoints, executables, or service-account keys are accepted in this mode. Allow runtime egress to `sts.googleapis.com` and `iamcredentials.googleapis.com` in addition to the BigQuery endpoints. The selected runtime Kubernetes ServiceAccount must already have the corresponding Google federation trust; artifact access remains independently configured. [Google token exchange](https://docs.cloud.google.com/iam/docs/reference/sts/rest/v1/TopLevel/token).

## Build and check

Use Rustup with the toolchain in `rust-toolchain.toml`, Git, CMake, a C/C++
toolchain, Python 3.12 or later, Go 1.23 or later, and Helm 3.19. The tests use local fixtures.
Cargo fetches the [connector SDK](https://github.com/prokrust-ai/connector-sdk)
and protocol at the exact public revision in `Cargo.lock`.

```sh
sh scripts/check.sh
docker build --target runtime --build-arg PROKRUST_BUILD_VERSION=1.0.0-dev -t connector-bigquery:dev .
```

The check runs formatting, Clippy, locked tests and chart renders. The Docker
image runs the connector runtime by default. Pass `controller` for controller
mode. Running either mode requires the corresponding installation resources.

Use `sh scripts/check.sh admission` to exercise the rendered policies against
the Go tests from the locked SDK. Reference checks compare the rendered CRD,
descriptor and committed SDK catalog without recompiling the controller.
CI leaves Dockerfile and binary finalizer validation to the release build.

## Contribute

Edit `descriptor/` and keep the copies in
`charts/connector-bigquery/files/registry/` in sync. The chart under
`charts/prokrust-bigquery-crds/` contains the provider's CRD source.
Coordinate schema changes with the core CRD release before installation.
For SDK updates, change every SDK revision in `Cargo.toml` and update
`Cargo.lock`. From the matching SDK checkout, run
`python3 scripts/export-status-reference.py --provider /path/to/connector-bigquery`.
Review the generated condition catalog and rerun this repository's checks.

## Releases

To cut a release candidate, merge `main` into `pre-release` through a pull
request using a merge commit. For a stable release, merge `main` into
`release` the same way. [Promotion](.github/workflows/promote.yml) tags
the tested `main` commit. [Publication](.github/workflows/publish.yml) uses
one version for the GitHub release, runtime image, descriptor and both signed
Helm charts.

- Install the [controller](charts/connector-bigquery/README.md) from `oci://ar.prokrust.io/charts/connector-bigquery`.
- The shared `prokrust-crds` chart uses `oci://ar.prokrust.io/charts/prokrust-bigquery-crds`
  as an optional dependency. Set `features.connectors.bigquery=true` there.
  Keep a single owner for the CRD in each cluster.

Use a verified release for installation. Local builds are for development.

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.
