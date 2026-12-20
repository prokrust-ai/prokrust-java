# Prokrust for Java

Use this blocking Java 17 client to prepare data, train a model and preview
batch predictions. It calls the installation's Connect API over HTTPS with a
Kubernetes ServiceAccount (KSA) token.

**Breaking change in 0.3.0.** [Typed Java models](#build-and-edit-a-typed-spec)
replace raw spec and selector inputs. When upgrading from an earlier version,
use the matching model builder for each create, preview, update or retry.

## Install

Use JDK 17 or newer. Choose an exact version from
[GitHub Releases](https://github.com/prokrust-ai/prokrust-java/releases).
The public `maven` branch serves the SDK without credentials. Use Maven Central
for its dependencies. These installation snippets use stable version `0.4.0`.

### Maven

Add these sections to your `pom.xml`.

```xml
<repositories>
  <repository>
    <id>prokrust</id>
    <url>https://raw.githubusercontent.com/prokrust-ai/prokrust-java/maven</url>
    <snapshots><enabled>false</enabled></snapshots>
  </repository>
</repositories>
<dependencies>
  <dependency>
    <groupId>ai.prokrust</groupId>
    <artifactId>prokrust-sdk</artifactId>
    <version>0.4.0</version>
  </dependency>
</dependencies>
```

### Gradle Kotlin DSL

```kotlin
repositories {
    mavenCentral()
    maven("https://raw.githubusercontent.com/prokrust-ai/prokrust-java/maven") {
        content { includeModule("ai.prokrust", "prokrust-sdk") }
    }
}
dependencies {
    implementation("ai.prokrust:prokrust-sdk:0.4.0")
}
```

For an offline copy, download the Maven ZIP from the release and extract it
to a local repository directory. The archive contains the POM, binary, sources,
Javadoc, checksums and detached signatures. Verify those signatures with the
release's `signing-key.asc` after confirming fingerprint
`1232D004354531CB3BCFC5AF44FBC12EECE79018`.

To run the examples for this release, check out
[v0.4.0](https://github.com/prokrust-ai/prokrust-java/tree/v0.4.0)
and [build them](#development) once from the repository root.
The local build uses the development POM's `0.1.0` filename.
The release workflow sets the published version from the tag.

## List tables

Set `PROKRUST_URL` to the installation origin, such as
`https://prokrust.example.org`. Set `PROKRUST_NAMESPACE` to your workspace
and `PROKRUST_TOKEN_FILE` to a projected KSA token file. The KSA needs
permission to list tables in that namespace.

```java
import ai.prokrust.sdk.ProkrustClient;
import java.net.URI;
import java.nio.file.Path;

public class Tables {
    public static void main(String[] args) throws Exception {
        try (var client = ProkrustClient.builder(
                URI.create(System.getenv("PROKRUST_URL")), System.getenv("PROKRUST_NAMESPACE"))
                .serviceAccountTokenFile(Path.of(System.getenv("PROKRUST_TOKEN_FILE")))
                .build()) {
            var pages = client.listTables(25);
            while (pages.hasNext()) {
                for (var table : pages.next().getResourcesList()) {
                    System.out.println(table.getName() + " " + table.getUid());
                }
            }
        }
    }
}
```

The client reads the token before every RPC, including each page and poll.
Applications managing their own short-lived KSA credentials can supply
`.serviceAccountToken(() -> currentKsaToken())`. The token must be valid for
the installation's Kubernetes API server. The SDK never follows redirects,
opens a browser session or falls back to user credentials. Disable HTTP
header logging to protect bearer tokens.

## Build and edit a typed spec

The [model package](src/main/java/ai/prokrust/sdk/model) contains Java 17
records for all 15 resource specs, 12 connection specs and 12 selectors.
Use nested types for references and enums. This example builds a query
without sending it.

```java
import ai.prokrust.sdk.model.PredictionQuerySpec;

var query = PredictionQuerySpec.builder()
        .graphRef(new PredictionQuerySpec.GraphRef("event-graph"))
        .pql("PREDICT events.reading FOR EACH events.event_id")
        .build();
```

Read a model with `from(resource)`. Keep the current resource for its
UID and version if you later submit the replacement.

```java
var current = client.getPredictionQuery("predict-reading");
var replacement = PredictionQuerySpec.from(current).toBuilder()
        .pql("PREDICT events.temperature FOR EACH events.event_id")
        .build();
```

Constructors and `build()` reject missing required values, out-of-range
numbers, invalid provider combinations and common cross-field mistakes.
Optional fields default to omission. Explicit zero, false and empty
collections stay present. Lists and maps are copied. Spec reads throw
`IOException` if the selected type cannot represent every returned field.
This prevents an update from silently removing unknown settings. The server
still enforces admission rules, permissions and workspace constraints.

Use the matching spec type on each create, preview and update. The client
no longer accepts `parseSpec`, protobuf `Struct` or raw JSON inputs.
The response stays a protobuf `Resource` with status and identity.
Use `ModelSpec.from(client.getModel(name))` for a trained model.

## Read a public GitHub file

Enable the GitHub provider in your workspace. This example registers the
[UCI Retail customers file](https://github.com/prokrust-ai/datasets/tree/e78434217f72860a6c3c2ba698de0693d5b42c9a/uci-retail/v1)
and builds a selector for it. Use a client with permission to create
connections. Choose an unused connection name.

```java
import ai.prokrust.api.v1alpha1.ConnectionType;
import ai.prokrust.sdk.model.*;
import java.util.List;

var customers = GitHubConnectionSpec.File.builder()
        .path("uci-retail/v1/customers.parquet")
        .bytes(68691)
        .sha256("67b73d2605c5737b04d4c9a78683004bfecd404265f89ac00ad5f82392a45201")
        .build();
var spec = GitHubConnectionSpec.builder()
        .repository("prokrust-ai/datasets")
        .commit("e78434217f72860a6c3c2ba698de0693d5b42c9a")
        .files(List.of(customers)).build();
var type = ConnectionType.newBuilder()
        .setApiVersion(spec.apiVersion()).setKind(spec.connectionKind()).build();
var connection = client.createSourceConnection(type, "retail-customers", spec);
var file = new GitHubSelector(customers.path());
var selector = new ConnectorSelector(file.schemaVersion(), file);
```

The connector verifies the file size and SHA-256 at the pinned commit.
After the connection is ready, call
`client.inspectConnectorSource(type, connection, selector)`. For a table,
use the same selector with a `TableSpec.Source.ConnectionRef` containing
the API version, kind and connection name.

For private repositories, set `credentialsSecretRef` to a workspace Secret
reference for a personal access token or GitHub App. For GitHub Enterprise
Server, also set `host` to the server hostname. Keep credentials out of the spec.

| Provider | Connection and selector | Authentication |
| --- | --- | --- |
| GitHub | `GitHubConnectionSpec`, `GitHubSelector` | Public, personal access token or GitHub App |
| Databricks | `DatabricksConnectionSpec`, `DatabricksSelector` | Federation, token or machine-to-machine OAuth |
| Snowflake | `SnowflakeConnectionSpec`, `SnowflakeSelector` | Federation or token |
| PostgreSQL | `PostgresConnectionSpec`, `PostgresSelector` | Password or client certificate |
| Azure Data Lake Storage | `AdlsConnectionSpec`, `AdlsSelector` | Federation or client secret |
| Amazon Redshift | `RedshiftConnectionSpec`, `RedshiftSelector` | IAM or Secrets Manager |

## Prepare Synthetic inputs from scratch

Use a disposable, enrolled workspace with the Synthetic provider enabled.
Configure the same three environment variables as above. Your KSA needs
provider discovery, connection and catalog creation, read and preview access.
Run [PrepareInputs.java](examples/PrepareInputs.java) **once** from the repository
root with the six names below free.

```sh
CP="target/example:target/prokrust-sdk-0.1.0.jar:$(cat target/runtime-classpath)"
java -cp "$CP" PrepareInputs
```

The example discovers the installed `SyntheticConnection` type and default
selector version. It builds typed specs for `fixture`, tables `events` and
`reference`, graph `event-graph` and query
`predict-reading`. It previews and submits snapshot preparation `event-data`.
The preview is advisory and has no UID. Submission returns immediately.
Keep the printed names and UIDs. If a call fails, check existing resources
before retrying. The example leaves created resources in the workspace.

Check `getSourceConnection` for current `RuntimeReady`, `ArtifactAccessReady` and
`AcceptingNewScans` conditions set to `True`. An operator may need to grant the
connection access to artifact storage. Once the runtime is ready, optionally
set `FIXTURE_UID` to its printed UID and run the following read-only check.
It probes, browses and inspects the fixture after checking the installed
capabilities and uses the returned source selector.

```sh
java -cp "$CP" PrepareInputs --inspect "$FIXTURE_UID"
```

Check both tables, the graph, query and preparation for `status.phase=Ready`
and `status.observedGeneration` matching `generation` before starting training.

## Train and score

[Workflow.java](examples/Workflow.java) uses an existing Synthetic workspace
with a ready `predict-reading` query and `event-data` snapshot preparation.
It creates a TrainingRun named `event-model`, retrieves its report, creates a
PredictionRun named `event-scores` and prints a five-row preview. Use a
disposable workspace where both names are free. Your KSA needs access to
those inputs and results and permission to create both runs.

From a Unix shell with the environment variables above, run the following
after [checking the build](#development).

```sh
java -cp "target/example:target/prokrust-sdk-0.1.0.jar:$(cat target/runtime-classpath)" Workflow
```

For a Synthetic input with two partitions of 64 events each, expect 128
total rows and `entity_key` and `prediction` columns. Scores and row order
can vary. The example leaves both runs and their outputs in the workspace.
Keep the printed names and UIDs for cleanup.

## Watch a run and save a verified file

[WatchPrediction.java](examples/WatchPrediction.java) observes an existing
prediction run by UID until success and saves its first published file to
a new local path. Use a KSA with run and artifact read permissions.
Add `--logs` only if you have log access and want to print a ten-line tail
from the first available target.

```sh
CP="target/example:target/prokrust-sdk-0.1.0.jar:$(cat target/runtime-classpath)"
java -cp "$CP" WatchPrediction event-scores scores.parquet
```

Use a single reader and try-with-resources. `RpcStream.next()` pulls one
message at a time and returns `null` after a successful
[Connect end frame](https://connectrpc.com/docs/protocol/#streaming-response)
and HTTP EOF. Frames are uncompressed JSON up to 4 MiB. Errors can arrive
after valid messages. Closing the stream or client releases a blocked reader.
Interrupting a read also stops the local call. None of these actions cancels
the underlying job. The explicit duration covers opening and reading the
whole stream, including pauses between reads.

- **Watches** start with a snapshot. You can watch a graph snapshot,
  snapshot build, table snapshot, inference endpoint, prediction run,
  training run or training study. Pass a name such as
  `client.watchTableSnapshot("events", Duration.ofMinutes(5))` to pin the
  first snapshot’s UID. Pass a `Resource` with known namespace, name and
  UID to require that identity from the start. Every event must match the
  pinned identity. After the server’s 15-minute lifetime,
  open a new watch with the same UID and remaining caller budget if needed.
  Expect a fresh snapshot and a newly read KSA token.
- **Logs** support graph snapshots, snapshot builds, table snapshots,
  prediction runs and training runs. Pick a `LogTarget` from the matching
  `list…LogTargets` response. Pass that pod and container pair to the matching
  `stream…Logs` method. Tail 0 starts at the beginning and 1–10000 selects
  recent lines. Set `follow` for new lines. Logs end after at most 15 minutes.
  There is no automatic replay or gap-free resume.
- **Downloads** use `listTableSnapshotFiles` or `listPredictionRunFiles`.
  Pass the same owner, manifest digest and listed `ArtifactFile` to
  `downloadTableSnapshotFile` or `downloadPredictionRunFile`. The server
  allows five minutes to send a file. The client checks each offset, index,
  manifest, filename, media type, size and file digest. It enforces 64 KiB
  chunks and a 16 MiB total limit. It returns a byte array only after clean
  completion and SHA-256 verification.

## Update, cancel and retry

Keep the current `Resource` returned by a read or watch.
Updates, title changes, cancellations and deletions send its
namespace, name, UID and opaque `resourceVersion`. After an `aborted` conflict,
read the current object again and reassess the change. The SDK sends a write
once. If the outcome is uncertain, reconcile by identity before another write.

Use the matching getter, for example `client.getTrainingStudy(name)`.
If supplying a Kubernetes projection, copy each field from the same read.

```java
var current = Resource.newBuilder().setNamespace(namespace).setName(name)
        .setUid(uid).setResourceVersion(resourceVersion).build();
```

- **Replace a spec** with `updateTable`, `updateGraph`, `updatePredictionQuery`,
  `updateProkrustPolicy`, `updateBallistaCluster` or `updateInferenceEndpoint`.
  Start with the latest full spec. Omitted fields may be removed or reset
  by admission. Pass the complete typed replacement, for example
  `client.updatePredictionQuery(current, replacement)`.
- **Set a title** with `client.setResourceTitle("Table", current, "Events")`.
  A single line can contain up to 120 characters after trimming. Passing
  `""` explicitly clears the title. A missing title is invalid.
- **Cancel work** with the matching cancel method. Follow status until
  cleanup completes. `cancelSnapshotBuild` returns the observed build and
  a disposition indicating requested, already terminal or too late.
- **Retry a snapshot** with
  `client.retrySnapshot("TableSnapshot", snapshot, requestId)` or use
  `"GraphSnapshot"`. This command pins the snapshot UID and uses an ID of
  8–64 lowercase letters, digits or hyphens. Persist the ID and any resource
  or placement overrides. An identical replay recovers the original build.
  The client checks the returned build’s request ID and snapshot reference.
  Use `RetryResources.builder().limits(Map.of("memory", "2Gi")).build()`
  for a limits-only override. Use `ResourceRequirements` with requests
  when specifying resources in a workload spec.
- **Retry a preparation** with `retrySnapshotPreparation`. Pass a stable
  8–64 byte command ID, `status.observedCommandSequence + 1`, and 1–65 exact
  `BuildAttemptReference` values from the failed steps’ `lastBuildRef`.
  Copy name, UID and ordinal after cleanup is `Clean`. Resource overrides
  are keyed by selected table alias or `$graph`. Pass `Map.of()` for none.
  An identical replay must retain the original sequence, attempts and body.

## Review deletion

[ReviewDeletion.java](examples/ReviewDeletion.java) is read-only. With the
same environment and [local build](#development), set `QUERY_UID` to the
current UID of `predict-reading` and run this command.

```sh
CP="target/example:target/prokrust-sdk-0.1.0.jar:$(cat target/runtime-classpath)"
java -cp "$CP" ReviewDeletion PredictionQuery predict-reading "$QUERY_UID"
```

Call `client.reviewDeletion(kind, name, uid)` or pass `kind` and a `Resource`.
Inspect `review.response()` for permissions, ownership, dependants, active
work, finalizers and retention. Use the reviewed version in
`review.resource()` for ordinary deletion. Acknowledgement means a request
was accepted. Cleanup may still be in progress.

Ordinary `deleteTrainingStudy` preserves child runs. Ordinary
`deletePredictionQuery` requires an empty query. Neither method escalates
to deleting children. Provider connections use
`deleteSourceConnection(type, current)` with their discovered type.
Web API v0.41.0 blocks BallistaCluster and InferenceEndpoint deletion
pending support for draining these runtimes.

Only after explicit approval to remove **all reviewed children**, use
`deletePredictionQueryCascade(review, requestId)` or
`deleteTrainingStudyWithChildren(review, requestId)` on the same client.
Inspect the nested permission decision. An approved query cascade can
have ordinary `allowed=false`. The SDK requires known permissions, no
query blockers and exact child identities from the appropriate review.
Query cascades allow up to 512 children and can cancel active work. Study
child removal allows up to 16 TrainingRuns. Persist a unique 8–64 character
ID for this intent. Reuse it with the same review if interrupted. Review
any changed inventory again before approving another intent.

## Inspect training diagnostics

[ReadDiagnostics.java](examples/ReadDiagnostics.java) reads one TrainingRun,
selects its current attempt and counts up to 20 recent events. The example
needs run and diagnostic read access. It makes no changes.

```sh
CP="target/example:target/prokrust-sdk-0.1.0.jar:$(cat target/runtime-classpath)"
java -cp "$CP" ReadDiagnostics event-model
```

Use `diagnosticScope("TrainingRun", run, "")` or `diagnosticScope("Model", model, "")`
for the initial summary. If an attempt is available, copy `getAttemptUid()`
into the scope for detail reads. To poll, pass the pinned scope and previous
summary to `getTrainingDiagnosticsSummary`. It sends both revision and state
token. Keep cached descriptors and provenance on `getNotModified()`.

- **Metrics** use `getTrainingMetricSeries` with a generated
  `GetTrainingMetricSeriesRequest`. Set the pinned scope, 1–8 descriptor
  keys and one axis (`step`, `epoch` or `elapsed` in milliseconds).
  Inclusive `from` and `to` bounds are optional. An explicit zero is preserved.
- **Events** use `getTrainingDiagnosticEvents(scope, 20, "")` to start at the
  latest events. Retain the returned cursor for later polls.
- **Export** starts with `exportTrainingDiagnostics(scope, "")`. Collect
  `getJsonl()` pages while `getHasMore()` is true. Discard partial output
  if the revision changes.

Keep cursors separate for each caller, operation, attempt and query. Pass
them back unchanged, including when catching up across pages. If
`getResync()` is true, discard partial results and restart from a fresh
summary and empty cursor. The SDK returns each page without replay.

## Inspect activities and snapshot history

Use `listActivities(List.of(), List.of(), 50, "")` for unfiltered roots.
Pass a root's `getResourceRef()` to `getActivity`. Planned or inaccessible
steps can lack an identity. For a TrainingRun, PredictionRun or SnapshotBuild,
pass `client.activityReference(kind, resource)` and a null workflow to
`getActivityExecution`. Check `getUnavailableReason()` before using the
result. Pin its Workflow reference on subsequent pages. Activity calls
return up to 200 entries per page.

For counts, call `listSnapshotHistory("TableSnapshot", "events", false, 0, "")`.
Use size 1–100 for rows, `"GraphSnapshot"` for graph history or an empty
parent name and `true` for orphans. For activity and history pages, keep
the filters unchanged and pass `getNextPageToken()` until it is empty.

Use `getTableSnapshotProfile` for publication statistics. Check
`hasRowCount()` before interpreting zero. Pass the manifest digest and
file index from `listTableSnapshotFiles` to `previewTableSnapshot`.
`getTableSnapshotConversionReport` takes the manifest digest and a
zero-based report index. Use an empty digest for a failed conversion.

## Read license reports

Select `LicenseReportScope.LICENSE_REPORT_SCOPE_NAMESPACE` for workspace usage.
Pass this scope to `getLicenseStatus`, then pass the same scope and
`getStatus().getSnapshotId()` to `listLicenseWorkloads(scope, 100, "", snapshotId)`.
Use the next page token with the same snapshot until the token is empty.
On `aborted`, discard the partial list and read the current status again.

Only explicitly selecting `LICENSE_REPORT_SCOPE_INSTALLATION` reads
installation-wide data. These calls omit the workspace namespace and
require additional read permissions. `getLicenseActivation` requires that
scope and reads the administrator view. Keep its DNS challenge private.

## Client behavior

- **Connections.** Use `listConnectorProviders` to choose an enabled provider,
  advertised type, selector version and capabilities. Pass the corresponding
  `ConnectionSpec` to `createSourceConnection`. Wrap a provider selector
  in `ConnectorSelector` for table sources, browsing or inspection. The
  supported providers are GitHub, Databricks, Snowflake, PostgreSQL, Azure
  Data Lake Storage, Amazon Redshift, S3, GCS, BigQuery, Iceberg, Paimon and
  Synthetic. See [Read a public GitHub file](#read-a-public-github-file).
  The SDK checks the provider API group, version, kind and selector version
  before encoding the request. Pass the type and current connection resource to
  `probeSourceConnection`, `browseConnectorSources` and `inspectConnectorSource`.
  Read the connector ProtoJSON bytes from `getResponseJson()`.
- **Pagination.** For `listSourceConnections`, use 0 or 1–12 and start with
  an empty string. Pass back `getContinueToken()` until empty. Browse starts
  with a null parent, page size 0 or 1–1000 and `new byte[0]`. Decode
  the connector page’s base64 `nextPageToken` to bytes for the next call.
  Resource lists for tables, graphs, prediction queries, snapshot preparations,
  table and graph snapshots, snapshot builds, training studies, models, runs
  and inference endpoints return lazy page cursors. Request 0 for the
  default page size or 1–500 explicitly. Restart
  the list if the server returns `out_of_range` for an expired token.
- **Catalog.** Use `getNamespaceSetup`, `getTable`, `getGraph`,
  `getPredictionQuery` and `getSnapshotPreparation` to inspect inputs.
  Pass complete spec objects to `createTable`, `createGraph`,
  `createPredictionQuery`, `previewSnapshotPreparation` and
  `createSnapshotPreparation`.
- **Setup and workloads.** Create and read ArtifactStore, BallistaCluster
  and ProkrustPolicy by their fixed name `default`. For example, use
  `createArtifactStore(spec)` and `getArtifactStore()`. Named methods such
  as `createTableSnapshot(name, spec)`, `createGraphSnapshot`,
  `createSnapshotBuild`, `createTrainingStudy` and `createInferenceEndpoint`
  take a complete spec. Endpoint management does not send online predictions.
- **Runs.** Use `TrainingRunSpec` and `PredictionRunSpec` as shown in
  [Workflow.java](examples/Workflow.java). Keep seeds as strings. Spec numbers must be
  finite and within ±9,007,199,254,740,991. After an ambiguous create result,
  use `getTrainingRun` or `getPredictionRun` and confirm ownership before
  resubmitting. The SDK does not retry writes.
- **Waiting.** Pass the created resource and a deadline duration to
  `waitForTrainingRun` or `waitForPredictionRun`. Both verify the UID and
  wait for the current generation. A failed, cancelled or deleting run
  raises `RunFailedException`. Inspect `run()` for details. A timeout raises
  `HttpTimeoutException`. Interrupting the thread stops the local wait.
  Neither sends a cancellation request. The default poll interval is two
  seconds and each RPC has a 30-second deadline.
- **Results.** `getTrainingRunReport` verifies the training UID.
  `getModelReport(client.getModel(name))` verifies the producing run UID
  in the model's `spec.trainingRunRef`. Read
  `getReportJson()` to access the original JSON text. Pass the digest and
  file index from `listPredictionRunFiles` to `previewPredictionRun`.
  Start both offsets at zero and use `getNextOffset()` for files or
  `getNextRowOffset()` for rows while `getHasMore()` is true. Keep the
  manifest digest fixed across pages. Use `Long.toUnsignedString` for
  protobuf uint64 fields such as byte sizes and row counts.
- **Errors.** Catch `RpcException` before `IOException` to inspect `code()`
  and `httpStatus()`. Check the token and its audience on `unauthenticated`
  and the KSA's workspace permissions on `permission_denied`.

The client supports 121 control RPCs, comprising 107 unary calls and
14 server streams. It includes generated protobuf messages
from [control-proto v0.6.0](https://github.com/prokrust-ai/control-proto/tree/v0.6.0)
under `ai.prokrust.api.v1alpha1`. For connectors use provider discovery.
The client excludes 18 server compatibility stubs comprising the 16 legacy
connection methods, `InspectSource` and `PreviewTable`.

## Development

`mvn -B clean verify` runs the loopback HTTPS tests and builds the binary,
sources and Javadoc JARs. A JDK with `keytool` is required. Tests create a
temporary local certificate and use synthetic credentials.

`./scripts/check.sh` also verifies regeneration, compiles all examples
against the packaged JAR and exercises their typed specs offline.
It needs Python 3.9+, `jq` and
public access to the [pinned schema](sdk.lock.json). Linux x86-64 uses
checksum-verified tools staged under `target` with `curl` and `sha256sum`.
On other platforms install Buf 1.76.0 and protoc 37.0 first. After updating
the [control protocol](https://github.com/prokrust-ai/control-proto) pin,
run `./scripts/generate.sh` and review the generated diff.

The Java models use [pinned schemas](scripts/models.json) from
`prokrust-crds` 0.43.0 and 12 connector releases. The standalone schemas
come from GitHub 1.1.1 and Databricks, Snowflake, PostgreSQL, Azure Data
Lake Storage and Amazon Redshift 1.0.0. Regenerate them offline
with `python3 scripts/generate_models.py` or check for drift with
`python3 scripts/generate_models.py --check`. To refresh the schema input,
use `python3 scripts/extract_models.py` with Python 3.10+, PyYAML 6 and Helm.
The extractor checks the chart and provider SHA-256 digests.

## Release channels

Open a pull request from this repository’s `main` to `pre-release` for a
candidate or to `release` for a stable version. Choose **Create a merge commit**.
The shared workflow checks the merge and tags its second parent, the reviewed
main commit. After the first tag, promotions follow the
[shared version rules](https://github.com/prokrust-ai/github-workflows).

[Shared workflow v1.2.0](https://github.com/prokrust-ai/github-workflows/tree/v1.2.0)
verifies the protected tag and creates a GitHub Release. An unprivileged job
copies the tag version into the POM in the runner checkout. For example,
`v0.1.0-rc.1` produces `ai.prokrust:prokrust-sdk:0.1.0-rc.1` and `v0.4.0`
produces `ai.prokrust:prokrust-sdk:0.4.0`. It tests the client, compiles a
consumer against the binary and checks the packaged POM, sources and Javadoc.

## Signed distribution

The protected `maven-central` signing environment supplies only
`MAVEN_GPG_KEY` and `MAVEN_GPG_PASSPHRASE` to an isolated signing step.
A separate job verifies the pinned signing key, signatures, coordinates and
checksums. Its repository-scoped GitHub token appends one version to the
`maven` branch and attaches the POM, three JARs, signed-file ZIP and public
key to the GitHub Release. The final job resolves the exact dependency with
an empty Maven cache and compiles the example without credentials.

To check an existing release with Maven 3.9+, run
`scripts/verify-consumer.sh v0.4.0`. On GitHub, run **Verify published Java SDK**
from `main` with the same tag. This read-only check compiles a consumer,
compares the resolved POM and JAR with anonymous downloads and verifies their
SHA-256 checksums. It neither submits work nor republishes the release.

If publication stops partway through, rerun the failed jobs for the same
protected tag. A matching version keeps its original signatures. The workflow
uploads missing assets only. Conflicting bytes, an immutable release with
missing assets, or a failed push stop the workflow. Inspect the release and
branch before retrying. Never force-push the repository or replace assets.

### Optional Maven Central deployment

The tag workflow makes no Central submission. The separate Maven `central`
profile remains available for an independently authorized manual deployment
after namespace verification and [publisher eligibility review](https://central.sonatype.org/publish/maven-central-publishing-limits/).
`mvn -B -Pcentral -Dgpg.skip=true verify` checks the profile without signing
or uploading. Keep any [Portal token](https://central.sonatype.org/publish/generate-portal-token/)
in external Maven settings under server ID `central`. The profile requires
manual approval after validation.

## License

[Apache License 2.0](LICENSE)
