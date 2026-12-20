# Prokrust for Java

Use this blocking Java 17 client to prepare data, train a model and preview
batch predictions. It calls the installation's Connect API over HTTPS with a
Kubernetes ServiceAccount (KSA) token.

## Install

Use JDK 17 or newer. Choose an exact version from
[GitHub Releases](https://github.com/prokrust-ai/prokrust-java/releases).
The public `maven` branch serves the SDK without credentials. Use Maven Central
for its dependencies. The examples select release candidate `0.1.0-rc.2`.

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
    <version>0.1.0-rc.2</version>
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
    implementation("ai.prokrust:prokrust-sdk:0.1.0-rc.2")
}
```

For an offline copy, download the Maven ZIP from the release and extract it
to a local repository directory. The archive contains the POM, binary, sources,
Javadoc, checksums and detached signatures. Verify those signatures with the
release's `signing-key.asc` after confirming fingerprint
`1232D004354531CB3BCFC5AF44FBC12EECE79018`.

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

## Prepare Synthetic inputs from scratch

The authoring methods are available on `main`. The published RC2 supports the
training and scoring workflow with existing inputs. To try authoring, build
this checkout with [the development checks](#development).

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
selector version. It uses [the Synthetic tutorial specs](examples/synthetic.json)
to create `fixture`, tables `events` and `reference`, graph `event-graph` and query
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

Build `main` with [the development checks](#development) for these methods.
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

## Client behavior

- **Connections.** Use `listConnectorProviders` to choose an enabled provider,
  advertised type, selector version and capabilities. Supply UTF-8 JSON
  objects as protobuf `ByteString` to `createSourceConnection` and
  `SourceSelector.configJson`. ProtoJSON handles base64. The provider validates
  its schema. Pass the type and current connection resource to
  `probeSourceConnection`, `browseConnectorSources` and `inspectConnectorSource`.
  Read the connector ProtoJSON bytes from `getResponseJson()`.
- **Pagination.** For `listSourceConnections`, use 0 or 1–12 and start with
  an empty string. Pass back `getContinueToken()` until empty. Browse starts
  with a null parent, page size 0 or 1–1000 and `ByteString.EMPTY`. Decode
  the connector page’s base64 `nextPageToken` to bytes for the next call.
  `listTables`, `listTrainingRuns` and `listPredictionRuns` return lazy page
  cursors. Request 0 for the default page size or 1–500 explicitly. Restart
  the list if the server returns `out_of_range` for an expired token.
- **Catalog.** Use `getNamespaceSetup`, `getTable`, `getGraph`,
  `getPredictionQuery` and `getSnapshotPreparation` to inspect inputs.
  Pass complete spec objects to `createTable`, `createGraph`,
  `createPredictionQuery`, `previewSnapshotPreparation` and
  `createSnapshotPreparation`.
- **Runs.** Pass the CRD's `spec` object to `createTrainingRun` or
  `createPredictionRun` as a protobuf `Struct`. `ProkrustClient.parseSpec`
  reads a JSON object. Keep seed strings quoted. Struct numbers must be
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
- **Results.** `getTrainingRunReport` verifies the training UID. Read
  `getReportJson()` to access the original JSON text. Pass the digest and
  file index from `listPredictionRunFiles` to `previewPredictionRun`.
  Start both offsets at zero and use `getNextOffset()` for files or
  `getNextRowOffset()` for rows while `getHasMore()` is true. Keep the
  manifest digest fixed across pages. Use `Long.toUnsignedString` for
  protobuf uint64 fields such as byte sizes and row counts.
- **Errors.** Catch `RpcException` before `IOException` to inspect `code()`
  and `httpStatus()`. Check the token and its audience on `unauthenticated`
  and the KSA's workspace permissions on `permission_denied`.

This checkout supports 33 unary calls and 14 server streams. It includes generated protobuf messages
from [control-proto v0.6.0](https://github.com/prokrust-ai/control-proto/tree/v0.6.0)
under `ai.prokrust.api.v1alpha1`. The client has no table profiling or
online inference methods. For connectors use
provider discovery. The 16 legacy connection methods, `InspectSource` and
`PreviewTable` are compatibility stubs on the server.

## Development

`mvn -B clean verify` runs the loopback HTTPS tests and builds the binary,
sources and Javadoc JARs. A JDK with `keytool` is required. Tests create a
temporary local certificate and use synthetic credentials.

`./scripts/check.sh` also verifies regeneration and compiles all examples
against the packaged JAR and its runtime dependencies. It needs Python 3.9+, `jq` and
public access to the [pinned schema](sdk.lock.json). Linux x86-64 uses
checksum-verified tools staged under `target` with `curl` and `sha256sum`.
On other platforms install Buf 1.76.0 and protoc 37.0 first. After updating
the [control protocol](https://github.com/prokrust-ai/control-proto) pin,
run `./scripts/generate.sh` and review the generated diff.

## Release channels

Open a pull request from this repository’s `main` to `pre-release` for a
candidate or to `release` for a stable version. Choose **Create a merge commit**.
The shared workflow checks the merge and tags its second parent, the reviewed
main commit. The first version is `v0.1.0-rc.1` or `v0.1.0`. Subsequent
promotions follow the [shared version rules](https://github.com/prokrust-ai/github-workflows).

[Shared workflow v1.2.0](https://github.com/prokrust-ai/github-workflows/tree/v1.2.0)
verifies the protected tag and creates a GitHub Release. An unprivileged job
copies the tag version into the POM in the runner checkout. For example,
`v0.1.0-rc.1` produces `ai.prokrust:prokrust-sdk:0.1.0-rc.1` and `v0.1.0`
produces `ai.prokrust:prokrust-sdk:0.1.0`. It tests the client, compiles a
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
`scripts/verify-consumer.sh v0.1.0-rc.1`. On GitHub, run **Verify published Java SDK**
from `main` with the same tag. This read-only check compiles the current example,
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
