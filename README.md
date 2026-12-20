# Prokrust for Java

Use this blocking Java 17 client to read a workspace, train a model and preview
batch predictions. It calls the installation's Connect API over HTTPS with a
Kubernetes ServiceAccount (KSA) token.

## Install

Build from this checkout with JDK 17 or newer and Maven 3.9 or newer.
`mvn -B clean install` installs the library in your local Maven repository.
Add this dependency to your application.

```xml
<dependency>
  <groupId>ai.prokrust</groupId>
  <artifactId>prokrust-sdk</artifactId>
  <version>0.1.0</version>
</dependency>
```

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

## Client behavior

- **Discovery and inputs.** Use `getNamespaceSetup`, `listConnectorProviders`,
  `getTable`, `getPredictionQuery` and `getSnapshotPreparation`.
  `listTables`, `listTrainingRuns` and `listPredictionRuns` return lazy page
  cursors. Request 0 for the default page size or 1–500 explicitly. Restart
  the list if the server returns `out_of_range` for an expired token.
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

Version 0.1 supports 15 unary calls. It includes generated protobuf messages
under `ai.prokrust.api.v1alpha1`. The client has no watch, log streaming,
download, table profiling or online inference methods. For connectors use
provider discovery. The 16 legacy connection methods, `InspectSource` and
`PreviewTable` are compatibility stubs on the server.

## Development

`mvn -B clean verify` runs the loopback HTTPS tests and builds the binary,
sources and Javadoc JARs. A JDK with `keytool` is required. Tests create a
temporary local certificate and use synthetic credentials.

`./scripts/check.sh` also verifies regeneration and compiles the workflow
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

## Maven Central release

Before promoting, complete release App and promotion identity enrollment.
[Verify the namespace](https://central.sonatype.org/register/namespace/)
`ai.prokrust` and confirm publisher access. Publish the OpenPGP public key
for [Central signature verification](https://central.sonatype.org/publish/requirements/).
Restrict the GitHub environment `maven-central` to protected release tags.
Set these environment secrets.

| Secret | Value |
| --- | --- |
| `CENTRAL_USERNAME` | Username from the [Portal user token](https://central.sonatype.org/publish/generate-portal-token/) |
| `CENTRAL_PASSWORD` | Password from the same token pair |
| `MAVEN_GPG_KEY` | ASCII-armored export of one passphrase-protected OpenPGP secret signing key |
| `MAVEN_GPG_PASSPHRASE` | Passphrase for that signing key |

Rotate the token before expiry. The protected job downloads only the tested
files. It signs each file, verifies the signatures and adds checksums. The
[Portal API](https://central.sonatype.org/publish/publish-portal-api/) receives
a `USER_MANAGED` bundle. Once validated, the job compares all four staged files
with the originals. **Manual publication is required.** Review the deployment ID,
version and signatures in the [Portal](https://central.sonatype.com/publishing/deployments).
After approval, verify the exact dependency in a clean Maven application with
a fresh local repository. Use the coordinates above and compile the
[workflow example](examples/Workflow.java) without running it.

### Recover an interrupted release

Inspect the Portal deployment history and original job summary before retrying.
Wait for any pending validation or publication to settle. For a validated
deployment, check the staged files and approve the original deployment. If
the upload never arrived, rerun the original tag workflow. It checks published
and validated copies first and stops on mismatched files. For a failed
validation, inspect the Portal errors before deciding whether a corrected
version is needed. Keep tags and published versions immutable.

The separate Maven `central` profile remains available to maintainers.
`mvn -B -Pcentral -Dgpg.skip=true verify` checks configuration without signing
or uploading. GitHub staging uses the Portal API directly, so Maven plugins
never receive the signing key or Portal token.

## License

[Apache License 2.0](LICENSE)
