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
against the packaged JAR and its runtime dependencies. It needs `jq` and
public access to the [pinned schema](sdk.lock.json). Linux x86-64 uses
checksum-verified tools staged under `target` with `curl` and `sha256sum`.
On other platforms install Buf 1.76.0 and protoc 37.0 first. After updating
the [control protocol](https://github.com/prokrust-ai/control-proto) pin,
run `./scripts/generate.sh` and review the generated diff.

## Maven Central release

The optional `central` profile signs the POM and JARs and stages the release
for validation. Use it only in a trusted release job for the verified
`ai.prokrust` namespace.

1. Inject the [Maven GPG plugin](https://maven.apache.org/plugins/maven-gpg-plugin/sign-mojo.html)
   inputs from the release secret store. Set `MAVEN_GPG_KEY` to the exported
   signing key, `MAVEN_GPG_PASSPHRASE` for a protected key and
   `MAVEN_GPG_KEY_FINGERPRINT` when selecting from multiple keys. The pure
   Java signer reads these variables directly. Publish the matching public key.
2. Use a temporary Maven settings file outside the checkout with the
   [Central Portal](https://central.sonatype.org/publish/publish-portal-maven/)
   user token pair supplied by the job.

   ```xml
   <settings>
     <servers>
       <server>
         <id>central</id>
         <username>${env.CENTRAL_USERNAME}</username>
         <password>${env.CENTRAL_PASSWORD}</password>
       </server>
     </servers>
   </settings>
   ```

3. Run `mvn -B -s "$MAVEN_SETTINGS" -Pcentral clean deploy` with
   `MAVEN_SETTINGS` pointing to that file. Review the validated deployment
   and publish it in the [Portal](https://central.sonatype.com/publishing/deployments).
   Automatic publication is disabled.

For a configuration check without signing or uploading, run
`mvn -B -Pcentral -Dgpg.skip=true verify`.

## License

[Apache License 2.0](LICENSE)

## Release channels

Open a pull request from this repository’s `main` to `pre-release` for a
candidate or to `release` for a stable version. Choose **Create a merge commit**.
The shared workflow checks the merge and tags its second parent, the reviewed
main commit. The first version is `v0.1.0-rc.1` or `v0.1.0`. Subsequent
promotions follow the [shared version rules](https://github.com/prokrust-ai/github-workflows).

The initial workflow pin tracks [control SDK support](https://github.com/prokrust-ai/github-workflows/pull/12).
Before the first promotion, switch to the reviewed release of those workflows
and complete release App and identity federation enrollment.
The tag workflow creates a GitHub Release. Registry publication is separate.
