package ai.prokrust.sdk;

import static org.junit.jupiter.api.Assertions.*;

import ai.prokrust.api.v1alpha1.ConnectionType;
import ai.prokrust.api.v1alpha1.Resource;
import ai.prokrust.sdk.model.*;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ModelTest extends LocalServer {
    @Test void creationAndReplacementHaveNoRawAuthoringEntrypoints() {
        assertEquals(15, ControlSpec.class.getPermittedSubclasses().length);
        assertEquals(6, ConnectionSpec.class.getPermittedSubclasses().length);
        assertEquals(6, SelectorConfig.class.getPermittedSubclasses().length);
        for (var method : ProkrustClient.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(method.getModifiers())) continue;
            var signature = method.toGenericString();
            assertFalse(signature.contains("protobuf.Struct") || signature.contains("protobuf.ByteString")
                    || signature.contains("v1alpha1.SourceSelector") || signature.contains("parseSpec"), signature);
            String name = method.getName();
            if (name.matches("(create|update).*|previewSnapshotPreparation") && !name.equals("createSourceConnection")) {
                var parameters = method.getParameterTypes();
                var type = parameters[parameters.length - 1];
                assertEquals(name.replaceFirst("^(create|update|preview)", "") + "Spec", type.getSimpleName());
                assertTrue(type.isRecord());
            }
        }
    }

    @Test void authoringChecksPresenceBoundsAndCrossFieldRulesBeforeCredentialAccess() throws Exception {
        var run = TrainingRunSpec.from(example(TrainingRunSpec.class));
        assertEquals("42", run.seed());
        assertNull(run.anchors());
        assertEquals(TrainingRunSpec.Model.Family.HETERO_COUNT_TIME_V2, run.model().family());
        assertThrows(IllegalArgumentException.class, () -> TrainingRunSpec.builder().build());
        assertThrows(IllegalArgumentException.class, () -> run.toBuilder().seed("01").build());
        assertThrows(IllegalArgumentException.class, () -> run.toBuilder().cpuWorkers(65).build());
        assertThrows(IllegalArgumentException.class, () -> run.model().toBuilder().layers(2).build());
        assertThrows(IllegalArgumentException.class, () -> run.model().toBuilder().dropout(Double.NaN).build());
        assertThrows(IllegalArgumentException.class, () -> run.model().toBuilder().learningRate(Double.POSITIVE_INFINITY).build());
        assertThrows(IllegalArgumentException.class, () -> run.model().toBuilder().validationIntervalSteps(9007199254740992L).build());
        assertThrows(IllegalArgumentException.class, () -> run.split().toBuilder().validation(-1).build());
        assertThrows(IllegalArgumentException.class, () -> ResourceRequirements.builder().limits(Map.of()).build());
        assertThrows(IllegalArgumentException.class, () -> SnapshotPreparationSpec.Table.builder().build());
        assertThrows(IllegalArgumentException.class, () -> TableSpec.Ingestion.Column.Source.builder()
                .name("column").position(1).build());
        assertThrows(IllegalArgumentException.class, () -> new SyntheticSelector(null));
        assertThrows(IllegalArgumentException.class, () -> IcebergSelector.builder().snapshotId("1").tag("current").build());
        assertThrows(IllegalArgumentException.class, () -> IcebergSelector.builder().table("events").build());
        assertThrows(IllegalArgumentException.class, () -> new BigQuerySelector("events", BigQuerySelector.Kind.TABLE, null));
        assertThrows(IllegalArgumentException.class, () -> SyntheticConnectionSpec.builder()
                .partitions(1).seed(42).rowsPerPartition(100001).build());
        assertEquals(0, rotations.get());
        assertTrue(requests.isEmpty());
    }

    @Test void readsAreImmutableAndRefuseLossyReplacements() throws Exception {
        var model = TrainingRunSpec.from(example(TrainingRunSpec.class)).model();
        var fanout = new ArrayList<>(model.fanout());
        var copy = model.toBuilder().fanout(fanout).build();
        fanout.clear();
        assertEquals(model, copy);
        assertThrows(UnsupportedOperationException.class, () -> copy.fanout().add(3));
        var limits = new HashMap<>(Map.of("cpu", "1"));
        var override = RetryResources.builder().limits(limits).build();
        limits.clear();
        assertEquals("1", override.limits().get("cpu"));
        assertNull(override.requests());
        assertThrows(UnsupportedOperationException.class, () -> override.limits().clear());
        var original = specimen("TableSpec");
        var table = TableSpec.from(projected(original.toString()));
        assertInstanceOf(SyntheticSelector.class, table.source().selector().config());
        assertFalse(table.columns().get(0).feature());
        var edited = table.toBuilder().ingestion(TableSpec.Ingestion.builder().maxParallelWorkers(2).build()).build();
        assertNull(table.ingestion());
        assertEquals(2, edited.ingestion().maxParallelWorkers());
        original.addProperty("futureField", "private");
        assertThrows(IOException.class, () -> TableSpec.from(projected(original.toString())));
        var unknown = specimen("TrainingRunSpec");
        unknown.addProperty("evaluationMode", "unrecognized");
        assertThrows(IOException.class, () -> TrainingRunSpec.from(projected(unknown.toString())));
        assertThrows(IOException.class, () -> TrainingRunSpec.from(RUN));
        String sha = "sha256:" + "a".repeat(64);
        var read = ModelSpec.from(projected("""
                {"artifact":{"digest":"%1$s","mediaType":"application/octet-stream","sizeBytes":17,"uri":"object"},
                 "formatVersion":"prokrust.model/v2","graphSnapshotDigest":"%1$s","queryDigest":"%1$s",
                 "task":"Regression","trainingInputDigest":"%1$s","trainingResultDigest":"%1$s",
                 "trainingRunRef":{"name":"producer","uid":"producer-uid"}}
                """.formatted(sha)));
        assertEquals("producer-uid", read.trainingRunRef().uid());
        assertEquals(ModelSpec.Task.REGRESSION, read.task());
    }

    private static JsonObject decoded(JsonObject body, String key) {
        var bytes = Base64.getDecoder().decode(body.get(key).getAsString());
        return JsonParser.parseString(new String(bytes, StandardCharsets.UTF_8)).getAsJsonObject();
    }

    private void provider(ConnectionSpec connection, SelectorConfig config, String field, String value) throws Exception {
        var type = ConnectionType.newBuilder().setApiVersion(connection.apiVersion())
                .setKind(connection.connectionKind()).build();
        var selected = new ConnectorSelector("v1", config);
        reply(SUCCESS);
        var result = client.createSourceConnection(type, "demo", connection);
        var create = requests.get(requests.size() - 1).body();
        var spec = decoded(create, "specJson");
        assertFalse(spec.has("apiVersion") || spec.has("connectionKind"));
        Resource stored = projected(spec.toString());
        assertEquals(connection, connection.getClass().getMethod("from", Resource.class).invoke(null, stored));
        reply("{}");
        client.inspectConnectorSource(type, result, selected);
        var inspect = requests.get(requests.size() - 1).body().getAsJsonObject("selector");
        assertEquals("v1", inspect.get("schemaVersion").getAsString());
        var wire = decoded(inspect, "configJson");
        assertEquals(value, wire.get(field).getAsString());
        assertFalse(wire.has("schemaVersion") || wire.has("connectionKind"));
        var current = TableSpec.from(example(TableSpec.class));
        var ref = new TableSpec.Source.ConnectionRef(type.getApiVersion(), type.getKind(), result.getName());
        var table = current.toBuilder().source(new TableSpec.Source(ref, selected)).build();
        reply(SUCCESS);
        client.createTable("demo", table);
        var sent = requests.get(requests.size() - 1).body().getAsJsonObject("spec");
        assertEquals(wire, sent.getAsJsonObject("source").getAsJsonObject("selector").get("config"));
        assertEquals(table, TableSpec.from(projected(sent.toString())));
        var wrong = type.toBuilder().setApiVersion("different.example/v1").build();
        assertThrows(IllegalArgumentException.class, () -> client.createSourceConnection(wrong, "demo", connection));
        assertThrows(IllegalArgumentException.class, () -> client.inspectConnectorSource(wrong, result, selected));
        assertThrows(IllegalArgumentException.class, () -> new TableSpec.Source(ref.toBuilder().kind("Unknown").build(), selected));
    }

    @Test void allProviderConfigsBindToExactApiVersionKindAndSelectorVersion() throws Exception {
        var email = "analytics@example-project.iam.gserviceaccount.com";
        var arn = "arn:aws:iam::123456789012:role/analytics";
        provider(SyntheticConnectionSpec.builder().seed(42).partitions(2).rowsPerPartition(0).build(),
                new SyntheticSelector(SyntheticSelector.Dataset.EVENTS), "dataset", "events");
        provider(S3ConnectionSpec.builder().bucket("data").region("us-east-1").prefix("").bucketOwner("123456789012")
                        .expectedPrincipalArn(arn).credentialsSecretRef(new S3ConnectionSpec.CredentialsSecretRef("access")).build(),
                new S3Selector(S3Selector.Kind.OBJECT, "events/day"), "kind", "object");
        provider(GCSConnectionSpec.builder().bucket("data").prefix("").bucketProjectNumber("123456")
                        .expectedServiceAccountEmail(email).authMode(GCSConnectionSpec.AuthMode.IMPERSONATION).build(),
                new GCSSelector(GCSSelector.Kind.PREFIX, "events/"), "kind", "prefix");
        provider(BigQueryConnectionSpec.builder().project("example-project").billingProject("example-project")
                        .location("us").datasets(List.of("analytics")).expectedServiceAccountEmail(email)
                        .authMode(BigQueryConnectionSpec.AuthMode.IMPERSONATION).build(),
                new BigQuerySelector("analytics", BigQuerySelector.Kind.TABLE, "events"), "table", "events");
        provider(IcebergConnectionSpec.builder().metadataPath("events/metadata.json")
                        .credentialsSecretRef(new IcebergConnectionSpec.CredentialsSecretRef("access"))
                        .storage(IcebergConnectionSpec.Storage.builder().backend(IcebergConnectionSpec.Storage.Backend.S3)
                                .bucket("data").prefix("").region("us-east-1").expectedPrincipal(arn).build()).build(),
                IcebergSelector.builder().snapshotId("1844674407370955161").build(), "snapshotId", "1844674407370955161");
        provider(PaimonConnectionSpec.builder().warehousePath("data")
                        .credentialsSecretRef(new PaimonConnectionSpec.CredentialsSecretRef("access"))
                        .storage(PaimonConnectionSpec.Storage.builder().backend(PaimonConnectionSpec.Storage.Backend.GCS)
                                .bucket("data").prefix("").expectedPrincipal(email).build()).build(),
                PaimonSelector.builder().database("prod").table("events").build(), "database", "prod");
        assertEquals(18, requests.size());
    }
}
