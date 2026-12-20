package ai.prokrust.sdk;

import static org.junit.jupiter.api.Assertions.*;

import ai.prokrust.api.v1alpha1.*;
import ai.prokrust.sdk.model.*;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class LifecycleTest extends LocalServer {
    private static final String VERSION = "00042+/=opaque";
    private static final Resource CURRENT = RUN.toBuilder().setResourceVersion(VERSION).build();
    private static final Resource DEFAULT = CURRENT.toBuilder().setName("default").build();
    private static final String OBSERVED = """
            {"namespace":"analytics","name":"demo","uid":"uid","resourceVersion":"review/77"}
            """;
    private static final String ACCEPTED = "{\"resource\":" + OBSERVED + ",\"deletionRequested\":true}";
    private static final String CHILD = "{\"kind\":\"TrainingRun\",\"name\":\"trial\",\"uid\":\"trial-uid\"}";
    private static final String MODEL = "{\"kind\":\"Model\",\"name\":\"model\",\"uid\":\"model-uid\"}";
    private static final String QUERY = "{\"allowed\":false,\"permissionsKnown\":true,\"resource\":" + OBSERVED
            + ",\"queryCascade\":{\"allowed\":true,\"permissionsKnown\":true,\"children\":[" + MODEL + "," + CHILD + "]}}";
    private static final String STUDY = "{\"allowed\":true,\"permissionsKnown\":true,\"resource\":" + OBSERVED
            + ",\"studyChildren\":{\"allowed\":true,\"permissionsKnown\":true,\"children\":[" + CHILD + "]}}";
    private static final String BUILD = """
            {"namespace":"analytics","name":"build-123","uid":"build-uid","resourceVersion":"build/1",
             "spec":{"request":{"requestId":"retry-001","snapshotRef":{"kind":"TableSnapshot","name":"demo","uid":"uid"}}}}
            """;
    private static final BuildAttemptReference FAILED = BuildAttemptReference.newBuilder()
            .setName("build-123").setUid("build-uid").setOrdinal(2).build();

    private JsonObject request(String method, Resource owner) {
        var last = requests.get(requests.size() - 1);
        assertEquals("/prokrust.api.v1alpha1." + method, last.path());
        assertEquals("Bearer ksa-" + requests.size(), last.headers().getFirst("Authorization"));
        assertEquals("1", last.headers().getFirst("Connect-Protocol-Version"));
        assertEquals("POST", last.method());
        assertEquals(owner.getNamespace(), last.body().get("namespace").getAsString());
        assertEquals(owner.getName(), last.body().get("name").getAsString());
        assertEquals(owner.getUid(), last.body().get("uid").getAsString());
        if (owner.getResourceVersion().isEmpty()) assertFalse(last.body().has("resourceVersion"));
        else assertEquals(owner.getResourceVersion(), last.body().get("resourceVersion").getAsString());
        return last.body();
    }

    private void mutation(String path, Resource owner, Callable<Resource> action, String spec) throws Exception {
        reply(OBSERVED.replace("demo", owner.getName()));
        assertEquals("review/77", action.call().getResourceVersion());
        var body = request(path, owner);
        if (spec == null) assertFalse(body.has("spec"));
        else assertEquals(JsonParser.parseString(spec), body.get("spec"));
    }

    @Test
    void fullSpecReplacementsAndTitlePresence() throws Exception {
        mutation("CatalogService/UpdateTable", CURRENT,
                () -> client.updateTable(CURRENT, TableSpec.from(example(TableSpec.class))),
                specimen("TableSpec").toString());
        mutation("CatalogService/UpdateGraph", CURRENT,
                () -> client.updateGraph(CURRENT, GraphSpec.from(example(GraphSpec.class))),
                specimen("GraphSpec").toString());
        mutation("CatalogService/UpdatePredictionQuery", CURRENT,
                () -> client.updatePredictionQuery(CURRENT, PredictionQuerySpec.from(example(PredictionQuerySpec.class))),
                specimen("PredictionQuerySpec").toString());
        mutation("CatalogService/UpdateBallistaCluster", DEFAULT,
                () -> client.updateBallistaCluster(DEFAULT, BallistaClusterSpec.from(example(BallistaClusterSpec.class))),
                specimen("BallistaClusterSpec").toString());
        mutation("CatalogService/UpdateProkrustPolicy", DEFAULT,
                () -> client.updateProkrustPolicy(DEFAULT, ProkrustPolicySpec.from(example(ProkrustPolicySpec.class))),
                specimen("ProkrustPolicySpec").toString());
        mutation("PredictionService/UpdateInferenceEndpoint", CURRENT,
                () -> client.updateInferenceEndpoint(CURRENT, InferenceEndpointSpec.from(example(InferenceEndpointSpec.class))),
                specimen("InferenceEndpointSpec").toString());
        for (String title : List.of("A new title", "")) {
            mutation("CatalogService/SetResourceTitle", CURRENT, () -> client.setResourceTitle("Table", CURRENT, title), null);
            var body = request("CatalogService/SetResourceTitle", CURRENT);
            assertEquals("Table", body.get("kind").getAsString());
            assertEquals(title, body.get("title").getAsString());
        }
        assertThrows(IllegalArgumentException.class, () -> client.setResourceTitle("Table", CURRENT, null));
        assertThrows(IllegalArgumentException.class, () -> client.setResourceTitle("Table", CURRENT, "a\nb"));
        assertThrows(IllegalArgumentException.class, () -> client.setResourceTitle("Table", CURRENT, "x".repeat(121)));
        assertThrows(IllegalArgumentException.class, () -> client.setResourceTitle("SnapshotBuild", CURRENT, ""));
        assertEquals(8, requests.size());
    }

    @Test
    void cancellationIsPinnedAndPreservesDisposition() throws Exception {
        mutation("CatalogService/CancelGraphSnapshot", CURRENT, () -> client.cancelGraphSnapshot(CURRENT), null);
        mutation("CatalogService/CancelTableSnapshot", CURRENT, () -> client.cancelTableSnapshot(CURRENT), null);
        mutation("CatalogService/CancelSnapshotPreparation", CURRENT, () -> client.cancelSnapshotPreparation(CURRENT), null);
        mutation("PredictionService/CancelPredictionRun", CURRENT, () -> client.cancelPredictionRun(CURRENT), null);
        mutation("TrainingService/CancelTrainingRun", CURRENT, () -> client.cancelTrainingRun(CURRENT), null);
        mutation("TrainingService/CancelTrainingStudy", CURRENT, () -> client.cancelTrainingStudy(CURRENT), null);
        reply("{\"resource\":" + OBSERVED + ",\"disposition\":\"CANCELLATION_DISPOSITION_TOO_LATE\"}");
        assertEquals(CancellationDisposition.CANCELLATION_DISPOSITION_TOO_LATE,
                client.cancelSnapshotBuild(CURRENT).getDisposition());
        request("CatalogService/CancelSnapshotBuild", CURRENT);
    }

    @Test
    void retryPinsDistinctBuildToOriginalSnapshotAndId() throws Exception {
        var placement = PlacementTemplateReference.newBuilder().setName("cpu").build();
        var resources = RetryResources.builder().requests(Map.of("cpu", "2")).build();
        reply(BUILD);
        var result = client.retrySnapshot("TableSnapshot", RUN, "retry-001", resources, placement);
        assertEquals("build-uid", result.getUid());
        var body = request("CatalogService/RetrySnapshot", RUN);
        assertEquals("TableSnapshot", body.get("kind").getAsString());
        assertEquals("retry-001", body.get("requestId").getAsString());
        assertEquals("cpu", body.getAsJsonObject("placementTemplateRef").get("name").getAsString());
        assertEquals("2", body.getAsJsonObject("resources").getAsJsonObject("requests").get("cpu").getAsString());
        for (var wrong : List.of(BUILD.replace("retry-001", "mismatch"), BUILD.replace("demo", "different"),
                BUILD.replace("TableSnapshot", "GraphSnapshot"), BUILD.replace("\"uid\":\"uid\"", "\"uid\":\"other\""),
                OBSERVED)) {
            reply(wrong);
            assertThrows(IOException.class, () -> client.retrySnapshot("TableSnapshot", RUN, "retry-001"));
        }
        assertThrows(IllegalArgumentException.class, () -> client.retrySnapshot("SnapshotBuild", RUN, "retry-001"));
        assertThrows(IllegalArgumentException.class, () -> client.retrySnapshot("TableSnapshot", RUN, "UPPERCASE"));
        assertEquals(6, requests.size());
    }

    @Test
    void preparationCommandsCarryTheExactAttemptAndSequence() throws Exception {
        var resources = RetryResources.builder().limits(Map.of("memory", "2Gi")).build();
        reply(OBSERVED);
        client.retrySnapshotPreparation(CURRENT, "command-1", 3, List.of(FAILED), Map.of("$graph", resources));
        var body = request("CatalogService/RetrySnapshotPreparation", CURRENT);
        assertEquals("command-1", body.get("commandId").getAsString());
        assertEquals("3", body.get("sequence").getAsString());
        assertEquals(JsonParser.parseString("[{\"name\":\"build-123\",\"uid\":\"build-uid\",\"ordinal\":2}]"),
                body.get("failedBuildRefs"));
        assertEquals(JsonParser.parseString("{\"limits\":{\"memory\":\"2Gi\"}}"),
                body.getAsJsonObject("resourceOverrides").get("$graph"));
        for (long sequence : List.of(0L, 9007199254740992L)) {
            assertThrows(IllegalArgumentException.class, () -> client.retrySnapshotPreparation(
                    CURRENT, "command-1", sequence, List.of(FAILED), Map.of()));
        }
        for (var attempts : List.of(List.<BuildAttemptReference>of(), List.of(FAILED, FAILED),
                List.of(FAILED.toBuilder().clearOrdinal().build()), Collections.nCopies(66, FAILED))) {
            assertThrows(IllegalArgumentException.class, () -> client.retrySnapshotPreparation(
                    CURRENT, "command-1", 3, attempts, Map.of()));
        }
        assertEquals(1, requests.size());
    }

    private void ordinary(String method, Resource owner, Callable<DeleteResourceResponse> action) throws Exception {
        reply(ACCEPTED.replace("demo", owner.getName()));
        assertTrue(action.call().getDeletionRequested());
        var body = request(method, owner);
        assertFalse(body.has("queryCascade"));
        assertFalse(body.has("studyChildren"));
    }

    @Test
    void ordinaryDeletionNeverEscalates() throws Exception {
        ordinary("CatalogService/DeleteArtifactStore", DEFAULT, () -> client.deleteArtifactStore(DEFAULT));
        ordinary("CatalogService/DeleteBallistaCluster", DEFAULT, () -> client.deleteBallistaCluster(DEFAULT));
        ordinary("CatalogService/DeleteProkrustPolicy", DEFAULT, () -> client.deleteProkrustPolicy(DEFAULT));
        ordinary("CatalogService/DeleteGraph", CURRENT, () -> client.deleteGraph(CURRENT));
        ordinary("CatalogService/DeleteGraphSnapshot", CURRENT, () -> client.deleteGraphSnapshot(CURRENT));
        ordinary("CatalogService/DeletePredictionQuery", CURRENT, () -> client.deletePredictionQuery(CURRENT));
        ordinary("CatalogService/DeleteSnapshotBuild", CURRENT, () -> client.deleteSnapshotBuild(CURRENT));
        ordinary("CatalogService/DeleteSnapshotPreparation", CURRENT, () -> client.deleteSnapshotPreparation(CURRENT));
        ordinary("CatalogService/DeleteTable", CURRENT, () -> client.deleteTable(CURRENT));
        ordinary("CatalogService/DeleteTableSnapshot", CURRENT, () -> client.deleteTableSnapshot(CURRENT));
        ordinary("TrainingService/DeleteModel", CURRENT, () -> client.deleteModel(CURRENT));
        ordinary("TrainingService/DeleteTrainingRun", CURRENT, () -> client.deleteTrainingRun(CURRENT));
        ordinary("TrainingService/DeleteTrainingStudy", CURRENT, () -> client.deleteTrainingStudy(CURRENT));
        ordinary("PredictionService/DeleteInferenceEndpoint", CURRENT, () -> client.deleteInferenceEndpoint(CURRENT));
        ordinary("PredictionService/DeletePredictionRun", CURRENT, () -> client.deletePredictionRun(CURRENT));
        var type = ConnectionType.newBuilder().setApiVersion("example.org/v5").setKind("ExampleConnection").build();
        reply("{\"deletionRequested\":true}");
        assertFalse(client.deleteSourceConnection(type, CURRENT).hasResource());
        var ref = request("ProviderCatalogService/DeleteSourceConnection", CURRENT).getAsJsonObject("type");
        assertEquals("example.org/v5", ref.get("apiVersion").getAsString());
        assertEquals("ExampleConnection", ref.get("kind").getAsString());
    }

    @Test
    void cascadeRequiresTheReviewAndUsesItsOwnVersionAndExactChildren() throws Exception {
        reply(QUERY);
        var query = client.reviewDeletion("PredictionQuery", CURRENT);
        assertFalse(query.response().getAllowed());
        assertEquals("PredictionQuery", request("CatalogService/ReviewDeletion", RUN).get("kind").getAsString());
        replies.add(new Response(503, "{\"code\":\"unavailable\"}"));
        assertThrows(RpcException.class, () -> client.deletePredictionQueryCascade(query, "remove-001"));
        var first = request("CatalogService/DeletePredictionQuery", query.resource());
        assertFalse(first.has("studyChildren"));
        assertEquals(JsonParser.parseString("{\"requestId\":\"remove-001\",\"children\":[" + MODEL + "," + CHILD + "]}"),
                first.get("queryCascade"));
        assertEquals(2, requests.size());
        assertThrows(IllegalArgumentException.class, () -> client.deletePredictionQueryCascade(query, "different-id"));
        reply(ACCEPTED);
        client.deletePredictionQueryCascade(query, "remove-001");
        assertEquals(first, request("CatalogService/DeletePredictionQuery", query.resource()));
        reply(STUDY);
        var study = client.reviewDeletion("TrainingStudy", "demo", "uid");
        assertThrows(IllegalArgumentException.class, () -> client.deleteTrainingStudyWithChildren(query, "remove-001"));
        assertThrows(IllegalArgumentException.class, () -> client.deleteTrainingStudyWithChildren(study, "short"));
        try (var other = builder().serviceAccountToken(() -> "separate").build()) {
            assertThrows(IllegalArgumentException.class, () -> other.deleteTrainingStudyWithChildren(study, "remove-002"));
        }
        reply(ACCEPTED);
        client.deleteTrainingStudyWithChildren(study, "remove-002");
        var second = request("TrainingService/DeleteTrainingStudy", study.resource());
        assertFalse(second.has("queryCascade"));
        assertEquals(JsonParser.parseString("{\"requestId\":\"remove-002\",\"children\":[" + CHILD + "]}"),
                second.get("studyChildren"));
        assertEquals(5, requests.size());
    }

    private static String children(int count) {
        return IntStream.range(0, count).mapToObj(i -> CHILD.replace("trial", "trial-" + i))
                .collect(Collectors.joining(","));
    }

    @Test
    void deniedOrAmbiguousReviewsNeverSendDeletion() throws Exception {
        for (var invalid : List.of(QUERY.replace("\"allowed\":true", "\"allowed\":false"),
                QUERY.replace("\"permissionsKnown\":true", "\"permissionsKnown\":false"),
                QUERY.replace("\"queryCascade\":", "\"managed\":true,\"queryCascade\":"),
                QUERY.replace("\"children\":", "\"blockers\":[" + MODEL + "],\"children\":"),
                QUERY.replace(MODEL, CHILD), QUERY.replace("model-uid", "trial-uid"),
                QUERY.replace("Model", "Table"), QUERY.replace("model-uid", ""),
                QUERY.replace(MODEL + "," + CHILD, children(513)))) {
            reply(invalid);
            var review = client.reviewDeletion("PredictionQuery", CURRENT);
            assertThrows(IllegalStateException.class, () -> client.deletePredictionQueryCascade(review, "remove-001"));
        }
        for (var invalid : List.of(STUDY.replace(CHILD, MODEL), STUDY.replace(CHILD, children(17)),
                STUDY.replaceFirst("true", "false"), STUDY.replace(CHILD, CHILD + "," + CHILD))) {
            reply(invalid);
            var review = client.reviewDeletion("TrainingStudy", CURRENT);
            assertThrows(IllegalStateException.class, () -> client.deleteTrainingStudyWithChildren(review, "remove-001"));
        }
        assertTrue(requests.stream().allMatch(r -> r.path().endsWith("/ReviewDeletion")));
    }

    @Test
    void missingPreconditionsAndIdentityChangesFailClosed() throws Exception {
        for (var invalid : List.of(RUN, CURRENT.toBuilder().clearName().build(), CURRENT.toBuilder().clearUid().build(),
                CURRENT.toBuilder().setNamespace("other").build())) {
            assertThrows(IllegalArgumentException.class, () -> client.deleteGraph(invalid));
            assertThrows(IllegalArgumentException.class, () -> client.cancelTrainingRun(invalid));
            assertThrows(IllegalArgumentException.class, () -> client.updateTable(invalid, TableSpec.from(example(TableSpec.class))));
        }
        assertTrue(requests.isEmpty());
        reply(QUERY.replace("review/77", ""));
        assertThrows(IOException.class, () -> client.reviewDeletion("PredictionQuery", CURRENT));
        reply(OBSERVED.replace("\"uid\":\"uid\"", "\"uid\":\"other\""));
        assertThrows(IOException.class, () -> client.cancelPredictionRun(CURRENT));
        reply(ACCEPTED.replace("\"uid\":\"uid\"", "\"uid\":\"other\""));
        assertThrows(IOException.class, () -> client.deleteGraph(CURRENT));
        reply(ACCEPTED.replace("true", "false"));
        assertThrows(IOException.class, () -> client.deleteTrainingStudy(CURRENT));
        replies.add(new Response(409, "{\"code\":\"aborted\"}"));
        assertEquals("aborted", assertThrows(RpcException.class, () -> client.deletePredictionQuery(CURRENT)).code());
        assertEquals(5, requests.size());
    }

    @Test
    void timedOutDeleteIsNotReplayed() throws Exception {
        try (var local = builder().timeout(Duration.ofSeconds(1)).serviceAccountToken(() -> "ksa").build()) {
            reply("stall");
            assertThrows(HttpTimeoutException.class, () -> local.deleteTrainingStudy(CURRENT));
            assertEquals(0, stalled.getCount());
            assertEquals(1, requests.size());
        }
    }
}
