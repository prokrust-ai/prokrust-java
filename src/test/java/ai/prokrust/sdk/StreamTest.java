package ai.prokrust.sdk;

import static org.junit.jupiter.api.Assertions.*;

import ai.prokrust.api.v1alpha1.*;
import com.google.protobuf.util.JsonFormat;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class StreamTest extends LocalServer {
    static final LogTarget TARGET = LogTarget.newBuilder().setPodName("worker").setContainer("main").build();
    static final String LINE = "{\"podName\":\"worker\",\"container\":\"main\",\"line\":\"hello\"}";
    static final String MANIFEST = "sha256:" + "1".repeat(64);
    static final byte[] END = frame(2, "{}");
    static final byte[] ERROR = frame(2, "{\"error\":{\"code\":\"unavailable\",\"message\":\"stopped ksa-1\"}}");

    private static byte[] frame(int flags, String text) {
        byte[] data = text.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(5 + data.length).put((byte) flags).putInt(data.length).put(data).array();
    }

    private static byte[] event(String type) {
        return frame(0, "{\"type\":\"WATCH_EVENT_TYPE_" + type + "\",\"resource\":" + SUCCESS + "}");
    }

    private void stream(byte[]... frames) {
        var bytes = new ByteArrayOutputStream();
        for (var frame : frames) bytes.writeBytes(frame);
        replies.add(new Response(200, "", bytes.toByteArray(), false));
    }

    private Request checkLast(String path, boolean stream) {
        int n = requests.size();
        var request = requests.get(n - 1);
        assertEquals("POST", request.method());
        assertEquals("/prokrust.api.v1alpha1." + path, request.path());
        assertEquals("Bearer ksa-" + n, request.headers().getFirst("Authorization"));
        assertEquals("1", request.headers().getFirst("Connect-Protocol-Version"));
        assertEquals(stream ? "application/connect+json" : "application/json", request.headers().getFirst("Content-Type"));
        assertNull(request.headers().getFirst("Cookie"));
        assertEquals("analytics", request.body().get("namespace").getAsString());
        assertEquals("demo", request.body().get("name").getAsString());
        assertEquals("uid", request.body().get("uid").getAsString());
        return request;
    }

    @Test
    void watchesStartWithSnapshotAndPinEachEvent() throws Exception {
        for (String path : List.of("CatalogService/WatchGraphSnapshot", "CatalogService/WatchSnapshotBuild",
                "CatalogService/WatchTableSnapshot", "PredictionService/WatchInferenceEndpoint",
                "PredictionService/WatchPredictionRun", "TrainingService/WatchTrainingRun",
                "TrainingService/WatchTrainingStudy")) {
            stream(event("SNAPSHOT"), event("MODIFIED"), event("DELETED"), END);
            try (var watch = switch (path) {
                case "CatalogService/WatchGraphSnapshot" -> client.watchGraphSnapshot(RUN, LIMIT);
                case "CatalogService/WatchSnapshotBuild" -> client.watchSnapshotBuild(RUN, LIMIT);
                case "CatalogService/WatchTableSnapshot" -> client.watchTableSnapshot(RUN, LIMIT);
                case "PredictionService/WatchInferenceEndpoint" -> client.watchInferenceEndpoint(RUN, LIMIT);
                case "PredictionService/WatchPredictionRun" -> client.watchPredictionRun(RUN, LIMIT);
                case "TrainingService/WatchTrainingRun" -> client.watchTrainingRun(RUN, LIMIT);
                default -> client.watchTrainingStudy(RUN, LIMIT);
            }) {
                assertEquals(WatchEventType.WATCH_EVENT_TYPE_SNAPSHOT, watch.next().getType());
                assertEquals(WatchEventType.WATCH_EVENT_TYPE_MODIFIED, watch.next().getType());
                assertEquals(WatchEventType.WATCH_EVENT_TYPE_DELETED, watch.next().getType());
                assertNull(watch.next());
            }
            assertEquals("5000", checkLast(path, true).headers().getFirst("Connect-Timeout-Ms"));
        }
    }

    @Test
    void nameOnlyWatchPinsFirstUidAndRejectsReplacements() throws Exception {
        stream(event("SNAPSHOT"), event("MODIFIED"),
                frame(0, "{\"type\":2,\"resource\":" + run("other", "Running", 2) + "}"), END);
        try (var watch = client.watchTableSnapshot("demo", LIMIT)) {
            assertEquals("uid", watch.next().getResource().getUid());
            assertEquals("uid", watch.next().getResource().getUid());
            assertThrows(IOException.class, watch::next);
        }
        var request = requests.get(0).body();
        assertEquals("analytics", request.get("namespace").getAsString());
        assertEquals("demo", request.get("name").getAsString());
        assertFalse(request.has("uid"));
        for (var wrong : List.of(run("", "Running", 2), SUCCESS.replace("demo", "other"),
                SUCCESS.replace("analytics", "other"))) {
            stream(frame(0, "{\"type\":1,\"resource\":" + wrong + "}"), END);
            assertThrows(IOException.class, client.watchTableSnapshot("demo", LIMIT)::next);
        }
        stream(event("SNAPSHOT"), END);
        assertThrows(IOException.class, client.watchTableSnapshot(RUN.toBuilder().setUid("other").build(), LIMIT)::next);
    }

    @Test
    void logPairsPinPodAndContainer() throws Exception {
        for (var prefix : List.of("CatalogService/TableSnapshot", "CatalogService/GraphSnapshot",
                "CatalogService/SnapshotBuild", "PredictionService/PredictionRun", "TrainingService/TrainingRun")) {
            var kind = prefix.split("/")[1];
            reply("{\"targets\":[" + LINE + "]}");
            var targets = switch (kind) {
                case "GraphSnapshot" -> client.listGraphSnapshotLogTargets(RUN);
                case "TableSnapshot" -> client.listTableSnapshotLogTargets(RUN);
                case "SnapshotBuild" -> client.listSnapshotBuildLogTargets(RUN);
                case "PredictionRun" -> client.listPredictionRunLogTargets(RUN);
                default -> client.listTrainingRunLogTargets(RUN);
            };
            checkLast(prefix.replace("/", "/List") + "LogTargets", false);
            var target = targets.getTargets(0);
            assertEquals(TARGET, target);
            stream(frame(0, LINE), frame(2, "{\"metadata\":{\"key\":[\"value\"]}}"));
            try (var logs = switch (kind) {
                case "GraphSnapshot" -> client.streamGraphSnapshotLogs(RUN, target, 25, true, LIMIT);
                case "TableSnapshot" -> client.streamTableSnapshotLogs(RUN, target, 25, true, LIMIT);
                case "SnapshotBuild" -> client.streamSnapshotBuildLogs(RUN, target, 25, true, LIMIT);
                case "PredictionRun" -> client.streamPredictionRunLogs(RUN, target, 25, true, LIMIT);
                default -> client.streamTrainingRunLogs(RUN, target, 25, true, LIMIT);
            }) {
                assertEquals("hello", logs.next().getLine());
                assertNull(logs.next());
            }
            var sent = checkLast(prefix.replace("/", "/Stream") + "Logs", true).body();
            assertEquals("worker", sent.get("podName").getAsString());
            assertEquals("main", sent.get("container").getAsString());
            assertTrue(sent.get("follow").getAsBoolean());
            assertEquals("25", sent.get("tailLines").getAsString());
        }
    }

    private RpcStream<StreamLogsResponse> logs(Duration timeout) throws Exception {
        return client.streamTrainingRunLogs(RUN, TARGET, 0, true, timeout);
    }

    @Test
    void rejectChangedIdentityAndUntrustedFrames() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> client.watchTrainingRun(RUN.toBuilder().clearUid().build(), LIMIT));
        assertThrows(IllegalArgumentException.class, () -> client.listTableSnapshotLogTargets(
                RUN.toBuilder().setNamespace("elsewhere").build()));
        assertThrows(IllegalArgumentException.class, () -> client.streamTrainingRunLogs(RUN, TARGET, 10001, true, LIMIT));
        assertThrows(IllegalArgumentException.class, () -> client.streamTrainingRunLogs(
                RUN, LogTarget.getDefaultInstance(), 1, true, LIMIT));
        assertTrue(requests.isEmpty());
        stream(event("SNAPSHOT"), frame(0, "{\"type\":2,\"resource\":" + run("other", "Running", 2) + "}"), END);
        try (var watch = client.watchTrainingRun(RUN, LIMIT)) {
            assertEquals("uid", watch.next().getResource().getUid());
            assertThrows(IOException.class, watch::next);
        }
        stream(event("SNAPSHOT"), event("SNAPSHOT"), END);
        try (var repeated = client.watchTrainingRun(RUN, LIMIT)) {
            assertEquals("uid", repeated.next().getResource().getUid());
            assertThrows(IOException.class, repeated::next);
        }
        stream(event("MODIFIED"), END);
        assertThrows(IOException.class, client.watchTrainingRun(RUN, LIMIT)::next);
        stream(END);
        assertThrows(IOException.class, client.watchTrainingRun(RUN, LIMIT)::next);
        for (var bad : List.of(frame(0, LINE.replace("main", "init")), frame(0, LINE.replace("worker", "other")),
                frame(1, LINE), frame(4, LINE), frame(2, "{\"metadata\":{\"key\":[1]}}"), frame(2, "null"), frame(2, "{"), frame(2, "[]"),
                new byte[]{0, 0, 0}, new byte[]{0, 0, 0, 0, 4, 1}, new byte[]{0, -1, -1, -1, -1},
                new byte[]{0, 0, 64, 0, 1}, new byte[]{2, 0, 0, 0, 1, -1})) {
            stream(bad);
            assertThrows(IOException.class, logs(LIMIT)::next);
        }
        stream(END, frame(0, LINE));
        assertThrows(IOException.class, logs(LIMIT)::next);
        reply("{}");
        assertThrows(IOException.class, () -> logs(LIMIT));
    }

    @Test
    void lateErrorsAndEarlyHttpFailuresNeverReplayLogs() throws Exception {
        stream(frame(0, LINE), ERROR);
        try (var logs = logs(LIMIT)) {
            assertEquals("hello", logs.next().getLine());
            var error = assertThrows(RpcException.class, logs::next);
            assertEquals("unavailable", error.code());
            assertFalse(error.getMessage().contains("ksa-1"));
        }
        assertEquals(1, requests.size());
        replies.add(new Response(403, "{\"code\":\"permission_denied\"}"));
        assertEquals("permission_denied", assertThrows(RpcException.class, () -> logs(LIMIT)).code());
        assertEquals(2, requests.size());
    }

    @Test
    void returnsAvailableFramesBeforeCleanEndAndEnforcesWholeStreamDeadline() throws Exception {
        replies.add(new Response(200, "", frame(0, LINE), true));
        try (var logs = logs(Duration.ofSeconds(1))) {
            assertEquals("hello", logs.next().getLine());
            assertEquals(0, stalled.getCount());
            assertThrows(HttpTimeoutException.class, logs::next);
        }
    }

    @Test
    void closeUnblocksAWaitingReader() throws Exception {
        replies.add(new Response(200, "", frame(0, LINE), true));
        var stream = logs(LIMIT);
        assertEquals("hello", stream.next().getLine());
        var task = new FutureTask<>(() -> assertThrows(IOException.class, stream::next));
        new Thread(task).start();
        stream.close();
        task.get(2, TimeUnit.SECONDS);
    }

    @Test
    void slowReaderOnlyRequestsOneBatchAtATime() throws Exception {
        var body = new StreamBody(System.nanoTime() + LIMIT.toNanos());
        var demand = new java.util.concurrent.atomic.AtomicLong();
        body.onSubscribe(new java.util.concurrent.Flow.Subscription() {
            public void request(long count) {
                demand.addAndGet(count);
                body.onNext(List.of(ByteBuffer.wrap(new byte[]{1, 2})));
            }
            public void cancel() { demand.set(-1); }
        });
        assertEquals(0, demand.get());
        assertArrayEquals(new byte[]{1}, body.readExactly(1));
        assertArrayEquals(new byte[]{2}, body.readExactly(1));
        assertEquals(1, demand.get());
        assertArrayEquals(new byte[]{1, 2}, body.readExactly(2));
        assertEquals(2, demand.get());
        body.close();
        assertEquals(-1, demand.get());
    }

    @Test
    void interruptionStopsWaitingWithoutWaitingForMoreFrames() throws Exception {
        replies.add(new Response(200, "", frame(0, LINE), true));
        try (var stream = logs(LIMIT)) {
            assertEquals("hello", stream.next().getLine());
            var task = new FutureTask<>(() -> assertThrows(InterruptedException.class, stream::next));
            var worker = new Thread(task);
            worker.start();
            worker.interrupt();
            task.get(2, TimeUnit.SECONDS);
        }
    }

    private static ArtifactFile file(byte[] bytes) throws Exception {
        var hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        return ArtifactFile.newBuilder().setSizeBytes(bytes.length).setDigest("sha256:" + hash).build();
    }

    private static byte[] chunk(ArtifactFile file, String manifest, int offset, byte... data) throws Exception {
        var response = DownloadArtifactFileResponse.newBuilder().setFile(file).setManifestDigest(manifest)
                .setOffset(offset).setData(com.google.protobuf.ByteString.copyFrom(data)).build();
        return frame(0, JsonFormat.printer().omittingInsignificantWhitespace().print(response));
    }

    @Test
    void listsAndVerifiesBothDownloadsIncludingAnEmptyFile() throws Exception {
        byte[] first = new byte[65536];
        first[0] = (byte) 255;
        byte[] whole = java.util.Arrays.copyOf(first, first.length + 1);
        whole[first.length] = 17;
        var descriptor = file(whole);
        var listing = ListArtifactFilesResponse.newBuilder().setManifestDigest(MANIFEST).addFiles(descriptor)
                .setHasMore(true).setNextOffset(1).build();
        reply(JsonFormat.printer().print(listing));
        var page = client.listTableSnapshotFiles(RUN, 0, 1);
        assertEquals(listing, page);
        assertEquals(1, checkLast("CatalogService/ListTableSnapshotFiles", false).body().get("pageSize").getAsInt());
        stream(chunk(descriptor, MANIFEST, 0, first), chunk(descriptor, MANIFEST, first.length, (byte) 17), END);
        assertArrayEquals(whole, client.downloadTableSnapshotFile(RUN, page.getManifestDigest(), page.getFiles(0), LIMIT));
        assertEquals(MANIFEST, checkLast("CatalogService/DownloadTableSnapshotFile", true).body()
                .get("manifestDigest").getAsString());

        var empty = file(new byte[0]).toBuilder().setIndex(7).build();
        stream(chunk(empty, MANIFEST, 0), END);
        assertArrayEquals(new byte[0], client.downloadPredictionRunFile(RUN, MANIFEST, empty, LIMIT));
        assertEquals(7, checkLast("PredictionService/DownloadPredictionRunFile", true).body().get("fileIndex").getAsInt());
    }

    @Test
    void noDownloadEscapesWithoutPinnedMetadataCompleteBytesAndCleanEnd() throws Exception {
        byte[] data = {1, 2, 3};
        var file = file(data);
        for (var size : List.of(-1L, 16L * 1024 * 1024 + 1)) {
            var oversized = file.toBuilder().setSizeBytes(size).build();
            assertThrows(IllegalArgumentException.class, () -> client.downloadPredictionRunFile(RUN, MANIFEST, oversized, LIMIT));
        }
        assertThrows(IllegalArgumentException.class, () -> client.downloadPredictionRunFile(RUN, "invalid", file, LIMIT));
        assertThrows(IllegalArgumentException.class, () -> client.downloadPredictionRunFile(RUN, MANIFEST,
                file.toBuilder().clearDigest().build(), LIMIT));
        assertTrue(requests.isEmpty());
        for (var bad : List.of(chunk(file, MANIFEST, 1, data), chunk(file, "changed", 0, data),
                chunk(file.toBuilder().setIndex(2).build(), MANIFEST, 0, data),
                chunk(file.toBuilder().setSizeBytes(4).build(), MANIFEST, 0, data),
                chunk(file.toBuilder().setFilename("other").build(), MANIFEST, 0, data),
                chunk(file.toBuilder().setMediaType("text/plain").build(), MANIFEST, 0, data),
                chunk(file.toBuilder().setDigest(MANIFEST).build(), MANIFEST, 0, data),
                chunk(file, MANIFEST, 0, (byte) 1), chunk(file, MANIFEST, 0, new byte[3]),
                chunk(file, MANIFEST, 0, new byte[4]), chunk(file, MANIFEST, 0))) {
            stream(bad, END);
            assertThrows(IOException.class, () -> client.downloadPredictionRunFile(RUN, MANIFEST, file, LIMIT));
        }
        var complete = chunk(file, MANIFEST, 0, data);
        stream(complete);
        assertThrows(IOException.class, () -> client.downloadPredictionRunFile(RUN, MANIFEST, file, LIMIT));
        stream(complete, END, END);
        assertThrows(IOException.class, () -> client.downloadPredictionRunFile(RUN, MANIFEST, file, LIMIT));
        stream(complete, ERROR);
        assertThrows(RpcException.class, () -> client.downloadPredictionRunFile(RUN, MANIFEST, file, LIMIT));
        var empty = file(new byte[0]);
        stream(END);
        assertThrows(IOException.class, () -> client.downloadTableSnapshotFile(RUN, MANIFEST, empty, LIMIT));
        var large = new byte[65537];
        var largeFile = file(large);
        stream(chunk(largeFile, MANIFEST, 0, large), END);
        assertThrows(IOException.class, () -> client.downloadTableSnapshotFile(RUN, MANIFEST, largeFile, LIMIT));
    }
}
