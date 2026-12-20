package ai.prokrust.sdk;

import static org.junit.jupiter.api.Assertions.*;

import ai.prokrust.api.v1alpha1.ConnectionType;
import ai.prokrust.api.v1alpha1.Resource;
import ai.prokrust.api.v1alpha1.SourceSelector;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class ProkrustClientTest {
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final Resource RUN = Resource.newBuilder()
            .setNamespace("analytics").setName("demo").setUid("uid").build();
    private static final String SUCCESS = run("uid", "Succeeded", 2);
    private static SSLContext tls;

    private record Response(int status, String body) {}
    private record Request(String method, String path, Headers headers, JsonObject body) {}

    private final ConcurrentLinkedQueue<Response> replies = new ConcurrentLinkedQueue<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final AtomicInteger rotations = new AtomicInteger();
    private final CountDownLatch stalled = new CountDownLatch(1);
    private final CountDownLatch finish = new CountDownLatch(1);
    private HttpsServer server;
    private URI origin;
    private ProkrustClient client;

    private static String run(String uid, String phase, int observed) {
        return """
                {"namespace":"analytics","name":"demo","uid":"%s","generation":"2",
                 "status":{"phase":"%s","observedGeneration":%d}}
                """.formatted(uid, phase, observed);
    }

    @BeforeAll
    static void localCertificate(@TempDir Path temp) throws Exception {
        var store = temp.resolve("server.p12");
        var password = "local-test";
        var keytool = Path.of(System.getProperty("java.home"), "bin", "keytool");
        var process = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", "test",
                "-keyalg", "EC", "-dname", "CN=localhost", "-ext", "SAN=IP:127.0.0.1",
                "-storetype", "PKCS12", "-keystore", store.toString(), "-storepass", password).start();
        assertEquals(0, process.waitFor());
        var keys = KeyStore.getInstance(store.toFile(), password.toCharArray());
        var managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys, password.toCharArray());
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(keys);
        tls = SSLContext.getInstance("TLS");
        tls.init(managers.getKeyManagers(), trust.getTrustManagers(), null);
    }

    @BeforeEach
    void start() throws Exception {
        server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.createContext("/", exchange -> {
            try (exchange) {
                var payload = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                        exchange.getRequestHeaders(), JsonParser.parseString(payload).getAsJsonObject()));
                var response = replies.remove();
                var bytes = response.body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.getResponseHeaders().add("Set-Cookie", "session=ignored");
                if (response.status == 307) exchange.getResponseHeaders().set("Location", "/auth/login");
                exchange.sendResponseHeaders(response.status, bytes.length);
                if (response.body.equals("stall")) {
                    stalled.countDown();
                    try {
                        finish.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        origin = URI.create("https://127.0.0.1:" + server.getAddress().getPort());
        client = builder().serviceAccountToken(() -> "ksa-" + rotations.incrementAndGet()).build();
    }

    private ProkrustClient.Builder builder() {
        return ProkrustClient.builder(origin, "analytics").tls(tls).pollInterval(Duration.ofMillis(1));
    }

    private void reply(String body) {
        replies.add(new Response(200, body));
    }

    @AfterEach
    void stop() {
        finish.countDown();
        server.stop(0);
        client.close();
    }

    @Test
    void trainingPredictionAndCatalogUseConnectAndFreshCredentials() throws Exception {
        var methods = new ArrayList<String>();
        reply("{\"guidance\":\"ok\",\"future\":true}");
        assertEquals("ok", client.getNamespaceSetup().getGuidance());
        methods.add("CatalogService/GetNamespaceSetup");
        reply("{}");
        client.listConnectorProviders();
        methods.add("ProviderCatalogService/ListConnectorProviders");
        reply(SUCCESS);
        client.getTable("demo");
        methods.add("CatalogService/GetTable");
        reply(SUCCESS);
        client.getPredictionQuery("demo");
        methods.add("CatalogService/GetPredictionQuery");
        reply(SUCCESS);
        client.getSnapshotPreparation("demo");
        methods.add("CatalogService/GetSnapshotPreparation");

        var tables = client.listTables(1);
        assertEquals(5, requests.size());
        reply("{\"nextPageToken\":\"a+/= ?\"}");
        assertTrue(tables.next().getResourcesList().isEmpty());
        assertTrue(tables.hasNext());
        reply("{\"resources\":[" + SUCCESS + "]}");
        assertEquals("uid", tables.next().getResources(0).getUid());
        assertFalse(tables.hasNext());
        assertEquals("a+/= ?", requests.get(6).body.get("pageToken").getAsString());
        methods.add("CatalogService/ListTables");
        methods.add("CatalogService/ListTables");
        reply("{}");
        client.listTrainingRuns(0).next();
        methods.add("TrainingService/ListTrainingRuns");
        reply("{}");
        client.listPredictionRuns(25).next();
        methods.add("PredictionService/ListPredictionRuns");

        String json = """
                {"seed":"18446744073709551615","settings":{"flags":[true,null,0.25]}}
                """;
        var spec = ProkrustClient.parseSpec(json);
        reply(run("uid", "Pending", 2));
        var training = client.createTrainingRun("demo", spec);
        assertEquals(JsonParser.parseString(json), requests.get(9).body.get("spec"));
        methods.add("TrainingService/CreateTrainingRun");
        reply(run("uid", "Succeeded", 1));
        reply(SUCCESS);
        training = client.waitForTrainingRun(training, LIMIT);
        methods.add("TrainingService/GetTrainingRun");
        methods.add("TrainingService/GetTrainingRun");
        reply("{\"trainingRunUid\":\"uid\",\"reportJson\":\"{\\\"seed\\\":18446744073709551615}\"}");
        assertEquals("{\"seed\":18446744073709551615}", client.getTrainingRunReport(training).getReportJson());
        methods.add("TrainingService/GetTrainingRunReport");
        reply(SUCCESS);
        var prediction = client.createPredictionRun("demo", spec);
        methods.add("PredictionService/CreatePredictionRun");
        reply(SUCCESS);
        prediction = client.waitForPredictionRun(prediction, LIMIT);
        methods.add("PredictionService/GetPredictionRun");
        reply("{\"manifestDigest\":\"sha256:abc\",\"files\":[{\"sizeBytes\":\"18446744073709551615\"}]}");
        var files = client.listPredictionRunFiles(prediction, 0, 100);
        assertEquals("18446744073709551615", Long.toUnsignedString(files.getFiles(0).getSizeBytes()));
        methods.add("PredictionService/ListPredictionRunFiles");
        reply("""
                {"manifestDigest":"sha256:abc","file":{},"totalRows":"128",
                 "columns":[{"name":"entity_key"},{"name":"prediction"}],"rows":[{},{},{},{},{}]}
                """);
        var page = client.previewPredictionRun(prediction, files.getManifestDigest(), files.getFiles(0).getIndex(), 0, 5);
        methods.add("PredictionService/PreviewPredictionRun");
        assertEquals(128, page.getTotalRows());
        assertEquals(5, page.getRowsCount());
        assertEquals("sha256:abc", requests.get(16).body.get("manifestDigest").getAsString());
        assertEquals(5, requests.get(16).body.get("rowLimit").getAsInt());
        for (int i : List.of(12, 15, 16)) assertEquals("uid", requests.get(i).body.get("uid").getAsString());

        assertConnect(methods);
    }

    private void assertConnect(List<String> methods) {
        assertEquals(methods.size(), requests.size());
        for (int i = 0; i < methods.size(); i++) {
            var request = requests.get(i);
            assertEquals("POST", request.method);
            assertEquals("/prokrust.api.v1alpha1." + methods.get(i), request.path);
            assertEquals("1", request.headers.getFirst("Connect-Protocol-Version"));
            assertEquals("application/json", request.headers.getFirst("Content-Type"));
            assertEquals("Bearer ksa-" + (i + 1), request.headers.getFirst("Authorization"));
            assertNull(request.headers.getFirst("Cookie"));
            assertEquals("analytics", request.body.get("namespace").getAsString());
        }
    }

    @Test
    void connectionsPinCurrentIdentityAndPreserveOpaqueBytes() throws Exception {
        reply("""
                {"providers":[{"id":"example.org/data","enabled":true,
                   "connections":[{"type":{"apiVersion":"custom.example.org/v2","kind":"ExampleConnection"}}],
                   "selectors":[{"schemaVersion":"v7","defaultForNew":true}]}]}
                """);
        var provider = client.listConnectorProviders().getProviders(0);
        var type = provider.getConnections(0).getType();
        var spec = ByteString.copyFromUtf8("{ \"bucket\":\"café\", \"count\": 12 }");
        reply(SUCCESS);
        var connection = client.createSourceConnection(type, "demo", spec);
        reply(SUCCESS);
        assertEquals(connection, client.getSourceConnection(type, "demo"));
        reply("{\"continueToken\":\"k8s+/= ?\"}");
        var page = client.listSourceConnections(type, 12, "");
        reply("{\"connections\":[" + SUCCESS + "]}");
        assertEquals(connection, client.listSourceConnections(type, 12, page.getContinueToken()).getConnections(0));

        var selector = SourceSelector.newBuilder().setSchemaVersion(provider.getSelectors(0).getSchemaVersion())
                .setConfigJson(ByteString.copyFromUtf8("{ \"namespace\": \"a/b\" }")).build();
        var token = ByteString.copyFrom(new byte[]{0, (byte) 255, 1});
        var raw = ByteString.copyFromUtf8("{\"metadata\":{\"estimatedRows\":\"18446744073709551615\"}}");
        var response = "{\"responseJson\":\"" + base64(raw) + "\"}";
        reply(response);
        assertEquals(raw, client.probeSourceConnection(type, connection).getResponseJson());
        reply(response);
        assertEquals(raw, client.browseConnectorSources(type, connection, null, 0, ByteString.EMPTY).getResponseJson());
        reply(response);
        client.browseConnectorSources(type, connection, selector, 1000, token);
        reply(response);
        assertEquals(raw, client.inspectConnectorSource(type, connection, selector).getResponseJson());

        assertConnect(List.of("ProviderCatalogService/ListConnectorProviders",
                "ProviderCatalogService/CreateSourceConnection", "ProviderCatalogService/GetSourceConnection",
                "ProviderCatalogService/ListSourceConnections", "ProviderCatalogService/ListSourceConnections",
                "ProviderCatalogService/ProbeSourceConnection", "ProviderCatalogService/BrowseConnectorSources",
                "ProviderCatalogService/BrowseConnectorSources", "ProviderCatalogService/InspectConnectorSource"));
        var expected = JsonParser.parseString("{\"apiVersion\":\"custom.example.org/v2\",\"kind\":\"ExampleConnection\"}");
        for (int i = 1; i <= 4; i++) assertEquals(expected, requests.get(i).body.get("type"));
        assertEquals(base64(spec), requests.get(1).body.get("specJson").getAsString());
        assertEquals("demo", requests.get(2).body.get("name").getAsString());
        assertEquals(12, requests.get(3).body.get("pageSize").getAsInt());
        assertEquals("k8s+/= ?", requests.get(4).body.get("continueToken").getAsString());
        for (int i = 5; i <= 8; i++) {
            var ref = requests.get(i).body.getAsJsonObject("connection");
            assertEquals(expected, ref.get("type"));
            assertEquals("demo", ref.get("name").getAsString());
            assertEquals("uid", ref.get("uid").getAsString());
        }
        assertFalse(requests.get(6).body.has("parent"));
        assertEquals(1000, requests.get(7).body.get("pageSize").getAsInt());
        assertEquals(base64(token), requests.get(7).body.get("pageToken").getAsString());
        var sent = requests.get(8).body.getAsJsonObject("selector");
        assertEquals(requests.get(7).body.get("parent"), sent);
        assertEquals("v7", sent.get("schemaVersion").getAsString());
        assertEquals(base64(selector.getConfigJson()), sent.get("configJson").getAsString());
    }

    private static String base64(ByteString data) {
        return Base64.getEncoder().encodeToString(data.toByteArray());
    }

    @Test
    void catalogCreatesUseSpecsAndPreviewHasNoPersistedUid() throws Exception {
        var specs = JsonParser.parseString(Files.readString(Path.of("examples/synthetic.json"))).getAsJsonObject();
        for (int i = 0; i < 4; i++) reply(SUCCESS);
        client.createTable("demo", ProkrustClient.parseSpec(specs.get("events").toString()));
        client.createGraph("demo", ProkrustClient.parseSpec(specs.get("event-graph").toString()));
        client.getGraph("demo");
        client.createPredictionQuery("demo", ProkrustClient.parseSpec(specs.get("predict-reading").toString()));
        var spec = ProkrustClient.parseSpec(specs.get("event-data").toString());
        reply("{\"namespace\":\"analytics\",\"name\":\"demo\",\"status\":{\"advisory\":true}}");
        var preview = client.previewSnapshotPreparation("demo", spec);
        assertTrue(preview.getUid().isEmpty());
        assertTrue(preview.getStatus().getFieldsOrThrow("advisory").getBoolValue());
        reply(SUCCESS);
        assertEquals("uid", client.createSnapshotPreparation("demo", spec).getUid());
        assertConnect(List.of("CatalogService/CreateTable", "CatalogService/CreateGraph", "CatalogService/GetGraph",
                "CatalogService/CreatePredictionQuery", "CatalogService/PreviewSnapshotPreparation",
                "CatalogService/CreateSnapshotPreparation"));
        for (var request : requests) assertEquals("demo", request.body.get("name").getAsString());
        assertEquals(specs.get("events"), requests.get(0).body.get("spec"));
        assertEquals(specs.get("event-graph"), requests.get(1).body.get("spec"));
        assertFalse(requests.get(2).body.has("spec"));
        assertEquals(specs.get("predict-reading"), requests.get(3).body.get("spec"));
        assertEquals(specs.get("event-data"), requests.get(4).body.get("spec"));
        assertEquals(requests.get(4).body, requests.get(5).body);
    }

    @Test
    void rejectBadJsonIdentityAndBoundsBeforeSending() {
        var type = ConnectionType.newBuilder().setApiVersion("custom.example.org/v2").setKind("Example").build();
        var invalid = SourceSelector.newBuilder().setSchemaVersion("v1").setConfigJson(ByteString.copyFromUtf8("[]")).build();
        for (var data : List.of(ByteString.EMPTY, ByteString.copyFrom(new byte[]{-1}), ByteString.copyFromUtf8("null"),
                ByteString.copyFromUtf8("[]"), ByteString.copyFromUtf8("{'secret':1}"), ByteString.copyFromUtf8("{}{}"))) {
            assertThrows(IllegalArgumentException.class, () -> client.createSourceConnection(type, "fixture", data));
        }
        assertThrows(IllegalArgumentException.class, () -> client.getSourceConnection(ConnectionType.getDefaultInstance(), "x"));
        assertThrows(IllegalArgumentException.class, () -> client.listSourceConnections(type, 13, ""));
        assertThrows(IllegalArgumentException.class, () -> client.listSourceConnections(type, 0, "é".repeat(2049)));
        for (var resource : List.of(RUN.toBuilder().clearUid().build(), RUN.toBuilder().clearName().build(),
                RUN.toBuilder().setNamespace("other").build(), RUN.toBuilder().setDeletionTimestamp("now").build())) {
            assertThrows(IllegalArgumentException.class, () -> client.probeSourceConnection(type, resource));
        }
        assertThrows(IllegalArgumentException.class, () -> client.browseConnectorSources(type, RUN, null, 1001, ByteString.EMPTY));
        assertThrows(IllegalArgumentException.class, () -> client.browseConnectorSources(type, RUN, invalid, 1, ByteString.EMPTY));
        assertThrows(IllegalArgumentException.class, () -> client.inspectConnectorSource(type, RUN, invalid));
        assertTrue(requests.isEmpty());
    }

    @Test
    void rejectMismatchedResourcesAndRepeatedTokens() throws Exception {
        var type = ConnectionType.newBuilder().setApiVersion("custom.example.org/v2").setKind("Example").build();
        var spec = ProkrustClient.parseSpec("{}");
        var preview = "{\"namespace\":\"analytics\",\"name\":\"demo\"}";
        reply(preview);
        assertThrows(IOException.class, () -> client.createSnapshotPreparation("demo", spec));
        reply(preview);
        assertThrows(IOException.class, () -> client.previewSnapshotPreparation("other", spec));
        reply(SUCCESS.replace("analytics", "other"));
        assertThrows(IOException.class, () -> client.getSourceConnection(type, "demo"));
        reply("{\"connections\":[" + preview + "]}");
        assertThrows(IOException.class, () -> client.listSourceConnections(type, 0, ""));
        reply("{\"continueToken\":\"same\"}");
        assertThrows(IOException.class, () -> client.listSourceConnections(type, 1, "same"));
        replies.add(new Response(409, "{\"code\":\"already_exists\"}"));
        assertEquals("already_exists", assertThrows(RpcException.class, () -> client.createGraph("demo", spec)).code());
        assertEquals(6, requests.size());
    }

    @Test
    void fileRotationAndLocalCredentialFailures(@TempDir Path dir) throws Exception {
        var path = dir.resolve("token");
        try (var local = builder().serviceAccountTokenFile(path).build()) {
            assertThrows(IOException.class, local::getNamespaceSetup);
            Files.writeString(path, "  \n");
            assertThrows(IOException.class, local::getNamespaceSetup);
            for (String token : List.of("first", "second")) {
                Files.writeString(path, token + "\n");
                reply("{}");
                local.getNamespaceSetup();
                assertEquals("Bearer " + token, requests.get(requests.size() - 1).headers.getFirst("Authorization"));
            }
        }
        assertThrows(IllegalStateException.class, () -> builder().build());
        try (var local = builder().serviceAccountToken(() -> { throw new IOException("secret"); }).build()) {
            var error = assertThrows(IOException.class, local::getNamespaceSetup);
            assertFalse(error.getMessage().contains("secret"));
            assertNull(error.getCause());
        }
        for (String invalid : List.of("http://host", "https://host/ui", "https://user@host", "https://host/?key=x")) {
            assertThrows(IllegalArgumentException.class, () -> ProkrustClient.builder(URI.create(invalid), "ns"));
        }
        assertEquals(2, requests.size());
    }

    @Test
    void handlesConnectErrorsWithoutRedirectsOrLeakingTokens() {
        replies.add(new Response(401, "{\"code\":\"unauthenticated\",\"message\":\"expired ksa-1\"}"));
        var auth = assertThrows(RpcException.class, client::getNamespaceSetup);
        assertEquals("unauthenticated", auth.code());
        assertTrue(auth.getMessage().contains("expired"));
        assertFalse(auth.getMessage().contains("ksa-1"));
        replies.add(new Response(403, "{\"code\":\"permission_denied\"}"));
        var rbac = assertThrows(RpcException.class, () -> client.getTable("demo"));
        assertEquals("permission_denied", rbac.code());
        assertEquals(403, rbac.httpStatus());
        replies.add(new Response(307, "login"));
        assertEquals(307, assertThrows(RpcException.class, client::getNamespaceSetup).httpStatus());
        assertEquals(3, requests.size());
    }

    @Test
    void rejectsStaleIdentityTerminalFailureAndUnsafeSpecs() {
        reply(run("other", "Succeeded", 2));
        assertThrows(IOException.class, () -> client.waitForTrainingRun(RUN, LIMIT));
        reply(run("uid", "Failed", 2));
        assertThrows(RunFailedException.class, () -> client.waitForPredictionRun(RUN, LIMIT));
        reply(run("uid", "Cancelled", 2));
        assertThrows(RunFailedException.class, () -> client.waitForTrainingRun(RUN, LIMIT));
        reply("{\"trainingRunUid\":\"other\"}");
        assertThrows(IOException.class, () -> client.getTrainingRunReport(RUN));
        reply("{\"manifestDigest\":\"other\",\"file\":{}}");
        assertThrows(IOException.class, () -> client.previewPredictionRun(RUN, "a", 0, 0, 5));
        assertThrows(IllegalArgumentException.class,
                () -> ProkrustClient.parseSpec("{\"a\":[{\"nested\":9007199254740993}]}"));
        assertEquals(5, requests.size());
    }

    @Test
    void rejectsStalledCursorsAndExpiredLists() throws Exception {
        var pages = client.listTables(5);
        reply("{\"nextPageToken\":\"repeat\"}");
        pages.next();
        reply("{\"nextPageToken\":\"repeat\"}");
        assertThrows(IOException.class, pages::next);
        assertFalse(pages.hasNext());
        replies.add(new Response(400, "{\"code\":\"out_of_range\"}"));
        assertEquals("out_of_range", assertThrows(RpcException.class, () -> client.listTables(5).next()).code());
        reply("{\"manifestDigest\":\"m\",\"nextOffset\":2,\"hasMore\":true}");
        assertThrows(IOException.class, () -> client.listPredictionRunFiles(RUN, 2, 1));
        reply("{\"manifestDigest\":\"m\",\"file\":{},\"nextRowOffset\":\"5\",\"hasMore\":true}");
        assertThrows(IOException.class, () -> client.previewPredictionRun(RUN, "m", 0, 5, 5));
    }

    @Test
    void timeoutAfterAcceptedCreateNeverReplays() throws Exception {
        try (var shortCall = builder().timeout(Duration.ofSeconds(1)).serviceAccountToken(() -> "ksa").build()) {
            reply("stall");
            var spec = ProkrustClient.parseSpec("{}");
            assertThrows(HttpTimeoutException.class, () -> shortCall.createTrainingRun("demo", spec));
            assertEquals(0, stalled.getCount());
            assertEquals(1, requests.size());
        }
    }

    @Test
    void deadlineEndsWaitWithoutSendingCancellation() throws Exception {
        try (var local = builder().pollInterval(Duration.ofSeconds(3)).serviceAccountToken(() -> "ksa").build()) {
            reply(run("uid", "Running", 2));
            assertThrows(HttpTimeoutException.class, () -> local.waitForTrainingRun(RUN, Duration.ofSeconds(1)));
            assertEquals(1, requests.size());
            assertTrue(requests.get(0).path.endsWith("/GetTrainingRun"));
        }
    }

    @Test
    void interruptStopsWaitingWithoutCancellingRemoteRun() throws Exception {
        reply("stall");
        var result = new java.util.concurrent.FutureTask<>(() -> {
            assertThrows(InterruptedException.class, () -> client.waitForTrainingRun(RUN, LIMIT));
            return true;
        });
        var worker = new Thread(result);
        worker.start();
        assertTrue(stalled.await(3, TimeUnit.SECONDS));
        worker.interrupt();
        assertTrue(result.get(3, TimeUnit.SECONDS));
        assertEquals(1, requests.size());
    }
}
