package ai.prokrust.sdk;

import static org.junit.jupiter.api.Assertions.*;

import ai.prokrust.api.v1alpha1.Resource;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Files;
import com.google.protobuf.util.JsonFormat;
import java.security.KeyStore;
import java.time.Duration;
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

abstract class LocalServer {
    static final Duration LIMIT = Duration.ofSeconds(5);
    static final Resource RUN = Resource.newBuilder()
            .setNamespace("analytics").setName("demo").setUid("uid").build();
    static final String SUCCESS = run("uid", "Succeeded", 2);
    static SSLContext tls;

    record Response(int status, String body, byte[] frames, boolean pause) {
        Response(int status, String body) { this(status, body, null, body.equals("stall")); }
    }
    record Request(String method, String path, Headers headers, JsonObject body) {}

    final ConcurrentLinkedQueue<Response> replies = new ConcurrentLinkedQueue<>();
    final List<Request> requests = new CopyOnWriteArrayList<>();
    final AtomicInteger rotations = new AtomicInteger();
    final CountDownLatch stalled = new CountDownLatch(1);
    final CountDownLatch finish = new CountDownLatch(1);
    HttpsServer server;
    URI origin;
    ProkrustClient client;

    static String run(String uid, String phase, int observed) {
        return """
                {"namespace":"analytics","name":"demo","uid":"%s","generation":"2",
                 "status":{"phase":"%s","observedGeneration":%d}}
                """.formatted(uid, phase, observed);
    }

    static JsonObject specimen(String model) throws IOException {
        var examples = Files.readString(Path.of("src/test/resources/specs.json"));
        return JsonParser.parseString(examples).getAsJsonObject().getAsJsonObject(model);
    }

    static Resource projected(String spec) throws IOException {
        var current = RUN.toBuilder();
        JsonFormat.parser().merge(spec, current.getSpecBuilder());
        return current.build();
    }

    static Resource example(Class<?> model) throws IOException {
        return projected(specimen(model.getSimpleName()).toString());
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
                var incoming = ByteBuffer.wrap(exchange.getRequestBody().readAllBytes());
                if ("application/connect+json".equals(exchange.getRequestHeaders().getFirst("Content-Type"))) {
                    if (incoming.get() != 0 || incoming.getInt() != incoming.remaining()) {
                        throw new IOException("Expected a single uncompressed request frame");
                    }
                }
                var payload = StandardCharsets.UTF_8.decode(incoming).toString();
                requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                        exchange.getRequestHeaders(), JsonParser.parseString(payload).getAsJsonObject()));
                var response = replies.remove();
                var stream = response.frames != null;
                var bytes = stream ? response.frames : response.body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", stream ? "application/connect+json" : "application/json");
                exchange.getResponseHeaders().add("Set-Cookie", "session=ignored");
                if (response.status == 307) exchange.getResponseHeaders().set("Location", "/auth/login");
                exchange.sendResponseHeaders(response.status, stream ? 0 : bytes.length);
                if (stream) {
                    // Split a header across HTTP chunks and leave the body open for cancellation tests.
                    int first = Math.min(2, bytes.length);
                    exchange.getResponseBody().write(bytes, 0, first);
                    exchange.getResponseBody().flush();
                    exchange.getResponseBody().write(bytes, first, bytes.length - first);
                    exchange.getResponseBody().flush();
                }
                if (response.pause) {
                    stalled.countDown();
                    try {
                        finish.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                if (!stream) exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        origin = URI.create("https://127.0.0.1:" + server.getAddress().getPort());
        client = builder().serviceAccountToken(() -> "ksa-" + rotations.incrementAndGet()).build();
    }

    ProkrustClient.Builder builder() {
        return ProkrustClient.builder(origin, "analytics").tls(tls).pollInterval(Duration.ofMillis(1));
    }

    void reply(String body) {
        replies.add(new Response(200, body));
    }

    @AfterEach
    void stop() {
        finish.countDown();
        server.stop(0);
        client.close();
    }

}
