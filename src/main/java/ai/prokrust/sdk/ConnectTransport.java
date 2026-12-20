package ai.prokrust.sdk;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLContext;

/** Connect requests with a fresh service account token on each call. */
final class ConnectTransport {
    private final URI origin;
    private final ProkrustClient.TokenSource tokenSource;
    private final Duration timeout;
    private volatile HttpClient client;
    private final Set<StreamBody> active = ConcurrentHashMap.newKeySet();

    ConnectTransport(URI origin, ProkrustClient.TokenSource tokenSource, Duration timeout, SSLContext tls) {
        this.origin = origin;
        this.tokenSource = tokenSource;
        this.timeout = timeout;
        var builder = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(timeout);
        if (tls != null) builder.sslContext(tls);
        client = builder.build();
    }

    void close() {
        // Java 17 releases idle connections when the client becomes unreachable.
        var current = client;
        client = null;
        active.forEach(this::release);
        if (current instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception e) {
                throw new IllegalStateException("Cannot close the HTTP client", e);
            }
        }
    }

    private String token() throws IOException {
        String raw;
        try {
            raw = tokenSource.read();
        } catch (IOException | RuntimeException e) {
            // A caller-supplied token source can include credentials in its exception.
            throw new IOException("Cannot read the Kubernetes ServiceAccount token");
        }
        String value = raw == null ? "" : raw.strip();
        if (value.isEmpty() || value.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw new IOException("Missing or invalid Kubernetes ServiceAccount token");
        }
        return value;
    }

    <T extends Message> T call(String method, Message request, T prototype)
            throws IOException, InterruptedException {
        return call(method, request, prototype, timeout);
    }

    <T extends Message> T call(String method, Message request, T prototype, Duration remaining)
            throws IOException, InterruptedException {
        var http = client;
        if (http == null) throw new IllegalStateException("Client is closed");
        if (Thread.interrupted()) throw new InterruptedException();
        var budget = remaining.compareTo(timeout) < 0 ? remaining : timeout;
        var json = JsonFormat.printer().omittingInsignificantWhitespace().print(request);
        var bearer = token();
        var message = request(method, budget, bearer, "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json)).build();

        // HttpRequest.timeout alone may expire only until headers arrive on older JDKs.
        var response = send(http, message, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8), budget);
        if (response.statusCode() != 200) throw rpcError(response.statusCode(), response.body(), bearer);
        var result = prototype.newBuilderForType();
        try {
            JsonFormat.parser().ignoringUnknownFields().merge(response.body(), result);
        } catch (InvalidProtocolBufferException e) {
            throw new IOException("Invalid Connect response for " + method);
        }
        // The builder is created from the exact generated response prototype.
        @SuppressWarnings("unchecked")
        T value = (T) result.build();
        return value;
    }

    private HttpRequest.Builder request(String method, Duration budget, String bearer, String contentType) {
        return HttpRequest.newBuilder(origin.resolve("/prokrust.api.v1alpha1." + method))
                .timeout(budget)
                .header("Content-Type", contentType)
                .header("Connect-Protocol-Version", "1")
                .header("Connect-Timeout-Ms", Long.toString(Math.max(1, budget.toMillis())))
                .header("Authorization", "Bearer " + bearer);
    }

    private static <B> HttpResponse<B> send(HttpClient http, HttpRequest request,
            HttpResponse.BodyHandler<B> handler, Duration budget) throws IOException, InterruptedException {
        var pending = http.sendAsync(request, handler);
        try {
            return pending.get(budget.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            pending.cancel(true);
            throw e;
        } catch (TimeoutException e) {
            pending.cancel(true);
            throw new HttpTimeoutException("Connect request timed out");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) throw io;
            throw new IOException("Connect transport failure", e.getCause());
        }
    }

    private void release(StreamBody body) {
        if (active.remove(body)) body.close();
    }

    <T extends Message> RpcStream<T> stream(String method, Message input, T prototype, Duration limit,
            RpcStream.Validator<T> validator) throws IOException, InterruptedException {
        var http = client;
        if (http == null) throw new IllegalStateException("Client is closed");
        if (Thread.interrupted()) throw new InterruptedException();
        if (limit.isZero() || limit.isNegative() || limit.compareTo(Duration.ofMillis(9_999_999_999L)) > 0) {
            throw new IllegalArgumentException("Invalid stream deadline");
        }
        var bearer = token();
        var data = JsonFormat.printer().omittingInsignificantWhitespace().print(input).getBytes(StandardCharsets.UTF_8);
        var frame = ByteBuffer.allocate(5 + data.length).put((byte) 0).putInt(data.length).put(data).array();
        var message = request(method, limit, bearer, "application/connect+json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(frame)).build();
        long deadline = System.nanoTime() + limit.toNanos();
        var response = send(http, message, info -> new StreamBody(deadline), limit);
        var body = response.body();
        active.add(body);
        try {
            if (client == null) throw new IOException("Client is closed");
            if (response.statusCode() != 200) {
                throw rpcError(response.statusCode(), new String(body.errorBody(), StandardCharsets.UTF_8), bearer);
            }
            var type = response.headers().firstValue("Content-Type").orElse("").split(";", 2)[0].strip();
            if (!type.equalsIgnoreCase("application/connect+json")) throw new IOException("Invalid stream content type");
            return new RpcStream<>(body, this::release, prototype, validator, bearer);
        } catch (IOException | InterruptedException | RuntimeException e) {
            release(body);
            throw e;
        }
    }

    static RpcException rpcError(int status, String body, String bearer) {
        String fallback = switch (status) {
            case 401 -> "unauthenticated";
            case 403 -> "permission_denied";
            case 404 -> "unimplemented";
            case 429, 502, 503, 504 -> "unavailable";
            default -> "unknown";
        };
        try {
            JsonObject error = JsonParser.parseString(body).getAsJsonObject();
            var code = error.has("code") ? error.get("code").getAsString() : fallback;
            if (!code.matches("[a-z_]{1,64}") || code.contains(bearer)) code = fallback;
            var message = error.has("message") ? error.get("message").getAsString() : "";
            return new RpcException(status, code, message.replace(bearer, "[redacted]"));
        } catch (RuntimeException e) {
            // No raw HTML, proxy diagnostics, or response headers in exceptions.
            return new RpcException(status, fallback, "");
        }
    }
}
