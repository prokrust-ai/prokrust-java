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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLContext;

/** Connect unary requests with a fresh service account token on each call. */
final class ConnectTransport {
    private final URI origin;
    private final ProkrustClient.TokenSource tokenSource;
    private final Duration timeout;
    private volatile HttpClient client;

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
        var message = HttpRequest.newBuilder(origin.resolve("/prokrust.api.v1alpha1." + method))
                .timeout(budget)
                .header("Content-Type", "application/json")
                .header("Connect-Protocol-Version", "1")
                .header("Connect-Timeout-Ms", Long.toString(Math.max(1, budget.toMillis())))
                .header("Authorization", "Bearer " + bearer)
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();

        // HttpRequest.timeout alone may expire only until headers arrive on older JDKs.
        var pending = http.sendAsync(message, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        HttpResponse<String> response;
        try {
            response = pending.get(budget.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            pending.cancel(true);
            throw e;
        } catch (TimeoutException e) {
            pending.cancel(true);
            throw new HttpTimeoutException(method + " timed out");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) throw io;
            throw new IOException(method + " transport failure", e.getCause());
        }

        if (response.statusCode() != 200) throw rpcError(response, bearer);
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

    private static RpcException rpcError(HttpResponse<String> response, String bearer) {
        String fallback = switch (response.statusCode()) {
            case 401 -> "unauthenticated";
            case 403 -> "permission_denied";
            case 404 -> "unimplemented";
            case 429, 502, 503, 504 -> "unavailable";
            default -> "unknown";
        };
        try {
            JsonObject error = JsonParser.parseString(response.body()).getAsJsonObject();
            var code = error.has("code") ? error.get("code").getAsString() : fallback;
            if (!code.matches("[a-z_]{1,64}") || code.contains(bearer)) code = fallback;
            var message = error.has("message") ? error.get("message").getAsString() : "";
            return new RpcException(response.statusCode(), code, message.replace(bearer, "[redacted]"));
        } catch (RuntimeException e) {
            // No raw HTML, proxy diagnostics, or response headers in exceptions.
            return new RpcException(response.statusCode(), fallback, "");
        }
    }
}
