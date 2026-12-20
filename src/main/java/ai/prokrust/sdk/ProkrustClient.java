package ai.prokrust.sdk;

import ai.prokrust.api.v1alpha1.*;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.Strictness;
import com.google.protobuf.ByteString;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;

/**
 * Blocking, namespace-scoped Prokrust control client. The client can be shared
 * between threads when the token source is thread-safe. Close it after use.
 */
public final class ProkrustClient implements AutoCloseable {
    private static final String TRAINING = "TrainingService/";
    private static final String PREDICTION = "PredictionService/";
    private static final String CATALOG = "CatalogService/";
    private static final String PROVIDERS = "ProviderCatalogService/";
    private static final Gson JSON = new GsonBuilder().setStrictness(Strictness.STRICT).create();
    private static final long MAX_SAFE_INTEGER = 9_007_199_254_740_991L;

    private final ConnectTransport transport;
    private final String namespace;
    private final Duration timeout;
    private final Duration pollInterval;

    /** Supplies a current, short-lived Kubernetes ServiceAccount token for this installation. */
    @FunctionalInterface
    public interface TokenSource {
        String read() throws IOException;
    }

    /** Configure an installation HTTPS origin and a single Kubernetes workspace namespace. */
    public static Builder builder(URI origin, String namespace) {
        return new Builder(origin, namespace);
    }

    /** Client configuration. One explicit Kubernetes ServiceAccount token source is required. */
    public static final class Builder {
        private final URI origin;
        private final String namespace;
        private TokenSource source;
        private Duration timeout = Duration.ofSeconds(30);
        private Duration interval = Duration.ofSeconds(2);
        private SSLContext tls;

        private Builder(URI origin, String namespace) {
            if (!"https".equalsIgnoreCase(origin.getScheme()) || origin.getHost() == null
                    || origin.getRawUserInfo() != null || origin.getRawQuery() != null
                    || origin.getRawFragment() != null || origin.getPort() == 0 || origin.getPort() > 65535
                    || !(origin.getRawPath().isEmpty() || origin.getRawPath().equals("/"))) {
                throw new IllegalArgumentException("An HTTPS origin without credentials or path is required");
            }
            this.origin = origin;
            this.namespace = required(namespace, "namespace");
        }

        /** Reopen the projected token file before every request, including polls and subsequent pages. */
        public Builder serviceAccountTokenFile(Path file) {
            Objects.requireNonNull(file);
            return serviceAccountToken(() -> Files.readString(file));
        }

        /** Resolve the current token for each RPC. The provider manages renewal. */
        public Builder serviceAccountToken(TokenSource source) {
            this.source = Objects.requireNonNull(source);
            return this;
        }

        /** Set the transport deadline for an individual RPC. The default is 30 seconds. */
        public Builder timeout(Duration duration) {
            timeout = positive(duration);
            if (timeout.toMillis() > 9_999_999_999L) throw new IllegalArgumentException("RPC timeout too large");
            return this;
        }

        /** Set the delay between polls when waiting for completion. The default is two seconds. */
        public Builder pollInterval(Duration duration) {
            interval = positive(duration);
            return this;
        }

        // Tests use a local certificate without replacing the process-wide trust store.
        Builder tls(SSLContext context) {
            tls = context;
            return this;
        }

        public ProkrustClient build() {
            if (source == null) throw new IllegalStateException("Set a Kubernetes ServiceAccount token source");
            return new ProkrustClient(this);
        }
    }

    private ProkrustClient(Builder config) {
        namespace = config.namespace;
        timeout = config.timeout;
        pollInterval = config.interval;
        transport = new ConnectTransport(config.origin, config.source, timeout, config.tls);
    }

    @Override
    public void close() {
        transport.close();
    }

    private static Duration positive(Duration duration) {
        if (duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException("Duration must be positive");
        }
        duration.toNanos(); // Validate conversion before a call is sent.
        return duration;
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + field);
        return value;
    }

    /** Query optional workspace setup information. */
    public GetNamespaceSetupResponse getNamespaceSetup() throws IOException, InterruptedException {
        return transport.call(CATALOG + "GetNamespaceSetup",
                GetNamespaceSetupRequest.newBuilder().setNamespace(namespace).build(),
                GetNamespaceSetupResponse.getDefaultInstance());
    }

    /** Discover installed providers, connection types and selector schemas. */
    public ListConnectorProvidersResponse listConnectorProviders() throws IOException, InterruptedException {
        return transport.call(PROVIDERS + "ListConnectorProviders",
                ListConnectorProvidersRequest.newBuilder().setNamespace(namespace).build(),
                ListConnectorProvidersResponse.getDefaultInstance());
    }

    private static ConnectionType registeredType(ConnectionType type) {
        required(type.getApiVersion(), "connection API version");
        required(type.getKind(), "connection kind");
        return type;
    }

    // Check the envelope only. Preserve the exact bytes for provider-side schema validation.
    private static ByteString jsonObject(ByteString bytes, int limit) {
        if (bytes.size() <= limit && bytes.isValidUtf8()) {
            try {
                if (JSON.fromJson(bytes.toStringUtf8(), JsonObject.class) != null) return bytes;
            } catch (JsonParseException ignored) {
                // Avoid including user-supplied configuration in the error.
            }
        }
        throw new IllegalArgumentException("Expected a UTF-8 JSON object of at most " + limit + " bytes");
    }

    /** Create a discovered connection type using raw UTF-8 spec bytes. ProtoJSON handles base64. */
    public Resource createSourceConnection(ConnectionType type, String name, ByteString specJson)
            throws IOException, InterruptedException {
        var request = CreateSourceConnectionRequest.newBuilder().setNamespace(namespace)
                .setType(registeredType(type)).setName(required(name, "name"))
                .setSpecJson(jsonObject(specJson, 256 * 1024)).build();
        return checkResponse(transport.call(PROVIDERS + "CreateSourceConnection", request,
                Resource.getDefaultInstance()), name);
    }

    /** Read one connection by its advertised API version, kind and workspace name. */
    public Resource getSourceConnection(ConnectionType type, String name) throws IOException, InterruptedException {
        var request = GetSourceConnectionRequest.newBuilder().setNamespace(namespace)
                .setType(registeredType(type)).setName(required(name, "name")).build();
        return checkResponse(transport.call(PROVIDERS + "GetSourceConnection", request,
                Resource.getDefaultInstance()), name);
    }

    /** Fetch one page of up to 12 connections. Start with an empty continuation and pass it back unchanged. */
    public ListSourceConnectionsResponse listSourceConnections(ConnectionType type, int pageSize, String continueToken)
            throws IOException, InterruptedException {
        if (pageSize < 0 || pageSize > 12 || continueToken.getBytes(StandardCharsets.UTF_8).length > 4096) {
            throw new IllegalArgumentException("Expected page size 0..12 and at most 4096 continuation bytes");
        }
        var request = ListSourceConnectionsRequest.newBuilder().setNamespace(namespace)
                .setType(registeredType(type)).setPageSize(pageSize).setContinueToken(continueToken).build();
        var page = transport.call(PROVIDERS + "ListSourceConnections", request,
                ListSourceConnectionsResponse.getDefaultInstance());
        for (var item : page.getConnectionsList()) checkResponse(item, item.getName());
        if (!continueToken.isEmpty() && continueToken.equals(page.getContinueToken())) {
            throw new IOException("Repeated connection continuation");
        }
        return page;
    }

    private SourceConnectionRef connectionRef(ConnectionType type, Resource connection) {
        checkIdentity(connection);
        if (!connection.getDeletionTimestamp().isEmpty()) throw new IllegalArgumentException("Connection is deleting");
        return SourceConnectionRef.newBuilder().setType(registeredType(type))
                .setName(connection.getName()).setUid(connection.getUid()).build();
    }

    private static SourceSelector checkedSelector(SourceSelector selector) {
        required(selector.getSchemaVersion(), "selector schema version");
        jsonObject(selector.getConfigJson(), 64 * 1024);
        return selector;
    }

    /** Probe a current connection UID. The response contains raw connector ProtoJSON bytes. */
    public ConnectorDiscoveryResponse probeSourceConnection(ConnectionType type, Resource connection)
            throws IOException, InterruptedException {
        var request = ProbeSourceConnectionRequest.newBuilder().setNamespace(namespace)
                .setConnection(connectionRef(type, connection)).build();
        return transport.call(PROVIDERS + "ProbeSourceConnection", request,
                ConnectorDiscoveryResponse.getDefaultInstance());
    }

    /** Browse one provider page. Use null for the root, 0 for the default size and ByteString.EMPTY to start. */
    public ConnectorDiscoveryResponse browseConnectorSources(ConnectionType type, Resource connection,
            SourceSelector parent, int pageSize, ByteString pageToken) throws IOException, InterruptedException {
        if (pageSize < 0 || pageSize > 1000 || pageToken.size() > 64 * 1024) {
            throw new IllegalArgumentException("Expected page size 0..1000 and at most 64 KiB of page token bytes");
        }
        var request = BrowseConnectorSourcesRequest.newBuilder().setNamespace(namespace)
                .setConnection(connectionRef(type, connection)).setPageSize(pageSize).setPageToken(pageToken);
        if (parent != null) request.setParent(checkedSelector(parent));
        return transport.call(PROVIDERS + "BrowseConnectorSources", request.build(),
                ConnectorDiscoveryResponse.getDefaultInstance());
    }

    /** Inspect an advertised selector through the exact connection instance. */
    public ConnectorDiscoveryResponse inspectConnectorSource(ConnectionType type, Resource connection,
            SourceSelector selector) throws IOException, InterruptedException {
        var request = InspectConnectorSourceRequest.newBuilder().setNamespace(namespace)
                .setConnection(connectionRef(type, connection)).setSelector(checkedSelector(selector)).build();
        return transport.call(PROVIDERS + "InspectConnectorSource", request,
                ConnectorDiscoveryResponse.getDefaultInstance());
    }

    /** A lazy, single-use sequence of resource pages. A page may be empty and still have a successor. */
    public final class ResourcePages {
        private final String method;
        private final int size;
        private final HashSet<String> seen = new HashSet<>();
        private String token = "";

        private ResourcePages(String method, int size) {
            if (size < 0 || size > 500) throw new IllegalArgumentException("Page size must be 0..500");
            this.method = method;
            this.size = size;
        }

        public boolean hasNext() { return token != null; }

        /** Read a page. On out_of_range, discard the cursor and start a fresh list. */
        public ListResourcesResponse next() throws IOException, InterruptedException {
            if (!hasNext()) throw new NoSuchElementException();
            var request = ListResourcesRequest.newBuilder().setNamespace(namespace)
                    .setPageSize(size).setPageToken(token).build();
            token = null;
            var page = transport.call(method, request, ListResourcesResponse.getDefaultInstance());
            var next = page.getNextPageToken();
            if (!next.isEmpty()) {
                if (!seen.add(next)) throw new IOException("Repeated resource page token");
                token = next;
            }
            return page;
        }
    }

    /** List workspace tables. Use 0 to request the server default page size. */
    public ResourcePages listTables(int pageSize) {
        return new ResourcePages(CATALOG + "ListTables", pageSize);
    }

    public ResourcePages listTrainingRuns(int pageSize) {
        return new ResourcePages(TRAINING + "ListTrainingRuns", pageSize);
    }

    public ResourcePages listPredictionRuns(int pageSize) {
        return new ResourcePages(PREDICTION + "ListPredictionRuns", pageSize);
    }

    private void checkName(Resource result, String name) throws IOException {
        if (!namespace.equals(result.getNamespace()) || name.isBlank() || !name.equals(result.getName())) {
            throw new IOException("Unexpected or incomplete resource identity");
        }
    }

    private Resource checkResponse(Resource result, String name) throws IOException {
        checkName(result, name);
        if (result.getUid().isBlank()) throw new IOException("Missing resource UID");
        return result;
    }

    private Resource get(String method, String name, Duration budget) throws IOException, InterruptedException {
        var request = GetResourceRequest.newBuilder()
                .setNamespace(namespace).setName(required(name, "name")).build();
        return checkResponse(transport.call(method, request, Resource.getDefaultInstance(), budget), name);
    }

    public Resource getTable(String name) throws IOException, InterruptedException {
        return get(CATALOG + "GetTable", name, timeout);
    }

    /** Read a graph in this workspace. */
    public Resource getGraph(String name) throws IOException, InterruptedException {
        return get(CATALOG + "GetGraph", name, timeout);
    }

    public Resource getPredictionQuery(String name) throws IOException, InterruptedException {
        return get(CATALOG + "GetPredictionQuery", name, timeout);
    }

    public Resource getSnapshotPreparation(String name) throws IOException, InterruptedException {
        return get(CATALOG + "GetSnapshotPreparation", name, timeout);
    }

    public Resource getTrainingRun(String name) throws IOException, InterruptedException {
        return get(TRAINING + "GetTrainingRun", name, timeout);
    }

    public Resource getPredictionRun(String name) throws IOException, InterruptedException {
        return get(PREDICTION + "GetPredictionRun", name, timeout);
    }

    /** Parse a CRD spec JSON object. Preserve string-valued fields such as training seeds. */
    public static Struct parseSpec(String json) throws IOException {
        var spec = Struct.newBuilder();
        JsonFormat.parser().merge(json, spec);
        var parsed = spec.build();
        validateSpec(parsed);
        return parsed;
    }

    private static void validateSpec(Struct spec) {
        spec.getFieldsMap().values().forEach(ProkrustClient::validateValue);
    }

    private static void validateValue(Value value) {
        switch (value.getKindCase()) {
            case NUMBER_VALUE -> {
                var number = value.getNumberValue();
                if (!Double.isFinite(number) || Math.abs(number) > MAX_SAFE_INTEGER) {
                    throw new IllegalArgumentException("Unsafe number in spec for protobuf Struct");
                }
            }
            case LIST_VALUE -> value.getListValue().getValuesList().forEach(ProkrustClient::validateValue);
            case STRUCT_VALUE -> validateSpec(value.getStructValue());
            case KIND_NOT_SET -> throw new IllegalArgumentException("Missing spec value");
            default -> { }
        }
    }

    private CreateResourceRequest createRequest(String name, Struct spec) {
        validateSpec(spec);
        return CreateResourceRequest.newBuilder().setNamespace(namespace)
                .setName(required(name, "name")).setSpec(spec).build();
    }

    private Resource create(String method, String name, Struct spec) throws IOException, InterruptedException {
        return checkResponse(transport.call(method, createRequest(name, spec), Resource.getDefaultInstance()), name);
    }

    /** Register a table with a namespaced source, selector and column mapping. */
    public Resource createTable(String name, Struct spec) throws IOException, InterruptedException {
        return create(CATALOG + "CreateTable", name, spec);
    }

    /** Create a graph from table references and relations. */
    public Resource createGraph(String name, Struct spec) throws IOException, InterruptedException {
        return create(CATALOG + "CreateGraph", name, spec);
    }

    /** Create a prediction query with a graph reference and PQL. */
    public Resource createPredictionQuery(String name, Struct spec) throws IOException, InterruptedException {
        return create(CATALOG + "CreatePredictionQuery", name, spec);
    }

    /** Preview a proposed snapshot preparation. The advisory result has no persisted UID. */
    public Resource previewSnapshotPreparation(String name, Struct spec) throws IOException, InterruptedException {
        var preview = transport.call(CATALOG + "PreviewSnapshotPreparation", createRequest(name, spec),
                Resource.getDefaultInstance());
        checkName(preview, name);
        return preview;
    }

    /** Submit a snapshot preparation for controller resolution. */
    public Resource createSnapshotPreparation(String name, Struct spec) throws IOException, InterruptedException {
        return create(CATALOG + "CreateSnapshotPreparation", name, spec);
    }

    /** Submit once. After an ambiguous failure, reconcile by name and identity before making another write. */
    public Resource createTrainingRun(String name, Struct spec) throws IOException, InterruptedException {
        return create(TRAINING + "CreateTrainingRun", name, spec);
    }

    /** Submit one batch prediction run. */
    public Resource createPredictionRun(String name, Struct spec) throws IOException, InterruptedException {
        return create(PREDICTION + "CreatePredictionRun", name, spec);
    }

    private void checkIdentity(Resource resource) {
        if (!namespace.equals(resource.getNamespace())) throw new IllegalArgumentException("Wrong namespace");
        required(resource.getName(), "resource name");
        required(resource.getUid(), "resource UID");
    }

    /** Poll until success, terminal failure, replacement or deadline. A timeout never cancels the run. */
    public Resource waitForTrainingRun(Resource run, Duration limit) throws IOException, InterruptedException {
        return waitForRun(TRAINING + "GetTrainingRun", run, limit);
    }

    /** Wait for this exact batch prediction run. */
    public Resource waitForPredictionRun(Resource run, Duration limit) throws IOException, InterruptedException {
        return waitForRun(PREDICTION + "GetPredictionRun", run, limit);
    }

    private Resource waitForRun(String method, Resource run, Duration limit) throws IOException, InterruptedException {
        checkIdentity(run);
        long budget = positive(limit).toNanos();
        long start = System.nanoTime();
        long remaining = budget;
        while (remaining > 0) {
            Resource current = get(method, run.getName(), Duration.ofNanos(remaining));
            if (!current.getUid().equals(run.getUid())) throw new IOException("Run was replaced");
            if (!current.getDeletionTimestamp().isEmpty()) throw new RunFailedException(current, "Deleting");
            var fields = current.getStatus().getFieldsMap();
            var observed = fields.get("observedGeneration");
            var phase = fields.get("phase");
            if (phase != null && observed != null && observed.hasNumberValue()
                    && current.getGeneration() > 0 && current.getGeneration() <= MAX_SAFE_INTEGER
                    && observed.getNumberValue() == current.getGeneration()) {
                switch (phase.getStringValue()) {
                    case "Succeeded" -> { return current; }
                    case "Failed", "Cancelled", "Deleting" -> throw new RunFailedException(current, phase.getStringValue());
                }
            }
            remaining = budget - (System.nanoTime() - start);
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, pollInterval.toNanos()));
            remaining = budget - (System.nanoTime() - start);
        }
        throw new HttpTimeoutException("Wait expired for " + run.getName() + " (UID " + run.getUid() + ")");
    }

    /** Fetch the verified report. Its reportJson field retains the original JSON text. */
    public TrainingReportResponse getTrainingRunReport(Resource run) throws IOException, InterruptedException {
        checkIdentity(run);
        var request = GetArtifactRequest.newBuilder().setNamespace(namespace)
                .setName(run.getName()).setUid(run.getUid()).build();
        var report = transport.call(TRAINING + "GetTrainingRunReport", request,
                TrainingReportResponse.getDefaultInstance());
        if (!run.getUid().equals(report.getTrainingRunUid())) throw new IOException("Wrong training report UID");
        return report;
    }

    /** Start at offset zero, then pass nextOffset while hasMore is true. Offsets are unsigned int bits. */
    public ListArtifactFilesResponse listPredictionRunFiles(Resource run, int offset, int pageSize)
            throws IOException, InterruptedException {
        checkIdentity(run);
        if (pageSize < 0 || pageSize > 100) throw new IllegalArgumentException("File page size must be 0..100");
        var request = ListArtifactFilesRequest.newBuilder().setNamespace(namespace).setName(run.getName())
                .setUid(run.getUid()).setOffset(offset).setPageSize(pageSize).build();
        var page = transport.call(PREDICTION + "ListPredictionRunFiles", request,
                ListArtifactFilesResponse.getDefaultInstance());
        if (page.getManifestDigest().isBlank()) throw new IOException("Missing manifest digest");
        if (page.getHasMore() && Integer.compareUnsigned(page.getNextOffset(), offset) <= 0) {
            throw new IOException("File offset did not advance");
        }
        return page;
    }

    /** Use the file index and digest from the same publication. Row offsets use unsigned long bits. */
    public PreviewArtifactResponse previewPredictionRun(Resource run, String manifestDigest, int fileIndex,
            long rowOffset, int rowLimit) throws IOException, InterruptedException {
        checkIdentity(run);
        if (rowLimit < 0 || rowLimit > 100) throw new IllegalArgumentException("Row limit must be 0..100");
        var request = PreviewArtifactRequest.newBuilder().setNamespace(namespace).setName(run.getName())
                .setUid(run.getUid()).setManifestDigest(required(manifestDigest, "manifest digest"))
                .setFileIndex(fileIndex).setRowOffset(rowOffset).setRowLimit(rowLimit).build();
        var page = transport.call(PREDICTION + "PreviewPredictionRun", request,
                PreviewArtifactResponse.getDefaultInstance());
        if (!manifestDigest.equals(page.getManifestDigest()) || !page.hasFile() || page.getFile().getIndex() != fileIndex) {
            throw new IOException("Preview identity changed");
        }
        if (page.getHasMore() && Long.compareUnsigned(page.getNextRowOffset(), rowOffset) <= 0) {
            throw new IOException("Row offset did not advance");
        }
        return page;
    }
}
