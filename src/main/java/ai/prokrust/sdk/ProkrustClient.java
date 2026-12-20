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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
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
    private final Object reviewOwner = new Object();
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
        return listFiles(PREDICTION + "ListPredictionRunFiles", run, offset, pageSize);
    }

    /** List a table snapshot's published files. Start at offset zero. */
    public ListArtifactFilesResponse listTableSnapshotFiles(Resource snapshot, int offset, int pageSize)
            throws IOException, InterruptedException {
        return listFiles(CATALOG + "ListTableSnapshotFiles", snapshot, offset, pageSize);
    }

    private ListArtifactFilesResponse listFiles(String method, Resource run, int offset, int pageSize)
            throws IOException, InterruptedException {
        checkIdentity(run);
        if (pageSize < 0 || pageSize > 100) throw new IllegalArgumentException("File page size must be 0..100");
        var request = ListArtifactFilesRequest.newBuilder().setNamespace(namespace).setName(run.getName())
                .setUid(run.getUid()).setOffset(offset).setPageSize(pageSize).build();
        var page = transport.call(method, request,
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

    /** Watch a GraphSnapshot by name, pinning the UID from its initial snapshot. */
    public RpcStream<WatchResourceResponse> watchGraphSnapshot(String name, Duration limit)
            throws IOException, InterruptedException {
        return watch(CATALOG + "WatchGraphSnapshot", name, "", limit);
    }

    /** Watch one GraphSnapshot by UID, starting with the current snapshot. */
    public RpcStream<WatchResourceResponse> watchGraphSnapshot(Resource resource, Duration limit)
            throws IOException, InterruptedException {
        return watch(CATALOG + "WatchGraphSnapshot", resource, limit);
    }

    /** Watch a SnapshotBuild by name, pinning the UID from its initial snapshot. */
    public RpcStream<WatchResourceResponse> watchSnapshotBuild(String name, Duration limit)
            throws IOException, InterruptedException {
        return watch(CATALOG + "WatchSnapshotBuild", name, "", limit);
    }

    /** Watch one SnapshotBuild by UID, starting with the current snapshot. */
    public RpcStream<WatchResourceResponse> watchSnapshotBuild(Resource resource, Duration limit)
            throws IOException, InterruptedException {
        return watch(CATALOG + "WatchSnapshotBuild", resource, limit);
    }

    /** Watch a TableSnapshot by name, pinning the UID from its initial snapshot. */
    public RpcStream<WatchResourceResponse> watchTableSnapshot(String name, Duration limit)
            throws IOException, InterruptedException {
        return watch(CATALOG + "WatchTableSnapshot", name, "", limit);
    }

    /** Watch one TableSnapshot by UID, starting with the current snapshot. */
    public RpcStream<WatchResourceResponse> watchTableSnapshot(Resource resource, Duration limit)
            throws IOException, InterruptedException {
        return watch(CATALOG + "WatchTableSnapshot", resource, limit);
    }

    /** Watch a InferenceEndpoint by name, pinning the UID from its initial snapshot. */
    public RpcStream<WatchResourceResponse> watchInferenceEndpoint(String name, Duration limit)
            throws IOException, InterruptedException {
        return watch(PREDICTION + "WatchInferenceEndpoint", name, "", limit);
    }

    /** Watch one InferenceEndpoint by UID, starting with the current snapshot. */
    public RpcStream<WatchResourceResponse> watchInferenceEndpoint(Resource resource, Duration limit)
            throws IOException, InterruptedException {
        return watch(PREDICTION + "WatchInferenceEndpoint", resource, limit);
    }

    /** Watch a PredictionRun by name, pinning the UID from its initial snapshot. */
    public RpcStream<WatchResourceResponse> watchPredictionRun(String name, Duration limit)
            throws IOException, InterruptedException {
        return watch(PREDICTION + "WatchPredictionRun", name, "", limit);
    }

    /** Watch one PredictionRun by UID, starting with the current snapshot. */
    public RpcStream<WatchResourceResponse> watchPredictionRun(Resource resource, Duration limit)
            throws IOException, InterruptedException {
        return watch(PREDICTION + "WatchPredictionRun", resource, limit);
    }

    /** Watch a TrainingRun by name, pinning the UID from its initial snapshot. */
    public RpcStream<WatchResourceResponse> watchTrainingRun(String name, Duration limit)
            throws IOException, InterruptedException {
        return watch(TRAINING + "WatchTrainingRun", name, "", limit);
    }

    /** Watch one TrainingRun by UID, starting with the current snapshot. */
    public RpcStream<WatchResourceResponse> watchTrainingRun(Resource resource, Duration limit)
            throws IOException, InterruptedException {
        return watch(TRAINING + "WatchTrainingRun", resource, limit);
    }

    /** Watch a TrainingStudy by name, pinning the UID from its initial snapshot. */
    public RpcStream<WatchResourceResponse> watchTrainingStudy(String name, Duration limit)
            throws IOException, InterruptedException {
        return watch(TRAINING + "WatchTrainingStudy", name, "", limit);
    }

    /** Watch one TrainingStudy by UID, starting with the current snapshot. */
    public RpcStream<WatchResourceResponse> watchTrainingStudy(Resource resource, Duration limit)
            throws IOException, InterruptedException {
        return watch(TRAINING + "WatchTrainingStudy", resource, limit);
    }

    private RpcStream<WatchResourceResponse> watch(String method, Resource resource, Duration limit)
            throws IOException, InterruptedException {
        checkIdentity(resource);
        return watch(method, resource.getName(), resource.getUid(), limit);
    }

    private RpcStream<WatchResourceResponse> watch(String method, String name, String uid, Duration limit)
            throws IOException, InterruptedException {
        var request = WatchResourceRequest.newBuilder().setNamespace(namespace)
                .setName(required(name, "name")).setUid(uid).build();
        return transport.stream(method, request, WatchResourceResponse.getDefaultInstance(), limit,
                new RpcStream.Validator<>() {
                    private String pinned = uid;
                    private boolean initial = true;
                    private boolean deleted;

                    public void check(WatchResourceResponse event) throws IOException {
                        if (event == null) {
                            if (initial) throw new IOException("Watch ended without a snapshot");
                            return;
                        }
                        var observed = checkResponse(event.getResource(), name);
                        if (initial && pinned.isEmpty()) pinned = observed.getUid();
                        if (!pinned.equals(observed.getUid())) throw new IOException("Resource UID changed");
                        var type = event.getType();
                        boolean expected = switch (type) {
                            case WATCH_EVENT_TYPE_SNAPSHOT -> initial;
                            case WATCH_EVENT_TYPE_MODIFIED, WATCH_EVENT_TYPE_DELETED -> !initial;
                            default -> false;
                        };
                        if (deleted || !expected) {
                            throw new IOException("Unexpected watch event");
                        }
                        initial = false;
                        deleted = type == WatchEventType.WATCH_EVENT_TYPE_DELETED;
                    }
                });
    }

    /** List workflow pods and containers authorized for this GraphSnapshot. */
    public ListLogTargetsResponse listGraphSnapshotLogTargets(Resource owner) throws IOException, InterruptedException {
        return logTargets(CATALOG + "ListGraphSnapshotLogTargets", owner);
    }

    /** Read one GraphSnapshot log target without automatic replay. Zero tail lines starts at the beginning. */
    public RpcStream<StreamLogsResponse> streamGraphSnapshotLogs(Resource owner, LogTarget target,
            int tailLines, boolean follow, Duration limit) throws IOException, InterruptedException {
        return logs(CATALOG + "StreamGraphSnapshotLogs", owner, target, tailLines, follow, limit);
    }

    /** List workflow pods and containers authorized for this SnapshotBuild. */
    public ListLogTargetsResponse listSnapshotBuildLogTargets(Resource owner) throws IOException, InterruptedException {
        return logTargets(CATALOG + "ListSnapshotBuildLogTargets", owner);
    }

    /** Read one SnapshotBuild log target without automatic replay. Zero tail lines starts at the beginning. */
    public RpcStream<StreamLogsResponse> streamSnapshotBuildLogs(Resource owner, LogTarget target,
            int tailLines, boolean follow, Duration limit) throws IOException, InterruptedException {
        return logs(CATALOG + "StreamSnapshotBuildLogs", owner, target, tailLines, follow, limit);
    }

    /** List workflow pods and containers authorized for this TableSnapshot. */
    public ListLogTargetsResponse listTableSnapshotLogTargets(Resource owner) throws IOException, InterruptedException {
        return logTargets(CATALOG + "ListTableSnapshotLogTargets", owner);
    }

    /** Read one TableSnapshot log target without automatic replay. Zero tail lines starts at the beginning. */
    public RpcStream<StreamLogsResponse> streamTableSnapshotLogs(Resource owner, LogTarget target,
            int tailLines, boolean follow, Duration limit) throws IOException, InterruptedException {
        return logs(CATALOG + "StreamTableSnapshotLogs", owner, target, tailLines, follow, limit);
    }

    /** List workflow pods and containers authorized for this PredictionRun. */
    public ListLogTargetsResponse listPredictionRunLogTargets(Resource owner) throws IOException, InterruptedException {
        return logTargets(PREDICTION + "ListPredictionRunLogTargets", owner);
    }

    /** Read one PredictionRun log target without automatic replay. Zero tail lines starts at the beginning. */
    public RpcStream<StreamLogsResponse> streamPredictionRunLogs(Resource owner, LogTarget target,
            int tailLines, boolean follow, Duration limit) throws IOException, InterruptedException {
        return logs(PREDICTION + "StreamPredictionRunLogs", owner, target, tailLines, follow, limit);
    }

    /** List workflow pods and containers authorized for this TrainingRun. */
    public ListLogTargetsResponse listTrainingRunLogTargets(Resource owner) throws IOException, InterruptedException {
        return logTargets(TRAINING + "ListTrainingRunLogTargets", owner);
    }

    /** Read one TrainingRun log target without automatic replay. Zero tail lines starts at the beginning. */
    public RpcStream<StreamLogsResponse> streamTrainingRunLogs(Resource owner, LogTarget target,
            int tailLines, boolean follow, Duration limit) throws IOException, InterruptedException {
        return logs(TRAINING + "StreamTrainingRunLogs", owner, target, tailLines, follow, limit);
    }

    private ListLogTargetsResponse logTargets(String method, Resource owner) throws IOException, InterruptedException {
        checkIdentity(owner);
        var request = ListLogTargetsRequest.newBuilder().setNamespace(namespace)
                .setName(owner.getName()).setUid(owner.getUid()).build();
        var response = transport.call(method, request, ListLogTargetsResponse.getDefaultInstance());
        for (var target : response.getTargetsList()) {
            if (target.getPodName().isBlank() || target.getContainer().isBlank()) {
                throw new IOException("Incomplete log target");
            }
        }
        return response;
    }

    private RpcStream<StreamLogsResponse> logs(String method, Resource owner, LogTarget target,
            int tailLines, boolean follow, Duration limit) throws IOException, InterruptedException {
        checkIdentity(owner);
        if (tailLines < 0 || tailLines > 10_000) throw new IllegalArgumentException("Tail lines must be 0..10000");
        var request = StreamLogsRequest.newBuilder().setNamespace(namespace)
                .setName(owner.getName()).setUid(owner.getUid()).setPodName(required(target.getPodName(), "pod name"))
                .setContainer(required(target.getContainer(), "container")).setTailLines(tailLines).setFollow(follow).build();
        return transport.stream(method, request, StreamLogsResponse.getDefaultInstance(), limit, line -> {
            if (line != null && (!target.getPodName().equals(line.getPodName())
                    || !target.getContainer().equals(line.getContainer()))) {
                throw new IOException("Unexpected log target");
            }
        });
    }

    /** Download a listed table file, returning bytes only after complete SHA-256 verification. */
    public byte[] downloadTableSnapshotFile(Resource snapshot, String manifestDigest, ArtifactFile file, Duration limit)
            throws IOException, InterruptedException {
        return download(CATALOG + "DownloadTableSnapshotFile", snapshot, manifestDigest, file, limit);
    }

    /** Download a listed prediction file, returning bytes only after complete SHA-256 verification. */
    public byte[] downloadPredictionRunFile(Resource run, String manifestDigest, ArtifactFile file, Duration limit)
            throws IOException, InterruptedException {
        return download(PREDICTION + "DownloadPredictionRunFile", run, manifestDigest, file, limit);
    }

    private byte[] download(String method, Resource owner, String manifest, ArtifactFile file, Duration limit)
            throws IOException, InterruptedException {
        checkIdentity(owner);
        if (!manifest.matches("sha256:[0-9a-f]{64}") || !file.getDigest().matches("sha256:[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Expected SHA-256 manifest and file digests from a file listing");
        }
        long size = file.getSizeBytes();
        if (size < 0 || size > 16 * 1024 * 1024) throw new IllegalArgumentException("File exceeds 16 MiB");
        var request = DownloadArtifactFileRequest.newBuilder().setNamespace(namespace).setName(owner.getName())
                .setUid(owner.getUid()).setManifestDigest(manifest).setFileIndex(file.getIndex()).build();
        byte[] bytes = new byte[(int) size];
        int offset = 0;
        boolean received = false;
        try (var stream = transport.stream(method, request, DownloadArtifactFileResponse.getDefaultInstance(),
                limit, ignored -> { })) {
            for (var chunk = stream.next(); chunk != null; chunk = stream.next()) {
                var actual = chunk.getFile();
                int length = chunk.getData().size();
                if (!manifest.equals(chunk.getManifestDigest()) || !chunk.hasFile()
                        || file.getIndex() != actual.getIndex() || size != actual.getSizeBytes()
                        || !file.getFilename().equals(actual.getFilename())
                        || !file.getMediaType().equals(actual.getMediaType())
                        || !file.getDigest().equals(actual.getDigest()) || chunk.getOffset() != offset
                        || length > 64 * 1024 || length > size - offset || (length == 0 && (received || size != 0))) {
                    throw new IOException("Download identity or byte sequence changed");
                }
                chunk.getData().copyTo(bytes, offset);
                offset += length;
                received = true;
            }
        }
        if (!received || offset != size) throw new IOException("Incomplete download");
        try {
            var hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            if (!file.getDigest().equals("sha256:" + HexFormat.of().formatHex(hash))) {
                throw new IOException("Downloaded file checksum mismatch");
            }
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e); // SHA-256 is mandatory in Java 17.
        }
        return bytes;
    }

    private void checkVersion(Resource current) {
        checkIdentity(current);
        required(current.getResourceVersion(), "resource version");
    }

    private Resource checkSame(Resource result, Resource current) throws IOException {
        checkResponse(result, current.getName());
        if (!result.getUid().equals(current.getUid())) throw new IOException("Resource UID changed");
        return result;
    }

    private Resource update(String method, Resource current, Struct replacement) throws IOException, InterruptedException {
        checkVersion(current);
        validateSpec(Objects.requireNonNull(replacement, "Complete replacement spec"));
        var request = UpdateResourceRequest.newBuilder().setNamespace(namespace).setName(current.getName())
                .setUid(current.getUid()).setResourceVersion(current.getResourceVersion()).setSpec(replacement).build();
        return checkSame(transport.call(method, request, Resource.getDefaultInstance()), current);
    }

    /** Replace the complete BallistaCluster spec using the UID and resource version from the current read. */
    public Resource updateBallistaCluster(Resource current, Struct replacement) throws IOException, InterruptedException {
        return update(CATALOG + "UpdateBallistaCluster", current, replacement);
    }

    /** Replace the complete Graph spec using the UID and resource version from the current read. */
    public Resource updateGraph(Resource current, Struct replacement) throws IOException, InterruptedException {
        return update(CATALOG + "UpdateGraph", current, replacement);
    }

    /** Replace the complete PredictionQuery spec using the UID and resource version from the current read. */
    public Resource updatePredictionQuery(Resource current, Struct replacement) throws IOException, InterruptedException {
        return update(CATALOG + "UpdatePredictionQuery", current, replacement);
    }

    /** Replace the complete ProkrustPolicy spec using the UID and resource version from the current read. */
    public Resource updateProkrustPolicy(Resource current, Struct replacement) throws IOException, InterruptedException {
        return update(CATALOG + "UpdateProkrustPolicy", current, replacement);
    }

    /** Replace the complete Table spec using the UID and resource version from the current read. */
    public Resource updateTable(Resource current, Struct replacement) throws IOException, InterruptedException {
        return update(CATALOG + "UpdateTable", current, replacement);
    }

    /** Replace the complete InferenceEndpoint spec using the UID and resource version from the current read. */
    public Resource updateInferenceEndpoint(Resource current, Struct replacement) throws IOException, InterruptedException {
        return update(PREDICTION + "UpdateInferenceEndpoint", current, replacement);
    }

    /** Set a single-line title. An explicit empty string clears the annotation. */
    public Resource setResourceTitle(String kind, Resource current, String title) throws IOException, InterruptedException {
        checkVersion(current);
        switch (required(kind, "kind")) {
            case "PredictionQuery", "TrainingRun", "TrainingStudy", "Model", "PredictionRun", "InferenceEndpoint",
                    "Table", "TableSnapshot", "Graph", "GraphSnapshot" -> { }
            default -> throw new IllegalArgumentException("Unsupported title kind");
        }
        if (title == null) throw new IllegalArgumentException("Supply an explicit title");
        var trimmed = title.strip();
        if (trimmed.codePointCount(0, trimmed.length()) > 120
                || trimmed.codePoints().anyMatch(c -> Character.isISOControl(c) || c == 0x2028 || c == 0x2029)) {
            throw new IllegalArgumentException("Title must be one line of at most 120 characters");
        }
        var request = SetResourceTitleRequest.newBuilder().setKind(kind).setNamespace(namespace)
                .setName(current.getName()).setUid(current.getUid()).setResourceVersion(current.getResourceVersion())
                .setTitle(title).build();
        return checkSame(transport.call(CATALOG + "SetResourceTitle", request, Resource.getDefaultInstance()), current);
    }

    private CancelResourceRequest cancelRequest(Resource current) {
        checkVersion(current);
        return CancelResourceRequest.newBuilder().setNamespace(namespace).setName(current.getName())
                .setUid(current.getUid()).setResourceVersion(current.getResourceVersion()).build();
    }

    private Resource cancel(String method, Resource current) throws IOException, InterruptedException {
        return checkSame(transport.call(method, cancelRequest(current), Resource.getDefaultInstance()), current);
    }

    /** Request cancellation of this exact GraphSnapshot. Read status to follow cleanup. */
    public Resource cancelGraphSnapshot(Resource current) throws IOException, InterruptedException {
        return cancel(CATALOG + "CancelGraphSnapshot", current);
    }

    /** Request cancellation of this exact SnapshotPreparation. Read status to follow cleanup. */
    public Resource cancelSnapshotPreparation(Resource current) throws IOException, InterruptedException {
        return cancel(CATALOG + "CancelSnapshotPreparation", current);
    }

    /** Request cancellation of this exact TableSnapshot. Read status to follow cleanup. */
    public Resource cancelTableSnapshot(Resource current) throws IOException, InterruptedException {
        return cancel(CATALOG + "CancelTableSnapshot", current);
    }

    /** Request cancellation of this exact PredictionRun. Read status to follow cleanup. */
    public Resource cancelPredictionRun(Resource current) throws IOException, InterruptedException {
        return cancel(PREDICTION + "CancelPredictionRun", current);
    }

    /** Request cancellation of this exact TrainingRun. Read status to follow cleanup. */
    public Resource cancelTrainingRun(Resource current) throws IOException, InterruptedException {
        return cancel(TRAINING + "CancelTrainingRun", current);
    }

    /** Request cancellation of this exact TrainingStudy. Read status to follow cleanup. */
    public Resource cancelTrainingStudy(Resource current) throws IOException, InterruptedException {
        return cancel(TRAINING + "CancelTrainingStudy", current);
    }

    /** Check the returned disposition for an already terminal or committing build. */
    public CancelBuildResponse cancelSnapshotBuild(Resource current) throws IOException, InterruptedException {
        var result = transport.call(CATALOG + "CancelSnapshotBuild", cancelRequest(current),
                CancelBuildResponse.getDefaultInstance());
        checkSame(result.getResource(), current);
        return result;
    }

    /** Request or recover one retry build using the same request ID for the same snapshot intent. */
    public Resource retrySnapshot(String kind, Resource snapshot, String requestId) throws IOException, InterruptedException {
        return retrySnapshot(kind, snapshot, requestId, null, null);
    }

    /** Retry a TableSnapshot or GraphSnapshot. Null resources or placement omit the corresponding override. */
    public Resource retrySnapshot(String kind, Resource snapshot, String requestId, Struct resources,
            PlacementTemplateReference placement) throws IOException, InterruptedException {
        checkIdentity(snapshot);
        if (!"TableSnapshot".equals(kind) && !"GraphSnapshot".equals(kind)) {
            throw new IllegalArgumentException("Expected TableSnapshot or GraphSnapshot");
        }
        if (!required(requestId, "request ID").matches("[a-z0-9-]{8,64}")) {
            throw new IllegalArgumentException("Use 8 to 64 lowercase letters, digits or hyphens for the request ID");
        }
        var request = RetrySnapshotRequest.newBuilder().setNamespace(namespace).setKind(kind)
                .setName(snapshot.getName()).setUid(snapshot.getUid()).setRequestId(requestId);
        if (resources != null) {
            validateSpec(resources);
            request.setResources(resources);
        }
        if (placement != null) {
            required(placement.getName(), "placement template name");
            request.setPlacementTemplateRef(placement);
        }
        // The returned SnapshotBuild carries its own name and UID.
        var build = transport.call(CATALOG + "RetrySnapshot", request.build(), Resource.getDefaultInstance());
        checkResponse(build, build.getName());
        var intent = build.getSpec().getFieldsOrDefault("request", Value.getDefaultInstance()).getStructValue();
        var ref = intent.getFieldsOrDefault("snapshotRef", Value.getDefaultInstance()).getStructValue();
        if (!requestId.equals(text(intent, "requestId")) || !kind.equals(text(ref, "kind"))
                || !snapshot.getName().equals(text(ref, "name")) || !snapshot.getUid().equals(text(ref, "uid"))) {
            throw new IOException("Retry build does not match the requested snapshot and request ID");
        }
        return build;
    }

    private static String text(Struct value, String key) {
        return value.getFieldsOrDefault(key, Value.getDefaultInstance()).getStringValue();
    }

    /** Submit one preparation command with explicit failed attempts and the observed command sequence plus one. */
    public Resource retrySnapshotPreparation(Resource current, String commandId, long sequence,
            List<BuildAttemptReference> failedBuilds, Map<String, Struct> overrides)
            throws IOException, InterruptedException {
        checkVersion(current);
        int length = required(commandId, "command ID").getBytes(StandardCharsets.UTF_8).length;
        if (length < 8 || length > 64 || sequence < 1 || sequence > MAX_SAFE_INTEGER
                || failedBuilds.isEmpty() || failedBuilds.size() > 65) {
            throw new IllegalArgumentException("Invalid preparation command ID, sequence or failed build count");
        }
        var seen = new HashSet<String>();
        for (var attempt : failedBuilds) {
            required(attempt.getName(), "build name");
            if (attempt.getOrdinal() == 0 || !seen.add(required(attempt.getUid(), "build UID"))) {
                throw new IllegalArgumentException("Expected a positive ordinal and a unique UID for each failed build");
            }
        }
        overrides.forEach((step, spec) -> {
            required(step, "step alias");
            validateSpec(spec);
        });
        var request = RetrySnapshotPreparationRequest.newBuilder().setNamespace(namespace)
                .setName(current.getName()).setUid(current.getUid()).setResourceVersion(current.getResourceVersion())
                .setCommandId(commandId).setSequence(sequence).addAllFailedBuildRefs(failedBuilds)
                .putAllResourceOverrides(overrides).build();
        return checkSame(transport.call(CATALOG + "RetrySnapshotPreparation", request, Resource.getDefaultInstance()), current);
    }

    /** Review one resource by name and UID, including kinds with no dedicated read helper. */
    public DeletionReview reviewDeletion(String kind, String name, String uid) throws IOException, InterruptedException {
        var request = ReviewDeletionRequest.newBuilder().setNamespace(namespace).setKind(required(kind, "kind"))
                .setName(required(name, "name")).setUid(required(uid, "UID")).build();
        var review = transport.call(CATALOG + "ReviewDeletion", request, ReviewDeletionResponse.getDefaultInstance());
        var current = checkResponse(review.getResource(), name);
        if (!uid.equals(current.getUid()) || current.getResourceVersion().isBlank()) {
            throw new IOException("Deletion review returned a different UID or missing version");
        }
        return new DeletionReview(reviewOwner, kind, review);
    }

    /** Review the current version of this UID. Read the returned resource before deciding to delete. */
    public DeletionReview reviewDeletion(String kind, Resource current) throws IOException, InterruptedException {
        checkIdentity(current);
        return reviewDeletion(kind, current.getName(), current.getUid());
    }

    private DeleteResourceResponse delete(String method, Resource current) throws IOException, InterruptedException {
        checkVersion(current);
        var request = DeleteResourceRequest.newBuilder().setNamespace(namespace).setName(current.getName())
                .setUid(current.getUid()).setResourceVersion(current.getResourceVersion()).build();
        return delete(method, current, request);
    }

    private DeleteResourceResponse delete(String method, Resource current, DeleteResourceRequest request)
            throws IOException, InterruptedException {
        var result = transport.call(method, request, DeleteResourceResponse.getDefaultInstance());
        checkSame(result.getResource(), current);
        if (!result.getDeletionRequested()) throw new IOException("Deletion was not acknowledged");
        return result;
    }

    /** Request deletion of one ArtifactStore using both concurrency preconditions. */
    public DeleteResourceResponse deleteArtifactStore(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteArtifactStore", current);
    }

    /** The current server blocks cluster deletion pending drain support. */
    public DeleteResourceResponse deleteBallistaCluster(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteBallistaCluster", current);
    }

    /** Request deletion of one Graph using both concurrency preconditions. */
    public DeleteResourceResponse deleteGraph(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteGraph", current);
    }

    /** Request deletion of one GraphSnapshot using both concurrency preconditions. */
    public DeleteResourceResponse deleteGraphSnapshot(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteGraphSnapshot", current);
    }

    /** Ordinary deletion requires a query with no dependants. */
    public DeleteResourceResponse deletePredictionQuery(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeletePredictionQuery", current);
    }

    /** Request deletion of one ProkrustPolicy using both concurrency preconditions. */
    public DeleteResourceResponse deleteProkrustPolicy(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteProkrustPolicy", current);
    }

    /** Request deletion of one SnapshotBuild using both concurrency preconditions. */
    public DeleteResourceResponse deleteSnapshotBuild(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteSnapshotBuild", current);
    }

    /** Request deletion of one SnapshotPreparation using both concurrency preconditions. */
    public DeleteResourceResponse deleteSnapshotPreparation(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteSnapshotPreparation", current);
    }

    /** Request deletion of one Table using both concurrency preconditions. */
    public DeleteResourceResponse deleteTable(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteTable", current);
    }

    /** Request deletion of one TableSnapshot using both concurrency preconditions. */
    public DeleteResourceResponse deleteTableSnapshot(Resource current) throws IOException, InterruptedException {
        return delete(CATALOG + "DeleteTableSnapshot", current);
    }

    /** Request deletion of one Model using both concurrency preconditions. */
    public DeleteResourceResponse deleteModel(Resource current) throws IOException, InterruptedException {
        return delete(TRAINING + "DeleteModel", current);
    }

    /** Request deletion of one TrainingRun using both concurrency preconditions. */
    public DeleteResourceResponse deleteTrainingRun(Resource current) throws IOException, InterruptedException {
        return delete(TRAINING + "DeleteTrainingRun", current);
    }

    /** Ordinary study deletion preserves child training runs. */
    public DeleteResourceResponse deleteTrainingStudy(Resource current) throws IOException, InterruptedException {
        return delete(TRAINING + "DeleteTrainingStudy", current);
    }

    /** The current server blocks endpoint deletion pending drain support. */
    public DeleteResourceResponse deleteInferenceEndpoint(Resource current) throws IOException, InterruptedException {
        return delete(PREDICTION + "DeleteInferenceEndpoint", current);
    }

    /** Request deletion of one PredictionRun using both concurrency preconditions. */
    public DeleteResourceResponse deletePredictionRun(Resource current) throws IOException, InterruptedException {
        return delete(PREDICTION + "DeletePredictionRun", current);
    }

    /** Delete one provider connection. Its acknowledgement normally contains only deletionRequested. */
    public DeleteResourceResponse deleteSourceConnection(ConnectionType type, Resource current)
            throws IOException, InterruptedException {
        checkVersion(current);
        var request = DeleteSourceConnectionRequest.newBuilder().setNamespace(namespace).setType(registeredType(type))
                .setName(current.getName()).setUid(current.getUid()).setResourceVersion(current.getResourceVersion()).build();
        var result = transport.call(PROVIDERS + "DeleteSourceConnection", request, DeleteResourceResponse.getDefaultInstance());
        if (result.hasResource()) checkSame(result.getResource(), current);
        if (!result.getDeletionRequested()) throw new IOException("Connection deletion was not acknowledged");
        return result;
    }

    /** Explicitly consent to cancellation and removal of every reviewed query child. */
    public DeleteResourceResponse deletePredictionQueryCascade(DeletionReview review, String requestId)
            throws IOException, InterruptedException {
        return delete(CATALOG + "DeletePredictionQuery", review.resource(),
                review.cascade(reviewOwner, "PredictionQuery", requestId));
    }

    /** Explicitly consent to removing the exact reviewed TrainingRun children with their study. */
    public DeleteResourceResponse deleteTrainingStudyWithChildren(DeletionReview review, String requestId)
            throws IOException, InterruptedException {
        return delete(TRAINING + "DeleteTrainingStudy", review.resource(),
                review.cascade(reviewOwner, "TrainingStudy", requestId));
    }
}
