import ai.prokrust.api.v1alpha1.*;
import ai.prokrust.sdk.ProkrustClient;
import ai.prokrust.sdk.model.*;
import ai.prokrust.sdk.model.TableSpec.Column;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.util.JsonFormat;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/** Submit the Synthetic tutorial inputs, or inspect the running fixture by UID. */
public final class PrepareInputs {
    public static void main(String[] args) throws Exception {
        if (args.length != 0 && (args.length != 2 || !args[0].equals("--inspect"))) {
            throw new IllegalArgumentException("Usage: PrepareInputs [--inspect FIXTURE_UID]");
        }
        try (var client = ProkrustClient.builder(URI.create(System.getenv("PROKRUST_URL")),
                System.getenv("PROKRUST_NAMESPACE"))
                .serviceAccountTokenFile(Path.of(System.getenv("PROKRUST_TOKEN_FILE"))).build()) {
            var provider = client.listConnectorProviders().getProvidersList().stream()
                    .filter(p -> p.getEnabled() && p.getId().equals("prokrust.ai/synthetic"))
                    .findFirst().orElseThrow(() -> new IllegalStateException("Enable the Synthetic provider first"));
            var type = provider.getConnectionsList().stream().map(ConnectionForm::getType)
                    .filter(t -> t.getKind().equals("SyntheticConnection"))
                    .findFirst().orElseThrow(() -> new IllegalStateException("No SyntheticConnection form"));
            var version = provider.getSelectorsList().stream().filter(SelectorForm::getDefaultForNew)
                    .map(SelectorForm::getSchemaVersion).filter(v -> !v.isBlank())
                    .findFirst().orElseThrow(() -> new IllegalStateException("No default selector version"));
            if (args.length > 0) {
                inspect(client, provider, type, version, args[1]);
                return;
            }

            var connection = SyntheticConnectionSpec.builder().seed(42).partitions(2).rowsPerPartition(64).build();
            var fixture = client.createSourceConnection(type, "fixture", connection);
            record(fixture);
            var ref = new TableSpec.Source.ConnectionRef(type.getApiVersion(), type.getKind(), fixture.getName());
            var source = new TableSpec.Source(ref, events(version));
            record(client.createTable("events", table(source, "reading", "value",
                    Column.PhysicalType.FLOAT64, Column.SemanticType.NUMERICAL, false)));
            record(client.createTable("reference", table(source, "day", "event_time",
                    Column.PhysicalType.UTF8, Column.SemanticType.CATEGORICAL, true)));
            record(client.createGraph("event-graph", graph()));
            var query = new PredictionQuerySpec(new PredictionQuerySpec.GraphRef("event-graph"),
                    "PREDICT events.reading FOR EACH events.event_id");
            record(client.createPredictionQuery("predict-reading", query));
            var spec = preparation();
            var preview = client.previewSnapshotPreparation("event-data", spec);
            System.out.println("Advisory preview " + JsonFormat.printer().print(preview.getStatus()));
            record(client.createSnapshotPreparation("event-data", spec));
        }
    }

    static ConnectorSelector events(String version) {
        return new ConnectorSelector(version, new SyntheticSelector(SyntheticSelector.Dataset.EVENTS));
    }

    static TableSpec table(TableSpec.Source source, String column, String physicalName,
            Column.PhysicalType physicalType, Column.SemanticType semanticType, boolean feature) {
        var id = Column.builder().name("event_id").physicalType(Column.PhysicalType.UTF8)
                .semanticType(Column.SemanticType.ID).feature(false).build();
        var value = Column.builder().name(column).physicalType(physicalType)
                .semanticType(semanticType).feature(feature).build();
        var mapping = TableSpec.Ingestion.Column.builder().name(column)
                .source(TableSpec.Ingestion.Column.Source.builder().name(physicalName).build()).build();
        return TableSpec.builder().source(source).columns(List.of(id, value)).primaryKey("event_id")
                .featureTimePolicy(TableSpec.FeatureTimePolicy.STATIC)
                .ingestion(TableSpec.Ingestion.builder().columns(List.of(mapping)).build()).build();
    }

    static GraphSpec graph() {
        var relation = GraphSpec.Relation.builder().name("events-reference")
                .source(new GraphSpec.Relation.Source("event_id", "events"))
                .destination(new GraphSpec.Relation.Destination("event_id", "reference"))
                .missingDestination(GraphSpec.Relation.MissingDestination.ERROR).build();
        return GraphSpec.builder().tables(Map.of(
                "events", new GraphSpec.Table(new GraphSpec.Table.TableRef("events")),
                "reference", new GraphSpec.Table(new GraphSpec.Table.TableRef("reference"))))
                .relations(List.of(relation)).build();
    }

    static SnapshotPreparationSpec preparation() {
        var resources = ResourceRequirements.builder()
                .requests(Map.of("cpu", "250m", "memory", "512Mi", "ephemeral-storage", "512Mi"))
                .limits(Map.of("cpu", "1", "memory", "2Gi", "ephemeral-storage", "2Gi")).build();
        var table = SnapshotPreparationSpec.Table.builder()
                .snapshotTemplate(SnapshotPreparationSpec.Table.SnapshotTemplate.builder().build()).build();
        return SnapshotPreparationSpec.builder()
                .graphRef(SnapshotPreparationSpec.GraphRef.builder().name("event-graph").build())
                .coverage(SnapshotPreparationSpec.Coverage.builder().completeThrough("2026-02-01T00:00:00Z").build())
                .tables(Map.of("events", table, "reference", table))
                .execution(SnapshotPreparationSpec.Execution.builder().maxConcurrentTableBuilds(1)
                        .tableResources(resources).graphResources(resources).build()).build();
    }

    private static void record(Resource resource) {
        System.out.println(resource.getName() + " " + resource.getUid());
    }

    private static JsonObject decode(ConnectorDiscoveryResponse response) {
        return JsonParser.parseString(response.getResponseJson().toStringUtf8()).getAsJsonObject();
    }

    // Run separately after startup. Synthetic exposes a single, unpaginated Events source.
    private static void inspect(ProkrustClient client, ConnectorProvider provider, ConnectionType type,
            String version, String uid) throws Exception {
        if (!provider.getCapabilitiesList().containsAll(List.of("probe", "browse", "inspect"))) {
            throw new IllegalStateException("The installed provider does not support all three discovery calls");
        }
        var fixture = client.getSourceConnection(type, "fixture");
        if (!uid.equals(fixture.getUid())) throw new IllegalStateException("Fixture UID changed");
        var probe = decode(client.probeSourceConnection(type, fixture));
        if (!probe.has("usable") || !probe.get("usable").getAsBoolean()) {
            throw new IllegalStateException("Fixture is not usable");
        }
        var page = decode(client.browseConnectorSources(type, fixture, null, 0, new byte[0]));
        if (page.has("entries")) {
            for (var item : page.getAsJsonArray("entries")) {
                var entry = item.getAsJsonObject();
                if (!entry.has("selectable") || !entry.get("selectable").getAsBoolean()) continue;
                var selector = entry.getAsJsonObject("selector");
                if (!version.equals(selector.get("schemaVersion").getAsString())) continue;
                var config = Base64.getDecoder().decode(selector.get("canonicalJson").getAsString());
                var data = JsonParser.parseString(new String(config, StandardCharsets.UTF_8)).getAsJsonObject();
                if (data.size() != 1 || !data.has("dataset") || !"events".equals(data.get("dataset").getAsString())) continue;
                System.out.println(decode(client.inspectConnectorSource(type, fixture, events(version))));
                return;
            }
        }
        throw new IllegalStateException("No selectable Synthetic source with the default schema");
    }
}
