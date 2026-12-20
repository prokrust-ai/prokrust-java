import ai.prokrust.api.v1alpha1.*;
import ai.prokrust.sdk.ProkrustClient;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import com.google.protobuf.util.JsonFormat;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;

/** Submit the Synthetic tutorial inputs, or inspect the running fixture by UID. */
public final class PrepareInputs {
    public static void main(String[] args) throws Exception {
        if (args.length != 0 && (args.length != 2 || !args[0].equals("--inspect"))) {
            throw new IllegalArgumentException("Usage: PrepareInputs [--inspect FIXTURE_UID]");
        }
        var specs = JsonParser.parseString(Files.readString(Path.of("examples/synthetic.json"))).getAsJsonObject();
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

            var fixture = client.createSourceConnection(type, "fixture",
                    ByteString.copyFromUtf8(specs.get("fixture").toString()));
            record(fixture);
            for (var name : List.of("events", "reference")) {
                var table = specs.getAsJsonObject(name);
                var source = table.getAsJsonObject("source");
                var ref = source.getAsJsonObject("connectionRef");
                ref.addProperty("apiVersion", type.getApiVersion());
                ref.addProperty("kind", type.getKind());
                ref.addProperty("name", fixture.getName());
                source.getAsJsonObject("selector").addProperty("schemaVersion", version);
                record(client.createTable(name, ProkrustClient.parseSpec(table.toString())));
            }
            record(client.createGraph("event-graph", ProkrustClient.parseSpec(specs.get("event-graph").toString())));
            record(client.createPredictionQuery("predict-reading",
                    ProkrustClient.parseSpec(specs.get("predict-reading").toString())));
            var spec = ProkrustClient.parseSpec(specs.get("event-data").toString());
            var preview = client.previewSnapshotPreparation("event-data", spec);
            System.out.println("Advisory preview " + JsonFormat.printer().print(preview.getStatus()));
            record(client.createSnapshotPreparation("event-data", spec));
        }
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
        var page = decode(client.browseConnectorSources(type, fixture, null, 0, ByteString.EMPTY));
        if (page.has("entries")) {
            for (var item : page.getAsJsonArray("entries")) {
                var entry = item.getAsJsonObject();
                if (!entry.has("selectable") || !entry.get("selectable").getAsBoolean()) continue;
                var selector = entry.getAsJsonObject("selector");
                if (!version.equals(selector.get("schemaVersion").getAsString())) continue;
                var config = Base64.getDecoder().decode(selector.get("canonicalJson").getAsString());
                var selected = SourceSelector.newBuilder().setSchemaVersion(version)
                        .setConfigJson(ByteString.copyFrom(config)).build();
                System.out.println(decode(client.inspectConnectorSource(type, fixture, selected)));
                return;
            }
        }
        throw new IllegalStateException("No selectable Synthetic source with the default schema");
    }
}
