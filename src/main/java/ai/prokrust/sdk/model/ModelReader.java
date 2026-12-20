package ai.prokrust.sdk.model;

import ai.prokrust.api.v1alpha1.Resource;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonObject;
import com.google.gson.Strictness;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;

/** Resolve a selector using its enclosing connection type. Never silently drop fields on replacement. */
final class ModelReader {
    private ModelReader() {}

    private static final JsonDeserializer<TableSpec.Source> SOURCE = (json, type, context) -> {
        var source = json.getAsJsonObject();
        TableSpec.Source.ConnectionRef ref = context.deserialize(
                source.get("connectionRef"), TableSpec.Source.ConnectionRef.class);
        var selector = source.getAsJsonObject("selector");
        SelectorConfig config = context.deserialize(selector.get("config"), SelectorConfig.forConnection(ref.kind()));
        return new TableSpec.Source(ref,
                new ConnectorSelector(selector.get("schemaVersion").getAsString(), config));
    };

    private static final Gson GSON = new GsonBuilder().setStrictness(Strictness.STRICT)
            .registerTypeAdapter(TableSpec.Source.class, SOURCE).create();

    static <T> T read(Resource resource, Class<T> type) throws IOException {
        if (!resource.hasSpec()) throw new IOException("Missing resource spec");
        try {
            var json = GSON.fromJson(JsonFormat.printer().print(resource.getSpec()), JsonObject.class);
            var model = GSON.fromJson(json, type);
            if (!json.equals(GSON.toJsonTree(model))) {
                throw new IOException("Cannot represent all fields in " + type.getSimpleName());
            }
            return model;
        } catch (RuntimeException e) {
            // Gson record exceptions may include user-supplied constructor arguments.
            throw new IOException("Invalid resource spec for " + type.getSimpleName());
        }
    }
}
