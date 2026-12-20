package ai.prokrust.sdk.model;

/** A typed selector and the schema version advertised by the provider. */
public record ConnectorSelector(String schemaVersion, SelectorConfig config) {
    public ConnectorSelector {
        Checks.present(config, "selector config");
        Checks.require(config.schemaVersion().equals(schemaVersion), "selector schema version");
    }

    /** Reject a selector for a different provider before issuing a request. */
    public void requireType(String apiVersion, String kind) {
        Checks.require(config.apiVersion().equals(apiVersion) && config.connectionKind().equals(kind),
                "selector connection type");
    }
}
