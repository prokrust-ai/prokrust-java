import ai.prokrust.sdk.model.*;
import ai.prokrust.sdk.model.TableSpec.Column;
import com.google.gson.Gson;
import com.google.gson.JsonParser;
import java.nio.file.Files;
import java.nio.file.Path;

/** Compile and exercise a downstream application with only the packaged JAR and runtime dependencies. */
public final class PackagedExamples {
    public static void main(String[] args) throws Exception {
        var gson = new Gson();
        var expected = JsonParser.parseString(Files.readString(Path.of("src/test/resources/synthetic.json")))
                .getAsJsonObject();
        var ref = new TableSpec.Source.ConnectionRef("sources.prokrust.ai/v1beta1", "SyntheticConnection", "fixture");
        var source = new TableSpec.Source(ref, PrepareInputs.events("v1"));
        var table = PrepareInputs.table(source, "reading", "value",
                Column.PhysicalType.FLOAT64, Column.SemanticType.NUMERICAL, false);
        if (!expected.get("events").equals(gson.toJsonTree(table))
                || !expected.get("event-graph").equals(gson.toJsonTree(PrepareInputs.graph()))
                || !expected.get("event-data").equals(gson.toJsonTree(PrepareInputs.preparation()))) {
            throw new AssertionError("Typed inputs differ from the Synthetic tutorial");
        }
        var training = Workflow.trainingSpec();
        var prediction = Workflow.predictionSpec();
        if (!training.graphSnapshotSource().name().equals(prediction.graphSnapshotSource().name())
                || !training.seed().equals("42") || !training.model().fanout().equals(java.util.List.of(2))
                || !"TrainingRun".equals(gson.toJsonTree(prediction.modelSource()).getAsJsonObject().get("kind").getAsString())) {
            throw new AssertionError("Typed training or prediction configuration differs from the tutorial");
        }
    }
}
