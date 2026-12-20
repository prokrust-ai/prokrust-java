import ai.prokrust.api.v1alpha1.Resource;
import ai.prokrust.sdk.ProkrustClient;
import ai.prokrust.sdk.model.*;
import ai.prokrust.sdk.model.TrainingRunSpec.Model;
import com.google.protobuf.util.JsonFormat;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Creates two runs in a prepared Synthetic workspace and reads five predictions. */
public final class Workflow {
    private static final ResourceRequirements RESOURCES = ResourceRequirements.builder()
            .requests(Map.of("cpu", "250m", "memory", "512Mi", "ephemeral-storage", "512Mi"))
            .limits(Map.of("cpu", "500m", "memory", "2Gi", "ephemeral-storage", "2Gi"))
            .build();

    static TrainingRunSpec trainingSpec() {
        var input = TrainingRunSpec.GraphSnapshotSource.builder()
                .kind(TrainingRunSpec.GraphSnapshotSource.Kind.SNAPSHOT_PREPARATION).name("event-data").build();
        var split = TrainingRunSpec.Split.builder().type(TrainingRunSpec.Split.Type.HASH_RATIO)
                .train(0.7).validation(0.15).test(0.15).build();
        var model = Model.builder().family(Model.Family.HETERO_COUNT_TIME_V2)
                .hiddenDimension(4).layers(1).fanout(List.of(2))
                .temporalStrategy(Model.TemporalStrategy.LAST).validationMetric(Model.ValidationMetric.MAE)
                .dropout(0).learningRate(0.01).batchSize(16).maxEpochs(2).earlyStoppingPatience(1).build();
        return TrainingRunSpec.builder().queryRef(new TrainingRunSpec.QueryRef("predict-reading"))
                .graphSnapshotSource(input).split(split).model(model).seed("42")
                .evaluationMode(TrainingRunSpec.EvaluationMode.FULL).cpuWorkers(1).resources(RESOURCES).build();
    }

    static PredictionRunSpec predictionSpec() {
        var model = PredictionRunSpec.ModelSource.builder()
                .kind(PredictionRunSpec.ModelSource.Kind.TRAINING_RUN).name("event-model").build();
        var input = PredictionRunSpec.GraphSnapshotSource.builder()
                .kind(PredictionRunSpec.GraphSnapshotSource.Kind.SNAPSHOT_PREPARATION).name("event-data").build();
        var output = PredictionRunSpec.Output.builder()
                .format(PredictionRunSpec.Output.Format.PARQUET).partitionCount(1).build();
        return PredictionRunSpec.builder().modelSource(model).graphSnapshotSource(input)
                .population(PredictionRunSpec.Population.ALL_ELIGIBLE).output(output).resources(RESOURCES).build();
    }

    private static void ready(Resource resource) {
        var fields = resource.getStatus().getFieldsMap();
        if (!resource.getDeletionTimestamp().isEmpty() || resource.getGeneration() <= 0
                || !fields.containsKey("observedGeneration") || !fields.containsKey("phase")
                || fields.get("observedGeneration").getNumberValue() != resource.getGeneration()
                || !fields.get("phase").getStringValue().equals("Ready")) {
            throw new IllegalStateException(resource.getName() + " must be Ready for its current generation");
        }
    }

    public static void main(String[] args) throws Exception {
        var origin = URI.create(System.getenv("PROKRUST_URL"));
        var namespace = System.getenv("PROKRUST_NAMESPACE");
        var tokenFile = Path.of(System.getenv("PROKRUST_TOKEN_FILE"));
        var limit = Duration.ofMinutes(30);

        try (var client = ProkrustClient.builder(origin, namespace).serviceAccountTokenFile(tokenFile).build()) {
            ready(client.getPredictionQuery("predict-reading"));
            ready(client.getSnapshotPreparation("event-data"));

            var training = client.createTrainingRun("event-model", trainingSpec());
            System.out.printf("TrainingRun %s %s%n", training.getName(), training.getUid());
            var report = client.getTrainingRunReport(client.waitForTrainingRun(training, limit));
            System.out.println("Training report " + report.getReportDigest());

            var prediction = client.createPredictionRun("event-scores", predictionSpec());
            System.out.printf("PredictionRun %s %s%n", prediction.getName(), prediction.getUid());
            var result = client.waitForPredictionRun(prediction, limit);
            var files = client.listPredictionRunFiles(result, 0, 1);
            if (files.getFilesCount() == 0) throw new IllegalStateException("No result file was published");
            var page = client.previewPredictionRun(result, files.getManifestDigest(),
                    files.getFiles(0).getIndex(), 0, 5);
            System.out.println(JsonFormat.printer().print(page));
        }
    }
}
