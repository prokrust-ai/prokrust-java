import ai.prokrust.api.v1alpha1.Resource;
import ai.prokrust.sdk.ProkrustClient;
import com.google.protobuf.util.JsonFormat;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;

/** Creates two runs in a prepared Synthetic workspace and reads five predictions. */
public final class Workflow {
    private static final String RESOURCES = """
        {"requests":{"cpu":"250m","memory":"512Mi","ephemeral-storage":"512Mi"},
         "limits":{"cpu":"500m","memory":"2Gi","ephemeral-storage":"2Gi"}}
        """;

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

            var training = client.createTrainingRun("event-model", ProkrustClient.parseSpec("""
                {
                  "queryRef":{"name":"predict-reading"},
                  "graphSnapshotSource":{"kind":"SnapshotPreparation","name":"event-data"},
                  "split":{"type":"HashRatio","train":0.7,"validation":0.15,"test":0.15},
                  "model":{"family":"HeteroCountTimeV2","hiddenDimension":4,"layers":1,
                           "fanout":[2],"temporalStrategy":"Last","validationMetric":"Mae",
                           "dropout":0,"learningRate":0.01,"batchSize":16,"maxEpochs":2,
                           "earlyStoppingPatience":1},
                  "seed":"42","evaluationMode":"Full","cpuWorkers":1,"resources":%s
                }
                """.formatted(RESOURCES)));
            System.out.printf("TrainingRun %s %s%n", training.getName(), training.getUid());
            var report = client.getTrainingRunReport(client.waitForTrainingRun(training, limit));
            System.out.println("Training report " + report.getReportDigest());

            var prediction = client.createPredictionRun("event-scores", ProkrustClient.parseSpec("""
                {
                  "modelSource":{"kind":"TrainingRun","name":"event-model"},
                  "graphSnapshotSource":{"kind":"SnapshotPreparation","name":"event-data"},
                  "population":"AllEligible","output":{"format":"Parquet","partitionCount":1},
                  "resources":%s
                }
                """.formatted(RESOURCES)));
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
