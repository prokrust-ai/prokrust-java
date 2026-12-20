import ai.prokrust.api.v1alpha1.WatchEventType;
import ai.prokrust.sdk.ProkrustClient;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;

/** Watch one prediction, read a short log tail, then save its first verified output. */
public final class WatchPrediction {
    public static void main(String[] args) throws Exception {
        boolean showLogs = args.length == 3 && args[2].equals("--logs");
        if (args.length != 2 && !showLogs) throw new IllegalArgumentException("Usage: WatchPrediction RUN NEW_FILE [--logs]");
        try (var client = ProkrustClient.builder(URI.create(System.getenv("PROKRUST_URL")),
                System.getenv("PROKRUST_NAMESPACE"))
                .serviceAccountTokenFile(Path.of(System.getenv("PROKRUST_TOKEN_FILE"))).build()) {
            var run = client.getPredictionRun(args[0]);
            boolean succeeded = false;
            try (var watch = client.watchPredictionRun(run, Duration.ofMinutes(15))) {
                for (var event = watch.next(); event != null; event = watch.next()) {
                    var current = event.getResource();
                    if (event.getType() == WatchEventType.WATCH_EVENT_TYPE_DELETED
                            || !current.getDeletionTimestamp().isEmpty()) {
                        throw new IllegalStateException("Prediction run deleted");
                    }
                    var status = current.getStatus().getFieldsMap();
                    var observed = status.get("observedGeneration");
                    var phase = status.get("phase");
                    if (observed == null || current.getGeneration() <= 0
                            || observed.getNumberValue() != current.getGeneration() || phase == null) continue;
                    System.out.println(current.getName() + " " + phase.getStringValue());
                    if (phase.getStringValue().equals("Succeeded")) {
                        succeeded = true;
                        break; // Stop this watch locally. The run itself is unaffected.
                    }
                    if (phase.getStringValue().equals("Failed") || phase.getStringValue().equals("Cancelled")) {
                        throw new IllegalStateException("Prediction run did not succeed");
                    }
                }
            }
            if (!succeeded) throw new IllegalStateException("Watch ended before success");

            if (showLogs) {
                var targets = client.listPredictionRunLogTargets(run);
                if (targets.getTargetsCount() > 0) {
                    try (var logs = client.streamPredictionRunLogs(run, targets.getTargets(0), 10, false,
                            Duration.ofMinutes(1))) {
                        for (var line = logs.next(); line != null; line = logs.next()) {
                            System.out.println(line.getLine());
                        }
                    }
                }
            }
            var files = client.listPredictionRunFiles(run, 0, 1);
            if (files.getFilesCount() == 0) throw new IllegalStateException("No published files");
            byte[] verified = client.downloadPredictionRunFile(run, files.getManifestDigest(),
                    files.getFiles(0), Duration.ofMinutes(5));
            Files.write(Path.of(args[1]), verified, StandardOpenOption.CREATE_NEW);
        }
    }
}
