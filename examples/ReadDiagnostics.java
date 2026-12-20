import ai.prokrust.sdk.ProkrustClient;
import java.net.URI;
import java.nio.file.Path;
import java.util.Set;

/** Read one TrainingRun summary and a bounded event sample without printing event contents or cursors. */
public final class ReadDiagnostics {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Usage: ReadDiagnostics TRAINING_RUN");
        try (var client = ProkrustClient.builder(URI.create(System.getenv("PROKRUST_URL")),
                System.getenv("PROKRUST_NAMESPACE"))
                .serviceAccountTokenFile(Path.of(System.getenv("PROKRUST_TOKEN_FILE"))).build()) {
            var run = client.getTrainingRun(args[0]);
            var summary = client.getTrainingDiagnosticsSummary(client.diagnosticScope("TrainingRun", run, ""));
            System.out.printf("Run %s UID=%s diagnostics=%s metrics=%d%n", run.getName(), run.getUid(),
                    summary.getAvailability(), summary.getDescriptorsCount());
            if (summary.getAttemptUid().isEmpty()
                    || !Set.of("Live", "Partial", "Sealed").contains(summary.getAvailability())) return;

            var selected = client.diagnosticScope("TrainingRun", run, summary.getAttemptUid());
            var page = client.getTrainingDiagnosticEvents(selected, 20, "");
            if (page.getResync()) {
                System.out.println("Discard this sample and start again from a fresh summary.");
                return;
            }
            System.out.printf("Recent events=%d revision=%s%n",
                    page.getEventsCount(), Long.toUnsignedString(page.getRevision()));
        }
    }
}
