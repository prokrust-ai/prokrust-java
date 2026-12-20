import ai.prokrust.sdk.ProkrustClient;
import java.net.URI;
import java.nio.file.Path;

public class Tables {
    public static void main(String[] args) throws Exception {
        try (var client = ProkrustClient.builder(
                URI.create(System.getenv("PROKRUST_URL")), System.getenv("PROKRUST_NAMESPACE"))
                .serviceAccountTokenFile(Path.of(System.getenv("PROKRUST_TOKEN_FILE")))
                .build()) {
            var pages = client.listTables(25);
            while (pages.hasNext()) {
                for (var table : pages.next().getResourcesList()) {
                    System.out.println(table.getName() + " " + table.getUid());
                }
            }
        }
    }
}
