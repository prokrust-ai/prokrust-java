import ai.prokrust.api.v1alpha1.ResourceReference;
import ai.prokrust.sdk.ProkrustClient;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;

/** Read-only review for an exact Kubernetes kind, name and UID. No deletion is requested. */
public final class ReviewDeletion {
    private static void show(String label, List<ResourceReference> entries) {
        for (var item : entries) {
            System.out.printf("%s %s/%s UID=%s%n", label, item.getKind(), item.getName(), item.getUid());
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) throw new IllegalArgumentException("Usage: ReviewDeletion KIND NAME UID");
        try (var client = ProkrustClient.builder(URI.create(System.getenv("PROKRUST_URL")),
                System.getenv("PROKRUST_NAMESPACE"))
                .serviceAccountTokenFile(Path.of(System.getenv("PROKRUST_TOKEN_FILE"))).build()) {
            var review = client.reviewDeletion(args[0], args[1], args[2]);
            var target = review.resource();
            var result = review.response();
            System.out.printf("%s %s/%s UID=%s version=%s%n", review.kind(), target.getNamespace(),
                    target.getName(), target.getUid(), target.getResourceVersion());
            System.out.printf("Ordinary deletion allowed=%s permissionsKnown=%s managed=%s %s%n",
                    result.getAllowed(), result.getPermissionsKnown(), result.getManaged(), result.getReason());
            System.out.println("Finalizers " + result.getFinalizersList());
            System.out.println("Retention " + result.getRetentionNotice());
            show("Dependant", result.getDependantsList());
            if (result.hasQueryCascade()) {
                var query = result.getQueryCascade();
                System.out.printf("Query cascade allowed=%s permissionsKnown=%s active=%d %s%n",
                        query.getAllowed(), query.getPermissionsKnown(), query.getActiveCount(), query.getReason());
                show("Child", query.getChildrenList());
                show("Blocker", query.getBlockersList());
            }
            if (result.hasStudyChildren()) {
                var study = result.getStudyChildren();
                System.out.printf("Study child removal allowed=%s permissionsKnown=%s active=%d %s%n",
                        study.getAllowed(), study.getPermissionsKnown(), study.getActiveCount(), study.getReason());
                show("Child", study.getChildrenList());
            }
        }
    }
}
