package ai.prokrust.sdk;

import ai.prokrust.api.v1alpha1.*;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Server review bound to the client and kind that requested it. Inspect the immutable
 * response before deciding whether to submit an ordinary deletion or explicitly delete children.
 */
public final class DeletionReview {
    private static final Set<String> QUERY_CHILDREN = Set.of("Model", "TrainingStudy", "TrainingRun", "PredictionRun");
    private final Object owner;
    private final String kind;
    private final ReviewDeletionResponse response;
    private String requestId;

    DeletionReview(Object owner, String kind, ReviewDeletionResponse response) {
        this.owner = owner;
        this.kind = kind;
        this.response = response;
    }

    public String kind() { return kind; }
    public ReviewDeletionResponse response() { return response; }
    public Resource resource() { return response.getResource(); }

    // No user-supplied list or resource version can be substituted after review.
    synchronized DeleteResourceRequest cascade(Object client, String expectedKind, String id) {
        if (owner != client || !kind.equals(expectedKind)) {
            throw new IllegalArgumentException("Deletion review belongs to a different client or kind");
        }
        if (id == null || id.isBlank() || id.codePointCount(0, id.length()) < 8 || id.codePointCount(0, id.length()) > 64) {
            throw new IllegalArgumentException("Use a stable deletion request ID of 8 to 64 characters");
        }
        if (requestId != null && !id.equals(requestId)) {
            throw new IllegalArgumentException("Reuse the original request ID for this review");
        }
        var target = resource();
        if (response.getManaged() || !target.getDeletionTimestamp().isEmpty() || !response.getPermissionsKnown()) {
            throw new IllegalStateException("Target unavailable for reviewed deletion");
        }
        var request = DeleteResourceRequest.newBuilder().setNamespace(target.getNamespace())
                .setName(target.getName()).setUid(target.getUid()).setResourceVersion(target.getResourceVersion());
        if (kind.equals("PredictionQuery")) {
            // Ordinary query deletion is denied when the query has dependants.
            var review = response.getQueryCascade();
            if (response.hasStudyChildren() || !review.getAllowed() || !review.getPermissionsKnown()
                    || review.getBlockersCount() != 0) {
                throw new IllegalStateException("Query cascade is blocked or unreviewed");
            }
            var children = review.getChildrenList();
            validate(children, QUERY_CHILDREN, 512);
            request.setQueryCascade(QueryCascadeRequest.newBuilder().setRequestId(id).addAllChildren(children));
        } else if (kind.equals("TrainingStudy")) {
            var review = response.getStudyChildren();
            if (response.hasQueryCascade() || !response.getAllowed() || !review.getAllowed()
                    || !review.getPermissionsKnown()) {
                throw new IllegalStateException("Study child deletion is blocked or unreviewed");
            }
            var children = review.getChildrenList();
            validate(children, Set.of("TrainingRun"), 16);
            request.setStudyChildren(StudyChildDeletionRequest.newBuilder().setRequestId(id).addAllChildren(children));
        } else {
            throw new IllegalArgumentException("This resource kind does not support cascading deletion");
        }
        requestId = id;
        return request.build();
    }

    private static void validate(List<ResourceReference> children, Set<String> kinds, int max) {
        if (children.isEmpty() || children.size() > max) throw new IllegalStateException("Invalid child count");
        var identities = new HashSet<String>();
        var uids = new HashSet<String>();
        for (var child : children) {
            if (!kinds.contains(child.getKind()) || child.getName().isBlank() || child.getUid().isBlank()
                    || !identities.add(child.getKind() + "/" + child.getName()) || !uids.add(child.getUid())) {
                throw new IllegalStateException("Invalid or duplicate child identity in deletion review");
            }
        }
    }
}
