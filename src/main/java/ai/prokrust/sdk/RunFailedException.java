package ai.prokrust.sdk;

import ai.prokrust.api.v1alpha1.Resource;
import java.io.IOException;

/** The run failed, was cancelled, or is being deleted. Inspect the resource for diagnostics. */
public final class RunFailedException extends IOException {
    private final Resource run;

    RunFailedException(Resource run, String phase) {
        super("Run " + run.getName() + " ended in phase " + phase);
        this.run = run;
    }

    public Resource run() { return run; }
}
