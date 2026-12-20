package ai.prokrust.sdk;

import java.io.IOException;

/** Failure returned by the Connect endpoint. The code uses Connect's snake_case spelling. */
public final class RpcException extends IOException {
    private final int httpStatus;
    private final String code;

    RpcException(int status, String code, String message) {
        super(code + " (HTTP " + status + ")" + (message.isBlank() ? "" : " " + message));
        this.httpStatus = status;
        this.code = code;
    }

    public int httpStatus() { return httpStatus; }
    public String code() { return code; }
}
