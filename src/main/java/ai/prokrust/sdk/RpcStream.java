package ai.prokrust.sdk;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.Strictness;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

/**
 * Single-reader Connect stream. Use try-with-resources. Another thread may close a blocked read.
 * A clean end requires an end frame followed by HTTP EOF. Early close cancels the local call.
 */
public final class RpcStream<T extends Message> implements AutoCloseable {
    @FunctionalInterface
    interface Validator<T> {
        void check(T value) throws IOException;
    }

    private static final Gson JSON = new GsonBuilder().setStrictness(Strictness.STRICT).create();
    private final StreamBody body;
    private final Consumer<StreamBody> release;
    private final T prototype;
    private final Validator<T> validator;
    private final String bearer;
    private boolean ended;

    RpcStream(StreamBody body, Consumer<StreamBody> release, T prototype, Validator<T> validator, String bearer) {
        this.body = body;
        this.release = release;
        this.prototype = prototype;
        this.validator = validator;
        this.bearer = bearer;
    }

    /** Read the next message on demand. Returns null only after a successful end. */
    public T next() throws IOException, InterruptedException {
        if (ended) return null;
        try {
            var header = ByteBuffer.wrap(body.readExactly(5));
            int flags = header.get() & 255;
            int size = header.getInt();
            if (flags != 0 && flags != 2) throw new IOException("Unsupported Connect frame flags");
            if (size <= 0 || size > 4 * 1024 * 1024) throw new IOException("Invalid Connect frame size");
            var text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body.readExactly(size))).toString();
            var object = JSON.fromJson(text, JsonObject.class);
            if (object == null) throw new IOException("Missing Connect frame object");
            if (flags == 2) {
                checkEnd(object);
                body.requireEnd();
                validator.check(null);
                ended = true;
                close();
                return null;
            }
            var builder = prototype.newBuilderForType();
            JsonFormat.parser().ignoringUnknownFields().merge(text, builder);
            @SuppressWarnings("unchecked")
            var value = (T) builder.build();
            validator.check(value);
            return value;
        } catch (JsonParseException | InvalidProtocolBufferException e) {
            close();
            throw new IOException("Malformed Connect stream message");
        } catch (IOException | InterruptedException | RuntimeException e) {
            close();
            throw e;
        }
    }

    private void checkEnd(JsonObject object) throws IOException {
        if (object.has("error")) throw ConnectTransport.rpcError(200, object.get("error").toString(), bearer);
        if (!object.has("metadata")) return;
        var metadata = object.get("metadata");
        if (!metadata.isJsonObject()) throw new IOException("Invalid Connect trailing metadata");
        for (var values : metadata.getAsJsonObject().asMap().values()) {
            if (!values.isJsonArray()) throw new IOException("Invalid Connect metadata values");
            for (var value : values.getAsJsonArray()) {
                if (!value.isJsonPrimitive() || !value.getAsJsonPrimitive().isString()) {
                    throw new IOException("Invalid Connect metadata value");
                }
            }
        }
    }

    /** Release the HTTP subscription. No server-side resource or job is cancelled. */
    @Override
    public void close() { release.accept(body); }
}
