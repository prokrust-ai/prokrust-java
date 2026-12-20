package ai.prokrust.sdk;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

/** Pull one HTTP buffer batch at a time. No background reader or queue of decoded events. */
final class StreamBody implements HttpResponse.BodySubscriber<StreamBody>, AutoCloseable {
    private static final List<ByteBuffer> END = List.of();
    // At most one requested batch and one terminal signal can be outstanding.
    private final ArrayBlockingQueue<List<ByteBuffer>> batches = new ArrayBlockingQueue<>(2);
    private final CompletableFuture<StreamBody> ready = new CompletableFuture<>();
    private final long deadline;
    private Flow.Subscription subscription;
    private volatile Throwable failure;
    private volatile boolean closed;
    private Iterator<ByteBuffer> buffers = Collections.emptyIterator();
    private ByteBuffer current = ByteBuffer.allocate(0);

    StreamBody(long deadline) { this.deadline = deadline; }

    @Override
    public CompletableFuture<StreamBody> getBody() { return ready; }

    @Override
    public void onSubscribe(Flow.Subscription source) {
        subscription = source;
        ready.complete(this);
    }

    @Override
    public void onNext(List<ByteBuffer> data) {
        if (data.isEmpty()) subscription.request(1);
        else batches.offer(data);
    }

    @Override
    public void onError(Throwable error) {
        failure = error;
        ready.completeExceptionally(error);
        batches.offer(END);
    }

    @Override
    public void onComplete() { batches.offer(END); }

    @Override
    public void close() {
        closed = true;
        batches.offer(END);
        subscription.cancel();
    }

    private long remaining() throws IOException, InterruptedException {
        if (Thread.interrupted()) throw new InterruptedException();
        if (closed) throw new IOException("Stream closed");
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) throw new HttpTimeoutException("Stream deadline exceeded");
        return nanos;
    }

    private boolean available() throws IOException, InterruptedException {
        remaining();
        while (!current.hasRemaining()) {
            if (!buffers.hasNext()) {
                subscription.request(1);
                var batch = batches.poll(remaining(), TimeUnit.NANOSECONDS);
                if (batch == null) throw new HttpTimeoutException("Stream deadline exceeded");
                remaining();
                if (batch == END) {
                    if (failure != null) throw new IOException("HTTP stream failed", failure);
                    return false;
                }
                buffers = batch.iterator();
            }
            current = buffers.next();
        }
        return true;
    }

    byte[] readExactly(int count) throws IOException, InterruptedException {
        byte[] data = new byte[count];
        int offset = 0;
        while (offset < count) {
            if (!available()) throw new EOFException("Truncated Connect stream");
            int n = Math.min(current.remaining(), count - offset);
            current.get(data, offset, n);
            offset += n;
        }
        return data;
    }

    void requireEnd() throws IOException, InterruptedException {
        if (available()) throw new IOException("Data after Connect end frame");
    }

    byte[] errorBody() throws IOException, InterruptedException {
        var bytes = new ByteArrayOutputStream();
        while (available()) {
            int n = current.remaining();
            if (n > 64 * 1024 - bytes.size()) return new byte[0];
            bytes.writeBytes(readExactly(n));
        }
        return bytes.toByteArray();
    }
}
