package dev.whitewater;

import com.fasterxml.jackson.databind.JsonNode;
import dev.whitewater.internal.Transport;
import dev.whitewater.internal.Wire;
import dev.whitewater.model.AppendResult;
import dev.whitewater.model.ServerFeedback;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * A session-bound Writer: the {@code session_epoch} and per-record
 * {@code request_id} identities stay inside the handle, so appending is
 * {@code writer.append(key, payload)} — no epoch plumbing, no request-ID
 * bookkeeping.
 *
 * <pre>{@code
 * var writer = client.writer("orders.ingest");            // session binds on first append
 * writer.append("order-1", "{\"total\":42}");              // UTF-8 convenience
 * writer.append("order-2".getBytes(), binaryPayload);      // raw bytes when you have them
 * writer.append(new Writer.Record(requestId, "order-3", json)); // pinned request_id
 * }</pre>
 *
 * <p>Retry an ambiguous append by repeating the same call after
 * {@link WhitewaterException.AmbiguousResult}/{@link WhitewaterException.Unavailable};
 * the record's request identity is stable inside the handle only when you
 * supply it — use {@link Record#Record(UUID, byte[], byte[])} to pin one.
 * On {@link WhitewaterException.StaleSession} the session was fenced
 * (another client opened the Writer); call {@link #reopen()} to bind a
 * fresh epoch.
 */
public final class Writer {

    /** One record: request identity, key, payload, optional event time and Metadata. */
    public record Record(
            UUID requestId,
            byte[] key,
            byte[] payload,
            Long eventTimeNs,
            Map<String, byte[]> metadata) {

        /** Auto-identified record with the current ingest clock as event time. */
        public Record(byte[] key, byte[] payload) {
            this(null, key, payload, null, null);
        }

        /** Explicit request identity for retryable writes. */
        public Record(UUID requestId, byte[] key, byte[] payload) {
            this(requestId, key, payload, null, null);
        }

        /** UTF-8 convenience — the common text key/JSON-payload case. */
        public Record(String key, String payload) {
            this(null, key, payload);
        }

        /** UTF-8 convenience with explicit request identity. */
        public Record(UUID requestId, String key, String payload) {
            this(requestId, key.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    payload.getBytes(java.nio.charset.StandardCharsets.UTF_8), null, null);
        }
    }

    /** Batch result: per-record results plus server batching guidance. */
    public record BatchResult(List<AppendResult> results, ServerFeedback feedback) {}

    private final Transport transport;
    private final Executor executor;
    private final String writer;
    private volatile long sessionEpoch;
    private volatile boolean sessionOpen;
    private volatile java.net.URI pinnedEndpoint;
    private boolean compression;
    private boolean binaryAppends;

    Writer(Transport transport, Executor executor, String writer) {
        this.transport = transport;
        this.executor = executor;
        this.writer = Objects.requireNonNull(writer);
    }

    /**
     * Bind the session now — the eager fail-fast path behind
     * {@code WriterBuilder.open()}. Unforced, the session binds lazily on
     * the first append, so an idle handle holds no fencing epoch.
     */
    synchronized void ensureOpen() {
        if (!sessionOpen) {
            reopen();
        }
    }

    /**
     * Reopen the session after {@link WhitewaterException.StaleSession}:
     * issues a fresh fencing epoch and rebinds the handle.
     */
    public synchronized void reopen() {
        var body = Transport.json().createObjectNode();
        body.put("request_id", UUID.randomUUID().toString());
        var commands = body.putArray("commands");
        commands.addObject()
                .put("command", "open_writer_session")
                .put("writer", writer);
        java.net.URI target = transport.nextEndpoint();
        JsonNode epoch = transport.postOn(target, "/v1/admin/commands", body)
                .path("results").path(0).path("data").path("session_epoch");
        this.pinnedEndpoint = target;
        if (!epoch.isNumber()) {
            throw new IllegalStateException(
                    "open_writer_session returned no session_epoch for " + writer);
        }
        this.sessionEpoch = epoch.asLong();
        this.sessionOpen = true;
    }

    public String writer() {
        return writer;
    }

    Executor executor() {
        return executor;
    }

    Transport transport() {
        return transport;
    }

    /** The session's fencing epoch. */
    public long sessionEpoch() {
        return sessionEpoch;
    }

    /** Enable wire compression on subsequent appends. */
    public Writer useCompression() {
        this.compression = true;
        return this;
    }

    /** Opt into binary FSA1 append frames on appendBatch. */
    public Writer binaryAppends() {
        this.binaryAppends = true;
        return this;
    }

    /** Append one record; request identity and event time auto-generate. */
    public AppendResult append(byte[] key, byte[] payload) {
        return append(new Record(key, payload));
    }

    /** {@link #append(byte[], byte[])} for UTF-8 text keys/payloads. */
    public AppendResult append(String key, String payload) {
        return append(new Record(key, payload));
    }

    /** Append one record with explicit request identity (retry-safe). */
    public AppendResult append(Record record) {
        String feed = transport.schemaRegistry().feedForWriter(writer);
        if (feed != null) {
            transport.schemaRegistry().validateResourceWrite(feed, record.key(), record.payload());
        }
        ensureOpen();
        UUID requestId = record.requestId() == null ? UUID.randomUUID() : record.requestId();
        var body = Wire.appendRequest(requestId, writer, sessionEpoch,
                record.key(), record.payload(), record.eventTimeNs(), record.metadata());
        if (compression) {
            body.put("use_compression", true);
        }
        return Wire.appendResult(transport.post("/v1/writers/append", body));
    }

    /** Append a batch under one request; per-record results + batching guidance. */
    public BatchResult appendBatch(List<Record> records) {
        String feed = transport.schemaRegistry().feedForWriter(writer);
        if (feed != null) {
            transport.schemaRegistry().validateResourceBatch(feed, records);
        }
        ensureOpen();
        if (binaryAppends) {
            byte[] page = Wire.encodeAppendPage(writer, sessionEpoch, compression, records);
            java.net.URI target = transport.nextEndpoint();
            try {
                return Wire.decodeBatchResult(transport.postBinaryFrames(target, "/v1/writers/append-batch", page));
            } catch (WhitewaterException.Unavailable e) {
                java.net.URI fallback = transport.nextEndpoint();
                this.pinnedEndpoint = fallback;
                return Wire.decodeBatchResult(transport.postBinaryFrames(fallback, "/v1/writers/append-batch", page));
            }
        }
        var array = Transport.json().createArrayNode();
        for (Record record : records) {
            UUID requestId = record.requestId() == null ? UUID.randomUUID() : record.requestId();
            var node = Wire.appendRequest(requestId, writer, sessionEpoch,
                    record.key(), record.payload(), record.eventTimeNs(), record.metadata());
            if (compression) {
                node.put("use_compression", true);
            }
            array.add(node);
        }
        var body = Transport.json().createObjectNode();
        body.set("records", array);
        JsonNode response = transport.post("/v1/writers/append-batch", body);
        List<AppendResult> results = new java.util.ArrayList<>(response.path("results").size());
        response.path("results").forEach(node -> results.add(Wire.appendResult(node)));
        return new BatchResult(List.copyOf(results), Wire.feedback(response.path("feedback")));
    }

    public CompletableFuture<AppendResult> appendAsync(byte[] key, byte[] payload) {
        return CompletableFuture.supplyAsync(() -> append(key, payload), executor);
    }
    public byte[] encodeBatch(List<Record> records) {
        String feed = transport.schemaRegistry().feedForWriter(writer);
        if (feed != null) {
            transport.schemaRegistry().validateResourceBatch(feed, records);
        }
        ensureOpen();
        return Wire.encodeAppendPage(writer, sessionEpoch, compression, records);
    }

    public BatchResult sendEncodedBatchOn(java.net.URI target, byte[] page) {
        try {
            return Wire.decodeBatchResult(transport.postBinaryFrames(target, "/v1/writers/append-batch", page));
        } catch (WhitewaterException.Unavailable e) {
            return Wire.decodeBatchResult(transport.postBinaryFrames(transport.nextEndpoint(), "/v1/writers/append-batch", page));
        }
    }

    public CompletableFuture<BatchResult> sendEncodedBatchOnAsync(java.net.URI target, byte[] page) {
        return transport.postBinaryFramesAsync(target, "/v1/writers/append-batch", page)
                .thenApply(Wire::decodeBatchResult);
    }

    public CompletableFuture<BatchResult> sendEncodedBatchAsync(byte[] page) {
        java.net.URI target = transport.nextEndpoint();
        return transport.postBinaryFramesAsync(target, "/v1/writers/append-batch", page)
                .thenApply(Wire::decodeBatchResult);
    }

    public CompletableFuture<BatchResult> appendBatchAsync(List<Record> records) {
        String feed = transport.schemaRegistry().feedForWriter(writer);
        if (feed != null) {
            transport.schemaRegistry().validateResourceBatch(feed, records);
        }
        ensureOpen();
        byte[] page = Wire.encodeAppendPage(writer, sessionEpoch, compression, records);
        java.net.URI target = transport.nextEndpoint();
        return transport.postBinaryFramesAsync(target, "/v1/writers/append-batch", page)
                .thenApply(Wire::decodeBatchResult);
    }
}
