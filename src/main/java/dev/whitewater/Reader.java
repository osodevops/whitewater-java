package dev.whitewater;

import dev.whitewater.internal.Transport;
import dev.whitewater.internal.Wire;
import dev.whitewater.model.Cursor;
import dev.whitewater.model.ReaderPage;
import dev.whitewater.model.ReaderSession;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * A session-bound named Reader: the session epoch and current delivered
 * Cursor stay inside the handle. {@link #fetch} returns a bounded page;
 * {@link #ack} commits the page's delivered Cursor durably.
 *
 * <pre>{@code
 * try (var reader = domain.reader("audit", 64)) {   // orders.audit
 *     for (var page = reader.fetch(); !page.records().isEmpty(); page = reader.fetch()) {
 *         handle(page.records());
 *         reader.ack();                // commits the page's frontier
 *     }
 * }
 * }</pre>
 *
 * <p>{@link #fetchAndAck} folds the previous page's ack into the next
 * fetch — one round trip per page instead of two. The session stays on
 * the Node that opened it (pacing state is Node-local); if that Node
 * becomes unreachable the call fails over with the identical request,
 * which the Riverbed replays rather than redelivering past it.
 *
 * <p>Delivery is at-least-once: a replay between delivered and
 * acknowledged re-delivers the overlap. Reopening the named Reader
 * resumes at the last acknowledged position.
 */
public final class Reader implements AutoCloseable {

    /**
     * Default records per page for consumers, subscriptions and Reader
     * builders. Each page costs a durable progress commit, so small pages
     * cap throughput; smaller pages only narrow replay after a crash.
     */
    public static final int DEFAULT_MAX_PAGE_SIZE = 1000;

    private final Transport transport;
    private final Executor executor;
    private final String reader;
    private volatile ReaderSession session;
    private volatile ReaderPage lastPage;
    private volatile Cursor acknowledged;
    private volatile java.net.URI pinned;
    private volatile boolean closed;

    Reader(Transport transport, Executor executor, String reader) {
        this.transport = transport;
        this.executor = executor;
        this.reader = Objects.requireNonNull(reader);
    }

    /** Open the session with the bounded fetch page size. */
    Reader open(int maxPageSize) {
        var body = Transport.json().createObjectNode();
        body.put("request_id", UUID.randomUUID().toString());
        body.put("reader", reader);
        body.put("capacity", maxPageSize);
        this.pinned = transport.nextEndpoint();
        this.session = Wire.readerSession(call(target -> transport.postOn(target, "/v1/readers/open", body)));
        this.acknowledged = session.acknowledgedCursor();
        return this;
    }

    /** Run {@code request} on the pinned Node; on an unreachable Node, re-pin and retry once. */
    private <T> T call(java.util.function.Function<java.net.URI, T> request) {
        try {
            return request.apply(pinned);
        } catch (WhitewaterException.Unavailable e) {
            if (e.status() != 0 || transport.endpoints().size() < 2) {
                throw e;
            }
            java.net.URI previous = pinned;
            java.net.URI next = transport.nextEndpoint();
            if (next.equals(previous)) {
                next = transport.nextEndpoint();
            }
            this.pinned = next;
            return request.apply(next);
        }
    }

    /** The Node this session's calls go to. */
    public java.net.URI endpoint() {
        return pinned;
    }

    public String reader() {
        return reader;
    }

    Executor executor() {
        return executor;
    }

    /** The session's fencing epoch. */
    public long sessionEpoch() {
        return session == null ? -1 : session.sessionEpoch();
    }

    /** The Cursor the last {@link #ack} (or piggybacked ack) durably committed, or null. */
    public Cursor acknowledgedCursor() {
        return acknowledged;
    }

    /** Fetch up to {@code limit} committed records after the frontier. */
    public ReaderPage fetch(Integer limit) {
        ensureOpen();
        return fetchInner(limit, null);
    }

    /**
     * Acknowledge the previous page's delivered Cursor (when it is not yet
     * acknowledged) and fetch the next page — one round trip. Call it only
     * once the previous page is fully processed; the first call simply
     * fetches.
     */
    public ReaderPage fetchAndAck(Integer limit) {
        ensureOpen();
        ReaderPage previous = lastPage;
        Cursor pending = previous == null ? null : previous.deliveredCursor();
        boolean needsAck = pending != null && !pending.equals(acknowledged);
        return fetchInner(limit, needsAck ? pending : null);
    }

    /** {@link #fetchAndAck(Integer)} with the session's configured capacity. */
    public ReaderPage fetchAndAck() {
        return fetchAndAck(null);
    }

    private ReaderPage fetchInner(Integer limit, Cursor ackCursor) {
        var body = Transport.json().createObjectNode();
        body.put("request_id", UUID.randomUUID().toString());
        body.put("reader", reader);
        body.put("session_epoch", session.sessionEpoch());
        if (limit != null) {
            body.put("limit", limit);
        }
        if (ackCursor != null) {
            body.put("ack_cursor", ackCursor.value());
        }
        var reply = call(target -> transport.postFramesOn(target, "/v1/readers/fetch", body));
        ReaderPage page;
        if (reply.frames()) {
            var decoded = Wire.decodeFramePage(reply.body());
            ReaderPage previous = lastPage;
            Cursor delivered = decoded.nextCursor() != null ? decoded.nextCursor()
                    : previous == null ? null : previous.deliveredCursor();
            String ackHeader = reply.header("x-whitewater-acknowledged-cursor");
            page = new ReaderPage(
                    decoded.records(),
                    delivered,
                    ackHeader != null ? new Cursor(ackHeader) : ackCursor != null ? ackCursor : acknowledged,
                    parseInt(reply.header("x-whitewater-recommended-capacity")),
                    parseLong(reply.header("x-whitewater-retry-after-ms")));
        } else {
            page = Wire.readerPage(reply.json());
        }
        if (page.acknowledgedCursor() != null) {
            this.acknowledged = page.acknowledgedCursor();
        }
        this.lastPage = page;
        return page;
    }

    private static int parseInt(String value) {
        try {
            return value == null ? 0 : Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static long parseLong(String value) {
        try {
            return value == null ? 0L : Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    /** Fetch with the session's configured capacity. */
    public ReaderPage fetch() {
        return fetch(null);
    }

    /**
     * Durably commit the last fetched page's delivered Cursor. Call after
     * processing a page; anything unacknowledged may replay.
     */
    public ReaderSession ack() {
        ensureOpen();
        if (lastPage == null || lastPage.deliveredCursor() == null) {
            return session;
        }
        return ack(lastPage.deliveredCursor());
    }

    /** Durably commit an explicit Cursor. */
    public ReaderSession ack(Cursor cursor) {
        ensureOpen();
        var body = Transport.json().createObjectNode();
        body.put("request_id", UUID.randomUUID().toString());
        body.put("reader", reader);
        body.put("session_epoch", session.sessionEpoch());
        body.put("cursor", cursor.value());
        this.session = Wire.readerSession(call(target -> transport.postOn(target, "/v1/readers/ack", body)));
        this.acknowledged = session.acknowledgedCursor();
        return session;
    }

    /** Close the session; durable acknowledged progress survives. */
    @Override
    public void close() {
        if (closed || session == null) {
            return;
        }
        closed = true;
        var body = Transport.json().createObjectNode();
        body.put("request_id", UUID.randomUUID().toString());
        body.put("reader", reader);
        body.put("session_epoch", session.sessionEpoch());
        this.session = Wire.readerSession(call(target -> transport.postOn(target, "/v1/readers/close", body)));
    }

    private void ensureOpen() {
        if (session == null) {
            throw new IllegalStateException("Reader " + reader + " is not open");
        }
        if (closed) {
            throw new IllegalStateException("Reader " + reader + " is closed");
        }
    }

    public CompletableFuture<ReaderPage> fetchAsync(Integer limit) {
        return CompletableFuture.supplyAsync(() -> fetch(limit), executor);
    }
}
