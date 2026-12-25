package dev.whitewater;

import com.fasterxml.jackson.databind.JsonNode;
import dev.whitewater.internal.Transport;
import dev.whitewater.internal.Wire;
import dev.whitewater.admin.Commands;
import dev.whitewater.model.ControlExecution;
import dev.whitewater.model.FeedRecord;
import dev.whitewater.model.ReaderStart;

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.function.Consumer;

/**
 * Entry point for a Whitewater Riverbed: logical resource management (WCL + typed commands), Writer,
 * Reader, and Subscription member clients. Any request may reach any
 * configured Node — routing is a server implementation detail.
 *
 * <pre>{@code
 * var client = WhitewaterClient.builder()
 *         .endpoints(URI.create("http://localhost:7071"))
 *         .apiKey(System.getenv("WHITEWATER_API_KEY"))
 *         .build();
 * var orders = client.createDomain("shop");
 * var writer = orders.feed("orders").writer("checkout");   // shop.checkout
 * var result = writer.append("order-1", "{\"total\":42}");
 * }</pre>
 */
public final class WhitewaterClient implements AutoCloseable {

    public static final String SPEC_VERSION = "1.0.0";
    public static final int PROTOCOL_MAJOR = 1;

    private static final int SUBSCRIBE_CAPACITY = Reader.DEFAULT_MAX_PAGE_SIZE;

    private final Transport transport;
    private final Executor executor;

    private WhitewaterClient(Transport transport, Executor executor) {
        this.transport = transport;
        this.executor = executor;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Execute a WCL script synchronously. Identical {@code requestId}
     * retries return the original committed execution.
     */
    public ControlExecution wcl(String script) {
        return wcl(script, UUID.randomUUID());
    }

    /** Execute a WCL script under an explicit request identity. */
    public ControlExecution wcl(String script, UUID requestId) {
        var body = Transport.json().createObjectNode();
        body.put("script", script);
        if (requestId != null) {
            body.put("request_id", requestId.toString());
        }
        return Wire.controlExecution(transport.post("/v1/admin/wcl", body));
    }

    /**
     * Execute typed control commands synchronously — the same JSON shape the
     * Control Plane accepts over {@code POST /v1/admin/commands}, e.g.
     * {@code Map.of("command", "show", "kind", "domains")}.
     */
    public ControlExecution commands(List<Map<String, Object>> commands) {
        return commands(commands, UUID.randomUUID());
    }

    /** Execute typed commands under an explicit request identity. */
    public ControlExecution commands(List<Map<String, Object>> commands, UUID requestId) {
        var body = Transport.json().createObjectNode();
        if (requestId != null) {
            body.put("request_id", requestId.toString());
        }
        body.set("commands", Transport.json().valueToTree(commands));
        return Wire.controlExecution(transport.post("/v1/admin/commands", body));
    }

    /**
     * Execute a typed {@link dev.whitewater.admin.Commands} batch — the
     * fluent, validated form of {@link #commands(List)}:
     * <pre>{@code
     * client.commands(Commands.of()
     *         .createDomain("orders")
     *         .createFeed("orders.events")
     *         .defineIndex("orders.events.by-key", "orders.events",
     *                 List.of(Extractor.recordKey())));
     * }</pre>
     */
    public ControlExecution commands(dev.whitewater.admin.Commands commands) {
        return commands(commands, UUID.randomUUID());
    }

    /** Execute a typed command batch under an explicit request identity. */
    public ControlExecution commands(dev.whitewater.admin.Commands commands, UUID requestId) {
        var body = Transport.json().createObjectNode();
        if (requestId != null) {
            body.put("request_id", requestId.toString());
        }
        var array = body.putArray("commands");
        commands.build().forEach(array::add);
        return Wire.controlExecution(transport.post("/v1/admin/commands", body));
    }

    public CompletableFuture<ControlExecution> wclAsync(String script) {
        return CompletableFuture.supplyAsync(() -> wcl(script), executor);
    }

    /** Liveness of the contacted Node. */
    public boolean healthy() {
        JsonNode health = transport.get("/health");
        return "ok".equals(health.path("status").asText());
    }

    /** The contacted Node's full {@code /health} view — protocol level + limits. */
    public dev.whitewater.model.Health health() {
        return Wire.health(transport.get("/health"));
    }

    /**
     * Verify the contacted Node speaks a compatible protocol major and
     * return its advertised transport limits. Throws
     * {@link WhitewaterException.IncompatibleServer} when the major
     * differs — a silent mismatch is a misrouted deployment, not a
     * healthy Node.
     */
    public dev.whitewater.model.Health checkCompatible() {
        var health = health();
        if (health.protocol() != null && health.protocol().major() != PROTOCOL_MAJOR) {
            throw new WhitewaterException.IncompatibleServer(0, "protocol.incompatible",
                    "server speaks protocol major " + health.protocol().major()
                            + "; this SDK speaks " + PROTOCOL_MAJOR);
        }
        return health;
    }

    // ---- Resource management -------------------------------------------------
    // Typed convenience over {@link #wcl}: each method builds one WCL statement
    // and executes it. Names are validated before interpolation, so a bad value
    // fails locally rather than reaching the Control Plane.

    /**
     * {@code CREATE DOMAIN <name>} — returns the {@link Domain} handle,
     * the only front door to Feeds, Writers, Readers, Subscriptions,
     * StateStores, Indexes, and Pipes:
     * <pre>{@code
     * var pipes = client.createDomain("pipes");
     * pipes.createFeed("orders");          // CREATE FEED pipes.orders
     * }</pre>
     */
    public Domain createDomain(String name) {
        wcl("CREATE DOMAIN " + dotted(name));
        return domain(name);
    }

    /** {@code CREATE FEED <dotted.name>} */
    ControlExecution createFeed(String name) {
        return wcl("CREATE FEED " + dotted(name));
    }

    /** {@code SET SCHEMA ON DOMAIN <name>} — the Domain's inherited default. */
    public ControlExecution setDomainSchema(String domain, dev.whitewater.model.FeedSchema schema) {
        return commands(Commands.of().setDomainSchema(domain, schema));
    }

    /** {@code SET SCHEMA ON FEED <feed>} — overrides the named sides. */
    ControlExecution setFeedSchema(String feed, dev.whitewater.model.FeedSchema schema) {
        return commands(Commands.of().setFeedSchema(feed, schema));
    }

    /** {@code DROP SCHEMA ON DOMAIN <name>} — clears the declared default. */
    public ControlExecution clearDomainSchema(String domain) {
        return commands(Commands.of().clearDomainSchema(domain));
    }

    /** {@code DROP SCHEMA ON FEED <feed>} — reverts to Domain inheritance. */
    ControlExecution clearFeedSchema(String feed) {
        return commands(Commands.of().clearFeedSchema(feed));
    }

    /** {@code CREATE WRITER <name> TO <feed>} */
    ControlExecution createWriter(String name, String feed) {
        String rName = resource(name);
        String fName = dotted(feed);
        transport.schemaRegistry().registerWriterFeed(rName, fName);
        return wcl("CREATE WRITER " + rName + " TO " + fName);
    }

    /** {@code CREATE READER <name> FROM <feed>} — starts at BEGINNING. */
    ControlExecution createReader(String name, String feed) {
        return createReader(name, feed, ReaderStart.beginning());
    }

    /** {@code CREATE READER <name> FROM <feed> START AT <start>} */
    ControlExecution createReader(String name, String feed, ReaderStart start) {
        return wcl("CREATE READER " + resource(name) + " FROM " + dotted(feed)
                + " START AT " + start.wcl());
    }

    /** {@code CREATE SUBSCRIPTION <name> FROM <feed>} — starts at BEGINNING. */
    ControlExecution createSubscription(String name, String feed) {
        return createSubscription(name, feed, ReaderStart.beginning());
    }

    /** {@code CREATE SUBSCRIPTION <name> FROM <feed> START AT <start>} */
    ControlExecution createSubscription(String name, String feed, ReaderStart start) {
        return wcl("CREATE SUBSCRIPTION " + resource(name) + " FROM " + dotted(feed)
                + " START AT " + start.wcl());
    }

    /** {@code CREATE ROLE <name>} */
    public ControlExecution createRole(String name) {
        return wcl("CREATE ROLE " + resource(name));
    }

    /** {@code OPEN WRITER SESSION <name>}; the returned epoch feeds {@link #writer}. */
    ControlExecution openWriterSession(String writer) {
        return wcl("OPEN WRITER SESSION " + resource(writer));
    }

    /** {@code SEEK READER <name> TO <start>} — repositions a durable Reader. */
    ControlExecution seekReader(String reader, ReaderStart start) {
        return wcl("SEEK READER " + resource(reader) + " TO " + start.wcl());
    }

    /** {@code DESCRIBE DOMAIN|FEED <name>} */
    public ControlExecution describeDomain(String name) {
        return describe("DOMAIN", name, true);
    }

    ControlExecution describeFeed(String name) {
        return describe("FEED", name, true);
    }

    ControlExecution describeWriter(String name) {
        return describe("WRITER", name, false);
    }

    ControlExecution describeReader(String name) {
        return describe("READER", name, false);
    }

    ControlExecution describeSubscription(String name) {
        return describe("SUBSCRIPTION", name, false);
    }

    public ControlExecution describeRole(String name) {
        return describe("ROLE", name, false);
    }

    /** {@code RENAME <kind> <current> TO <new>} — feed/domain names must be dotted. */
    public ControlExecution renameDomain(String current, String renamed) {
        return rename("DOMAIN", current, renamed, true);
    }

    ControlExecution renameFeed(String current, String renamed) {
        return rename("FEED", current, renamed, true);
    }

    ControlExecution renameWriter(String current, String renamed) {
        return rename("WRITER", current, renamed, false);
    }

    ControlExecution renameReader(String current, String renamed) {
        return rename("READER", current, renamed, false);
    }

    ControlExecution renameSubscription(String current, String renamed) {
        return rename("SUBSCRIPTION", current, renamed, false);
    }

    public ControlExecution renameRole(String current, String renamed) {
        return rename("ROLE", current, renamed, false);
    }

    /** {@code DROP <kind> <name>} */
    public ControlExecution dropDomain(String name) {
        return drop("DOMAIN", name, true);
    }

    ControlExecution dropFeed(String name) {
        return drop("FEED", name, true);
    }

    ControlExecution dropWriter(String name) {
        return drop("WRITER", name, false);
    }

    ControlExecution dropReader(String name) {
        return drop("READER", name, false);
    }

    ControlExecution dropSubscription(String name) {
        return drop("SUBSCRIPTION", name, false);
    }

    public ControlExecution dropRole(String name) {
        return drop("ROLE", name, false);
    }

    /** {@code SHOW <kind>} — returns the execution; rows live in {@code results[0].data}. */
    public ControlExecution listDomains() {
        return show("DOMAINS");
    }

    ControlExecution listFeeds() {
        return show("FEEDS");
    }

    ControlExecution listWriters() {
        return show("WRITERS");
    }

    ControlExecution listReaders() {
        return show("READERS");
    }

    ControlExecution listSubscriptions() {
        return show("SUBSCRIPTIONS");
    }

    public ControlExecution listRoles() {
        return show("ROLES");
    }

    public ControlExecution listGrants() {
        return show("GRANTS");
    }

    ControlExecution listPipes() {
        return show("PIPES");
    }

    ControlExecution listIndexes() {
        return show("INDEXES");
    }

    ControlExecution listStateStores() {
        return show("STATESTORES");
    }

    private ControlExecution show(String kind) {
        return wcl("SHOW " + kind);
    }

    private ControlExecution describe(String kind, String name, boolean dottedName) {
        return wcl("DESCRIBE " + kind + " " + name(kind, name, dottedName));
    }

    private ControlExecution rename(String kind, String current, String renamed, boolean dottedName) {
        return wcl("RENAME " + kind + " " + name(kind, current, dottedName)
                + " TO " + name(kind, renamed, dottedName));
    }

    private ControlExecution drop(String kind, String name, boolean dottedName) {
        return wcl("DROP " + kind + " " + name(kind, name, dottedName));
    }

    private String name(String kind, String value, boolean dottedName) {
        return dottedName ? dotted(value) : resource(value);
    }

    /** Lowercase dotted names: {@code ^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$}, ≤512 bytes. */
    static String dottedName(String name) {
        return dotted(name);
    }

    private static String dotted(String name) {
        Objects.requireNonNull(name, "name is required");
        if (name.length() > 512 || name.startsWith(".") || name.endsWith(".")
                || !name.matches("[a-z][a-z0-9]*(\\.[a-z][a-z0-9]*)*")) {
            throw new IllegalArgumentException("invalid dotted name: " + name);
        }
        return name;
    }

    /** Every resource kind validates against the same dotted grammar. */
    private static String resource(String name) {
        return dotted(name);
    }

    Transport transport() {
        return transport;
    }

    Executor executor() {
        return executor;
    }

    /** Ad-hoc Feed operations: committed reads, temporary fetches, appends. */
    FeedClient feeds() {
        return new FeedClient(transport, executor);
    }

    /**
     * A typed facade over Feed {@code name} — the immutable temporal
     * history on the Nodes. The default binding takes String keys and
     * UTF-8 {@code String} payloads — getBytes lives in the
     * SDK, so plain JSON flows un-schema-backed; the overloads bind
     * {@link dev.whitewater.model.Codec}s so the SDK serializes
     * keys/payloads for you in both directions:
     * <pre>{@code
     * Feed<String, Order> orders = domain.feed("orders.events", Order.class);
     * orders.writer("orders.ingest").append("order-1", order);   // encoded
     * try (var reader = orders.reader("orders.audit", 64)) {
     *     Order o = reader.fetch().records().get(0).value();      // decoded
     * }
     * }</pre>
     */
    Feed<String, String> feed(String name) {
        return Feed.bound(this, name,
                dev.whitewater.model.Codecs.utf8(), dev.whitewater.model.Codecs.utf8());
    }

    /**
     * {@link #feed(String)} with String keys and payloads of
     * {@code valueType} — {@code String}, {@code byte[]},
     * {@link com.fasterxml.jackson.databind.JsonNode}, or any
     * Jackson-mapped class.
     */
    <V> Feed<String, V> feed(String name, Class<V> valueType) {
        return feed(name, dev.whitewater.model.Codecs.forClass(valueType));
    }

    /** {@link #feed(String)} with String keys and a typed payload Codec. */
    <V> Feed<String, V> feed(String name, dev.whitewater.model.Codec<V> valueCodec) {
        return Feed.bound(this, name, dev.whitewater.model.Codecs.utf8(), valueCodec);
    }

    /** {@link #feed(String, Class)} with a typed key class too. */
    <K, V> Feed<K, V> feed(String name, Class<K> keyType, Class<V> valueType) {
        return feed(
                name,
                dev.whitewater.model.Codecs.forClass(keyType),
                dev.whitewater.model.Codecs.forClass(valueType));
    }

    /** {@link #feed(String)} with explicit key and payload Codecs. */
    <K, V> Feed<K, V> feed(
            String name, dev.whitewater.model.Codec<K> keyCodec, dev.whitewater.model.Codec<V> valueCodec) {
        return Feed.bound(this, name, keyCodec, valueCodec);
    }

    // ---- Domains ---------------------------------------------------------------
    // A Domain is the administrative namespace owning every Feed it
    // prefixes (shop owns shop.orders). The strongly-typed entry point:
    //
    //   Domain shop = client.domain("shop");
    //   var reader = shop.createReader("orders")
    //           .readerId("fulfillment")
    //           .readerStartPoint(ReaderStart.Beginning)
    //           .open();

    /**
     * A lazy {@link Domain} handle — no I/O until a catalog accessor
     * ({@link Domain#feeds()}, {@link Domain#describe()}, …) is called;
     * {@link Domain#feed(String)} name composition stays free.
     */
    public Domain domain(String name) {
        return new Domain(this, name);
    }

    /**
     * {@link #domain(String)} that materializes immediately — verifies
     * the Domain exists now and caches its catalog view.
     */
    public Domain getDomain(String name) {
        return domain(name).refresh();
    }

    /**
     * Fluent declaration + session-open of a durable named Reader on
     * {@code feed} inside {@code domain} — see {@link ReaderBuilder}.
     * The feed must live under the Domain's prefix.
     */
    <K, V> ReaderBuilder<K, V> createReader(Domain domain, Feed<K, V> feed) {
        requireOwnedFeed(domain, feed.name());
        return new ReaderBuilder<>(this, feed);
    }

    /** {@link #createReader(Domain, Feed)} by relative Feed name. */
    ReaderBuilder<String, String> createReader(Domain domain, String feed) {
        return createReader(domain, domain.feed(feed));
    }

    /**
     * Fluent declaration + session-open of a durable named Writer on
     * {@code feed} inside {@code domain} — see {@link WriterBuilder}.
     */
    <K, V> WriterBuilder<K, V> createWriter(Domain domain, Feed<K, V> feed) {
        requireOwnedFeed(domain, feed.name());
        return new WriterBuilder<>(this, feed);
    }

    /** {@link #createWriter(Domain, Feed)} by relative Feed name. */
    WriterBuilder<String, String> createWriter(Domain domain, String feed) {
        return createWriter(domain, domain.feed(feed));
    }

    private static void requireOwnedFeed(Domain domain, String feed) {
        Objects.requireNonNull(domain, "domain is required");
        Objects.requireNonNull(feed, "feed is required");
        if (!feed.startsWith(domain.name() + ".")) {
            throw new IllegalArgumentException(
                    "feed '" + feed + "' is outside Domain '" + domain.name() + "'");
        }
    }

    /**
     * A session-bound Writer: returns a handle owning the fencing epoch
     * and request identities — the epoch binds lazily on the first
     * append, so an idle handle holds no epoch.
     * {@code writer.append(key, payload)} needs no plumbing. This is the
     * surface applications should use.
     */
    Writer writer(String name) {
        return new Writer(transport, executor, name);
    }

    /**
     * A Writer session facade under an explicit {@code sessionEpoch}
     * (from {@code OPEN WRITER SESSION <name>}). Prefer {@link
     * #writer(String)}; this form is for callers managing session state
     * themselves.
     */
    WriterSessionClient writerSession(String writer, long sessionEpoch) {
        return new WriterSessionClient(transport, executor, writer, sessionEpoch);
    }

    /**
     * A Writer session facade under an explicit epoch.
     * @deprecated use {@link #writer(String)} (session-bound) or
     * {@link #writerSession(String, long)} (explicit epoch).
     */
    @Deprecated
    WriterSessionClient writer(String writer, long sessionEpoch) {
        return writerSession(writer, sessionEpoch);
    }

    /** A named-Reader session facade under an explicit epoch. */
    ReaderSessionClient readerSession(String reader) {
        return new ReaderSessionClient(transport, executor, reader);
    }

    /**
     * A session-bound named Reader: opens the session internally and
     * tracks the delivered Cursor for {@link Reader#ack()}.
     */
    @SuppressWarnings("resource")
    Reader reader(String name, int capacity) {
        return new Reader(transport, executor, name).open(capacity);
    }

    /**
     * A named-Reader session facade under an explicit epoch.
     * @deprecated use {@link #reader(String, int)} (session-bound) or
     * {@link #readerSession(String)} (explicit epoch).
     */
    @Deprecated
    ReaderSessionClient reader(String reader) {
        return readerSession(reader);
    }

    /** A cooperating member of a named Subscription (raw epoch plumbing). */
    SubscriptionMemberClient subscriptionMember(String subscription) {
        return new SubscriptionMemberClient(transport, subscription);
    }

    /**
     * A session-bound Subscription member: joins internally and owns
     * the member identity, fencing epoch, and lease plumbing —
     * {@code member.claim() → fetch → ack → release} with no epoch
     * threading. The surface application workers should use.
     */
    Member member(String subscription) {
        return new Member(transport, subscription).join();
    }

    /** A session-bound member under an explicit identity (crash-recovery). */
    Member member(String subscription, java.util.UUID memberId) {
        return new Member(transport, subscription).join(memberId);
    }

    // ---- Subscription / Index / Node surfaces ------------------------------------

    /**
     * Reposition a Subscription's shared frontier — an operator action,
     * refused while any member work lease is active. {@code position}
     * is {@code beginning}, {@code now}, {@code timestamp}, or
     * {@code cursor}; {@code timestampNs} is required for timestamp
     * seeks and {@code cursor} (an opaque record Cursor) for cursor
     * seeks, which resolve only on a single-range source.
     */
    dev.whitewater.model.SeekResult seekSubscription(
            String subscription,
            String position,
            Long timestampNs,
            dev.whitewater.model.Cursor cursor) {
        return seekSubscription(subscription, position, timestampNs, cursor, UUID.randomUUID());
    }

    /** {@link #seekSubscription} under an explicit request identity — replays idempotently. */
    dev.whitewater.model.SeekResult seekSubscription(
            String subscription,
            String position,
            Long timestampNs,
            dev.whitewater.model.Cursor cursor,
            UUID requestId) {
        var body = Transport.json().createObjectNode();
        body.put("subscription", subscription);
        body.put("request_id", requestId.toString());
        body.put("position", position);
        if (timestampNs != null) {
            body.put("timestamp_ns", Long.toString(timestampNs));
        }
        if (cursor != null) {
            body.put("cursor", cursor.value());
        }
        return Wire.seekResult(transport.post("/v1/subscriptions/seek", body));
    }

    /** A Subscription's authoritative member state — epochs and live leases. */
    dev.whitewater.model.MemberState subscriptionMemberState(String subscription) {
        String path = "/v1/subscriptions/members/state?subscription="
                + java.net.URLEncoder.encode(subscription, java.nio.charset.StandardCharsets.UTF_8);
        return Wire.memberState(transport.get(path));
    }

    /**
     * Read an activated Index generation. {@code predicate} is
     * {@link dev.whitewater.model.IndexPredicate#exact},
     * {@code #prefix}, or {@code #range}; {@code strict} bounded-waits
     * ({@code waitMs}) for the serving Node's applied frontier to cover
     * the committed target rather than answering stale.
     */
    dev.whitewater.model.IndexPage queryIndex(
            String index,
            dev.whitewater.model.IndexPredicate predicate,
            Integer limit,
            boolean strict,
            Long waitMs) {
        var body = Transport.json().createObjectNode();
        body.put("index", dottedName(index));
        predicate.flattenInto(body);
        if (limit != null) {
            body.put("limit", limit);
        }
        body.put("strict", strict);
        if (waitMs != null) {
            body.put("wait_ms", waitMs);
        }
        return Wire.indexPage(transport.post("/v1/indexes/query", body));
    }

    /** {@link #queryIndex} with defaults. */
    dev.whitewater.model.IndexPage queryIndex(
            String index, dev.whitewater.model.IndexPredicate predicate) {
        return queryIndex(index, predicate, null, false, null);
    }

    /** The contacted Node's self-reported runtime metrics. */
    public JsonNode nodeMetrics() {
        return transport.get("/v1/node/metrics");
    }

    /** The cluster membership view the contacted Node advertises. */
    public JsonNode clusterMembers() {
        return transport.get("/v1/cluster/members");
    }

    /** Demand telemetry for hot keys on {@code feed}. */
    public JsonNode demandHotKeys(String feed) {
        String path = "/v1/admin/demand/hot-keys?feed="
                + java.net.URLEncoder.encode(dottedName(feed), java.nio.charset.StandardCharsets.UTF_8);
        return transport.get(path);
    }

    /** Demand telemetry for Pipes / Subscriptions / Readers / Indexes / Feeds. */
    public JsonNode demand(String surface) {
        return transport.get("/v1/admin/demand/" + surface);
    }

    /**
     * Bind a declared Pipe for lifecycle operations: {@code describe}
     * reports the live catalog row while {@code pause}/{@code resume}/
     * {@code drop} drive the same typed commands WCL lowers to.
     */
    Pipe pipe(String name) {
        return Pipe.bind(this, name);
    }

    /** {@code SHOW PIPES} decoded as {@link dev.whitewater.model.PipeInfo} rows. */
    java.util.List<dev.whitewater.model.PipeInfo> pipes() {
        return Pipe.list(this);
    }

    /** {@code GET /v1/admin/demand/feeds} — per-Feed counters plus the per-Domain rollup. */
    public dev.whitewater.model.DemandReport demandFeeds() {
        return demandReport("feeds", "feed");
    }

    /** {@code GET /v1/admin/demand/readers} — per-Reader counters plus rollup. */
    public dev.whitewater.model.DemandReport demandReaders() {
        return demandReport("readers", "reader");
    }

    /** {@code GET /v1/admin/demand/subscriptions} — per-Subscription counters plus rollup. */
    public dev.whitewater.model.DemandReport demandSubscriptions() {
        return demandReport("subscriptions", "subscription");
    }

    /** {@code GET /v1/admin/demand/indexes} — per-Index counters plus rollup. */
    public dev.whitewater.model.DemandReport demandIndexes() {
        return demandReport("indexes", "index");
    }

    /** {@code GET /v1/admin/demand/pipes} — per-Pipe counters plus rollup. */
    public dev.whitewater.model.DemandReport demandPipes() {
        return demandReport("pipes", "pipe");
    }

    /** {@code GET /v1/admin/demand/hot-keys} — dominant-Key evidence across live ranges. */
    public java.util.List<dev.whitewater.model.HotKey> hotKeys() {
        var body = transport.get("/v1/admin/demand/hot-keys");
        var rows = body == null ? null : body.get("hot_keys");
        var keys = new java.util.ArrayList<dev.whitewater.model.HotKey>();
        if (rows != null && rows.isArray()) {
            rows.forEach(row -> keys.add(new dev.whitewater.model.HotKey(row)));
        }
        return keys;
    }

    private dev.whitewater.model.DemandReport demandReport(String surface, String nameField) {
        var body = demand(surface);
        var rowsNode = body == null ? null : body.get(surface);
        var rows = new java.util.ArrayList<dev.whitewater.model.DemandRow>();
        if (rowsNode != null && rowsNode.isArray()) {
            rowsNode.forEach(row -> {
                var name = row.path(nameField).asText("");
                var domain = row.path("domain");
                rows.add(new dev.whitewater.model.DemandRow(
                        name,
                        domain.isTextual() ? domain.asText() : null,
                        row));
            });
        }
        return new dev.whitewater.model.DemandReport(
                rows, body == null ? null : body.get("domains"));
    }

    /** A Subscription's committed-progress view (for operators). */
    JsonNode subscriptionProgress(String name) {
        String path = "/v1/admin/subscriptions/progress?name="
                + java.net.URLEncoder.encode(name, java.nio.charset.StandardCharsets.UTF_8);
        return transport.get(path);
    }

    /**
     * Subscribe durably to a Feed: ensures a Reader named {@code reader}
     * exists (creating it at {@code start} when missing), opens a session,
     * and invokes {@code onRecords} per fetched page on a background thread,
     * acknowledging after each batch.
     *
     * <p>The returned {@link Subscription} keeps the JVM running until
     * {@link Subscription#close()} — the loop retries transient failures,
     * and reports terminal errors (for example {@link
     * WhitewaterException.StaleSession} when another client opens the same
     * Reader) through {@code onError}.
     *
     * <pre>{@code
     * try (var sub = client.subscribe("hr-view", "hr.employees",
     *         ReaderStart.beginning(), this::handle, Throwable::printStackTrace)) {
     *     Thread.sleep(Duration.ofDays(1));     // or just keep working
     * }
     * }</pre>
     */
    Subscription subscribe(
            String reader,
            String feed,
            ReaderStart start,
            Consumer<List<FeedRecord>> onRecords,
            Consumer<WhitewaterException> onError) {
        return subscribe(reader, feed, start, SUBSCRIBE_CAPACITY, onRecords, onError);
    }

    /** {@link #subscribe} with an explicit page capacity. */
    Subscription subscribe(
            String reader,
            String feed,
            ReaderStart start,
            int capacity,
            Consumer<List<FeedRecord>> onRecords,
            Consumer<WhitewaterException> onError) {
        Objects.requireNonNull(onRecords, "onRecords");
        var subscription = new Subscription(
                this, reader, feed, start, capacity, onRecords, onError);
        subscription.start();
        return subscription;
    }

    Subscription subscribe(
            String reader,
            String feed,
            ReaderStart start,
            Consumer<List<FeedRecord>> onRecords) {
        return subscribe(reader, feed, start, onRecords, null);
    }

    /**
     * A typed facade over the node-side StateStore {@code name} — rows
     * live on the Nodes (RF3 + Fjall); this client holds no state. The
     * default binding takes String keys and UTF-8 {@code String}
     * payloads — plain JSON flows with no codec ceremony;
     * {@code stateStore(name, byte[].class)} opts into raw binary. The
     * overloads bind {@link dev.whitewater.model.Codec}s so the SDK
     * serializes keys/payloads for you:
     * <pre>{@code
     * StateStore<String, User> users =
     *         domain.stateStore("users", User.class);       // just the class
     * users.put("user-1", user);
     * User back = users.get("user-1").payload();   // no getBytes anywhere
     * }</pre>
     */
    StateStore<String, String> stateStore(String name) {
        return StateStore.defaults(transport, name);
    }

    /**
     * {@link #stateStore(String)} with String keys and payloads of
     * {@code payloadType} — {@code String}, {@code byte[]},
     * {@link com.fasterxml.jackson.databind.JsonNode}, or any
     * Jackson-mapped class.
     */
    <V> StateStore<String, V> stateStore(String name, Class<V> payloadType) {
        return stateStore(name, dev.whitewater.model.Codecs.forClass(payloadType));
    }

    /** {@link #stateStore(String)} with String keys and a typed payload Codec. */
    <V> StateStore<String, V> stateStore(String name, dev.whitewater.model.Codec<V> payloadCodec) {
        return StateStore.bound(transport, name, dev.whitewater.model.Codecs.utf8(), payloadCodec);
    }

    /** {@link #stateStore(String, Class)} with a typed key class too. */
    <K, V> StateStore<K, V> stateStore(String name, Class<K> keyType, Class<V> payloadType) {
        return stateStore(
                name,
                dev.whitewater.model.Codecs.forSimpleKeyClass(keyType),
                dev.whitewater.model.Codecs.forClass(payloadType));
    }

    /** {@link #stateStore(String)} with explicit key and payload Codecs. */
    <K, V> StateStore<K, V> stateStore(
            String name, dev.whitewater.model.Codec<K> keyCodec, dev.whitewater.model.Codec<V> payloadCodec) {
        return StateStore.bound(transport, name, keyCodec, payloadCodec);
    }

    /** Collection-level StateStore operations: declare, drop. */
    StateStoresClient stateStores() {
        return new StateStoresClient(transport);
    }

    public dev.whitewater.schema.SchemaRegistry schemas() {
        return transport.schemaRegistry();
    }

    public dev.whitewater.schema.SchemaEntry updateSchema(
            String resource, String definition,
            dev.whitewater.schema.SchemaTarget target, dev.whitewater.schema.SchemaType type) {
        return transport.schemaRegistry().updateSchema(resource, definition, target, type, null);
    }

    public dev.whitewater.schema.SchemaEntry updateSchema(
            String resource, String definition,
            dev.whitewater.schema.SchemaTarget target, dev.whitewater.schema.SchemaType type,
            dev.whitewater.schema.SchemaCompatibility compatibility) {
        return transport.schemaRegistry().updateSchema(resource, definition, target, type, compatibility);
    }

    public dev.whitewater.schema.SchemaEntry updateSchema(
            ScopedRef resource, String definition,
            dev.whitewater.schema.SchemaTarget target, dev.whitewater.schema.SchemaType type) {
        Objects.requireNonNull(resource, "resource is required");
        return updateSchema(resource.resolve(null), definition, target, type);
    }

    public java.util.Optional<dev.whitewater.schema.SchemaEntry> getSchema(
            String resource, dev.whitewater.schema.SchemaTarget target) {
        return transport.schemaRegistry().getSchema(resource, target);
    }

    public java.util.Optional<dev.whitewater.schema.SchemaEntry> getSchema(
            ScopedRef resource, dev.whitewater.schema.SchemaTarget target) {
        Objects.requireNonNull(resource, "resource is required");
        return getSchema(resource.resolve(null), target);
    }

    public List<dev.whitewater.schema.SchemaEntry> listSchemas() {
        return transport.schemaRegistry().listSchemas();
    }

    public dev.whitewater.schema.SchemaCompatibilityResult checkSchemaCompatibility(
            String resource, String definition,
            dev.whitewater.schema.SchemaTarget target, dev.whitewater.schema.SchemaType type) {
        return transport.schemaRegistry().checkCompatibility(resource, definition, target, type);
    }

    public dev.whitewater.schema.SchemaEntry updateSchemaCompatibility(
            String resource, dev.whitewater.schema.SchemaTarget target,
            dev.whitewater.schema.SchemaCompatibility compatibility) {
        return transport.schemaRegistry().updateCompatibility(resource, target, compatibility);
    }

    public dev.whitewater.schema.SchemaEntry linkSchema(
            String sourceResource,
            dev.whitewater.schema.SchemaTarget sourceTarget,
            String linkedResource,
            dev.whitewater.schema.SchemaTarget linkedTarget) {
        return transport.schemaRegistry().linkSchema(sourceResource, sourceTarget, linkedResource, linkedTarget);
    }

    public dev.whitewater.schema.SchemaEntry unlinkSchema(
            String sourceResource,
            dev.whitewater.schema.SchemaTarget sourceTarget,
            String linkedResource,
            dev.whitewater.schema.SchemaTarget linkedTarget) {
        return transport.schemaRegistry().unlinkSchema(sourceResource, sourceTarget, linkedResource, linkedTarget);
    }

    public dev.whitewater.schema.SchemaEntry replicateSchemaTo(
            WhitewaterClient targetClient,
            String sourceCluster,
            String resource,
            dev.whitewater.schema.SchemaTarget target) {
        Objects.requireNonNull(targetClient, "targetClient is required");
        var entry = getSchema(resource, target)
                .orElseThrow(() -> new WhitewaterException.Refused(
                        404, "schema.not_found", "Schema not found for " + target.registryKey(resource)));
        return targetClient.schemas().replicateEntry(entry, sourceCluster);
    }

    public boolean removeSchema(String resource, dev.whitewater.schema.SchemaTarget target) {
        return transport.schemaRegistry().removeSchema(resource, target);
    }

    public void refreshSchemas() {
        transport.schemaRegistry().refreshCache();
    }

    @Override
    public void close() {
        // java.net.http.HttpClient needs no explicit shutdown.
    }

    public static final class Builder {
        private List<URI> endpoints = List.of();
        private String apiKey;
        private Duration timeout = Duration.ofSeconds(10);
        private Executor executor = ForkJoinPool.commonPool();
        private String tlsCaPem;

        public Builder endpoints(URI... endpoints) {
            this.endpoints = Arrays.asList(endpoints);
            return this;
        }

        public Builder endpoints(List<URI> endpoints) {
            this.endpoints = endpoints;
            return this;
        }

        public Builder apiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        public Builder connectTimeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public Builder executor(Executor executor) {
            this.executor = executor;
            return this;
        }

        /** Trust additional PEM-encoded CA certificate(s) for HTTPS endpoints. */
        public Builder tlsCaPem(String pem) {
            if (pem == null || pem.isBlank()) {
                throw new IllegalArgumentException("tlsCaPem must not be blank");
            }
            this.tlsCaPem = pem;
            return this;
        }

        /** Load PEM-encoded CA certificate(s) from disk for HTTPS endpoints. */
        public Builder tlsCaCertPath(java.nio.file.Path path) {
            Objects.requireNonNull(path, "path is required");
            try {
                return tlsCaPem(java.nio.file.Files.readString(path, java.nio.charset.StandardCharsets.UTF_8));
            } catch (java.io.IOException e) {
                throw new IllegalArgumentException("failed to read TLS CA cert " + path + ": " + e.getMessage(), e);
            }
        }

        public WhitewaterClient build() {
            Objects.requireNonNull(apiKey, "apiKey is required");
            return new WhitewaterClient(new Transport(endpoints, apiKey, timeout, tlsCaPem), executor);
        }
    }
}
