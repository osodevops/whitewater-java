package dev.whitewater;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.whitewater.internal.Transport;
import dev.whitewater.internal.Wire;
import dev.whitewater.model.Codec;
import dev.whitewater.model.Codecs;
import dev.whitewater.model.ControlExecution;
import dev.whitewater.model.IndexPredicate.IndexBound;
import dev.whitewater.model.AbstractStoreKeySet;
import dev.whitewater.model.MutationResult;
import dev.whitewater.model.StoreKeySet;
import dev.whitewater.model.StorePage;
import dev.whitewater.model.StoreRow;
import dev.whitewater.model.StoreRows;
import dev.whitewater.model.StoreSync;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * A typed facade over one node-side StateStore — the durable RF3 + Fjall
 * store on the Nodes is the only store; this object holds no rows.
 * Declare it with {@link dev.whitewater.model.StateStoreSpec}, then work
 * in your own types — the bound {@link Codec}s handle every byte
 * conversion:
 *
 * <pre>{@code
 * var spec = StateStoreSpec.named("accounts.employees")
 *         .addUniqueKey("passport").addNonUniqueKey("department");
 * client.stateStores().define(spec, null);
 *
 * StateStore<String, Employee> store =
 *         client.stateStore("accounts.employees", Codecs.json(Employee.class));
 *
 * store.put("user-1", new Employee("alice", "eng"),
 *         Map.of("passport", "P111", "department", "eng"));
 * var row = store.get("user-1");                       // StoreRow<String, Employee> | null
 * Employee alice = row.payload();                       // decoded — never getBytes
 * var eng = store.getBy("department", "eng");           // every match
 * store.iterate(r -> export(r));
 * }</pre>
 *
 * <p>{@link WhitewaterClient#stateStore(String)} binds String keys with
 * UTF-8 {@code String} payloads; pass a payload {@link Codec} (or key +
 * payload Codecs) for objects. Named-key values are typed —
 * {@link String}, whole {@link Number}s/{@link java.math.BigInteger},
 * {@link Boolean}, {@code byte[]}, or null; a {@link List} value carries
 * one typed value per posting component.
 */
public final class StateStore<K, V> implements ScopedRef {

    private static final java.util.concurrent.ConcurrentMap<String, String> DECLARED_DEFAULT_KEYS =
            new java.util.concurrent.ConcurrentHashMap<>();

    static void registerDefaultKey(String storeName, String defaultKey) {
        if (storeName != null && defaultKey != null && !defaultKey.isBlank()) {
            DECLARED_DEFAULT_KEYS.put(WhitewaterClient.dottedName(storeName), defaultKey);
        }
    }

    private final Transport transport;
    private final String name;
    private final Codec<K> keyCodec;
    private final Codec<V> payloadCodec;
    private final String defaultKey;

    private StateStore(
            Transport transport, String name, Codec<K> keyCodec, Codec<V> payloadCodec, String defaultKey) {
        this.transport = Objects.requireNonNull(transport);
        this.name = name;
        this.keyCodec = Codecs.requireSimpleKeyCodec(keyCodec);
        this.payloadCodec = Objects.requireNonNull(payloadCodec, "payloadCodec");
        this.defaultKey = defaultKey;
    }

    static <K, V> StateStore<K, V> bound(
            Transport transport, String name, Codec<K> keyCodec, Codec<V> payloadCodec) {
        if (dev.whitewater.schema.SchemaRegistry.isReservedStoreName(name)) {
            throw new IllegalArgumentException(
                    dev.whitewater.schema.SchemaRegistry.STORE_NAME
                            + " is an internal schema registry store; use updateSchema / getSchema / listSchemas");
        }
        String resolved = WhitewaterClient.dottedName(name);
        if (dev.whitewater.schema.SchemaRegistry.isReservedStoreName(resolved)) {
            throw new IllegalArgumentException(
                    dev.whitewater.schema.SchemaRegistry.STORE_NAME
                            + " is an internal schema registry store; use updateSchema / getSchema / listSchemas");
        }
        return new StateStore<>(transport, resolved, keyCodec, payloadCodec, DECLARED_DEFAULT_KEYS.get(resolved));
    }

    public String name() {
        return name;
    }

    /** A bound StateStore is always absolute — usable as a Pipe
     * endpoint from any Domain. */
    @Override
    public String resolve(Domain domain) {
        return name;
    }

    /** Rebind the same store under different Codecs — no wire call. */
    public <K2, V2> StateStore<K2, V2> view(Codec<K2> keyCodec, Codec<V2> payloadCodec) {
        return new StateStore<>(transport, name, keyCodec, payloadCodec, defaultKey);
    }

    /** Bind the default secondary-key name used by the single-String {@link #put(Object, Object, String)} overload. */
    public StateStore<K, V> withDefaultKey(String defaultKeyName) {
        Objects.requireNonNull(defaultKeyName, "defaultKeyName");
        if (defaultKeyName.isBlank()) {
            throw new IllegalArgumentException("defaultKeyName must not be blank");
        }
        return new StateStore<>(transport, name, keyCodec, payloadCodec, defaultKeyName);
    }

    /** Bind a typed {@link StoreKeySet} factory so lambda puts infer {@code KS}. */
    public <KS extends StoreKeySet> Keyed<K, V, KS> withKeySet(java.util.function.Supplier<KS> keySetFactory) {
        return new Keyed<>(this, Objects.requireNonNull(keySetFactory, "keySetFactory"));
    }

    /** {@link #withKeySet(java.util.function.Supplier)} using the no-arg constructor of {@code keySetClass}. */
    public <KS extends StoreKeySet> Keyed<K, V, KS> withKeySet(Class<KS> keySetClass) {
        Objects.requireNonNull(keySetClass, "keySetClass");
        return withKeySet(() -> {
            try {
                var ctor = keySetClass.getDeclaredConstructor();
                ctor.setAccessible(true);
                return ctor.newInstance();
            } catch (ReflectiveOperationException e) {
                throw new IllegalArgumentException(
                        "KeySet class " + keySetClass.getName() + " must have a no-arg constructor", e);
            }
        });
    }

    /** {@link #view(Codec, Codec)} by classes; {@code keyType} must be a simple key type. */
    public <K2, V2> StateStore<K2, V2> view(Class<K2> keyType, Class<V2> payloadType) {
        return view(Codecs.forSimpleKeyClass(keyType), Codecs.forClass(payloadType));
    }

    /** Rebind only the payload class while keeping the current simple key codec. */
    public <V2> StateStore<K, V2> viewPayload(Class<V2> payloadType) {
        return view(keyCodec, Codecs.forClass(payloadType));
    }

    /** Rebind only the payload codec while keeping the current simple key codec. */
    public <V2> StateStore<K, V2> viewPayload(Codec<V2> payloadCodec) {
        return view(keyCodec, payloadCodec);
    }

    /**
     * Insert or replace one row. {@code named} maps a declared named key
     * to a typed value (or a {@link List} for multi-component postings).
     * {@code mutationId} is the caller-owned idempotency identity —
     * reuse it on retries; {@link #put(Object, Object, Map)} generates
     * one per call.
     */
    public MutationResult put(K key, V value, Map<String, ?> named, UUID mutationId) {
        return put(key, value, named, mutationId, null);
    }

    /**
     * Insert or replace one row carrying optional record Metadata — the same
     * writer-supplied key/value bytes Feed records accept. A put replaces the
     * row wholesale: pass the metadata the row should keep, or null to write
     * the row without metadata.
     */
    public MutationResult put(
            K key, V value, Map<String, ?> named, UUID mutationId, Map<String, byte[]> metadata) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        byte[] keyBytes = keyCodec.encode(key);
        byte[] payloadBytes = payloadCodec.encode(value);
        transport.schemaRegistry().validateResourceWrite(name, keyBytes, payloadBytes);
        ObjectNode op = Transport.json().createObjectNode();
        op.put("kind", "put_row");
        op.put("key_base64", Wire.b64(keyBytes));
        op.put("payload_base64", Wire.b64(payloadBytes));
        if (named != null && !named.isEmpty()) {
            op.set("named", Wire.namedValues(named));
        }
        if (metadata != null && !metadata.isEmpty()) {
            ObjectNode wireMetadata = op.putObject("metadata_base64");
            metadata.forEach((metaName, metaValue) -> wireMetadata.put(metaName, Wire.b64(metaValue)));
        }
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        body.put("mutation_id", (mutationId == null ? UUID.randomUUID() : mutationId).toString());
        body.set("op", op);
        return Wire.mutationResult(transport.post("/v1/state-stores/mutate", body));
    }

    public MutationResult put(K key, V value, Map<String, ?> named) {
        return put(key, value, named, (UUID) null);
    }

    /** Insert or replace one row with a typed {@link StoreKeySet}. */
    public MutationResult put(K key, V value, StoreKeySet keys) {
        return put(key, value, keys, null);
    }

    /** {@link #put(Object, Object, StoreKeySet)} with an explicit idempotency {@code mutationId}. */
    public MutationResult put(K key, V value, StoreKeySet keys, UUID mutationId) {
        return put(key, value, keys == null ? null : keys.toMap(), mutationId);
    }

    /** Insert or replace one row with an inline {@link Consumer} builder over {@link AbstractStoreKeySet}. */
    public MutationResult put(K key, V value, Consumer<AbstractStoreKeySet> keyBuilder) {
        Objects.requireNonNull(keyBuilder, "keyBuilder");
        return put(key, value, StoreKeySet.of(keyBuilder), null);
    }

    /** Single-string secondary-key fallback: maps {@code singleSecondaryKey} to the store's first declared named key (or {@link #withDefaultKey(String)}, falling back to {@code "default"}). */
    public MutationResult put(K key, V value, String singleSecondaryKey) {
        return put(key, value, singleSecondaryKey, null);
    }

    /** {@link #put(Object, Object, String)} with an explicit idempotency {@code mutationId}. */
    public MutationResult put(K key, V value, String singleSecondaryKey, UUID mutationId) {
        if (singleSecondaryKey == null) {
            return put(key, value, (Map<String, ?>) null, mutationId);
        }
        String keyName = defaultKey != null
                ? defaultKey
                : DECLARED_DEFAULT_KEYS.getOrDefault(name, "default");
        return put(key, value, Map.of(keyName, singleSecondaryKey), mutationId);
    }

    /** Put with no named-key postings. */
    public MutationResult put(K key, V value) {
        return put(key, value, (Map<String, ?>) null, null);
    }

    /**
     * Primary-key read from the serving replica immediately — the row's
     * {@link dev.whitewater.model.StoreFreshness} reports whether it
     * answered behind its committed frontier. Use {@link #getStrict}
     * when the read must observe the latest committed write.
     */
    public StoreRow<K, V> get(K key) {
        return get(key, false, null);
    }

    // ---- value-level lookups ---------------------------------------------------
    // The common case wants the decoded value, not the row wrapper —
    // these strip it. get()/getBy() remain for freshness/appliedCursor.

    /** Primary-key read → the decoded value, or {@code Optional.empty()}. */
    public java.util.Optional<V> find(K key) {
        var row = get(key);
        return row == null ? java.util.Optional.empty()
                : java.util.Optional.ofNullable(row.payload());
    }

    /** First named-key match → the decoded value, or
     * {@code Optional.empty()}. The lookup-fallback shape:
     * {@code store.find(email).or(() -> store.findBy("user_id", id))}. */
    public java.util.Optional<V> findBy(String namedKey, Object value) {
        var rows = getBy(namedKey, value).rows();
        return rows.isEmpty() ? java.util.Optional.empty()
                : java.util.Optional.ofNullable(rows.get(0).payload());
    }

    /** Primary-key read with a fallback for misses — the counter
     * pattern: {@code store.put(k, store.getOrDefault(k, 0L) + 1)}. */
    public V getOrDefault(K key, V fallback) {
        var row = get(key);
        return row == null || row.payload() == null ? fallback : row.payload();
    }

    /** Bounded-fresh read: waits for the replica to apply its committed frontier. */
    public StoreRow<K, V> getStrict(K key) {
        return get(key, true, null);
    }

    /** Bounded-fresh read with an explicit wait bound. */
    public StoreRow<K, V> getStrict(K key, Duration wait) {
        return get(key, true, wait.toMillis());
    }

    /**
     * Primary-key read with freshness evidence on the returned row; null
     * when absent. {@code strict} bounded-waits ({@code waitMs}) for the
     * serving replica to apply its committed frontier rather than
     * answering stale.
     */
    public StoreRow<K, V> get(K key, boolean strict, Long waitMs) {
        Objects.requireNonNull(key, "key");
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        body.put("key_base64", Wire.b64(keyCodec.encode(key)));
        body.put("strict", strict);
        if (waitMs != null) {
            body.put("wait_ms", waitMs);
        }
        JsonNode response = transport.post("/v1/state-stores/lookup", body);
        if (!response.path("found").asBoolean(false)) {
            return null;
        }
        JsonNode appliedCursor = response.path("applied_cursor");
        return new StoreRow<>(
                key,
                payloadCodec.decode(Wire.b64(response.path("payload_base64").asText())),
                appliedCursor.isNull() || appliedCursor.isMissingNode()
                        ? null
                        : appliedCursor.asText(),
                Wire.storeFreshness(response),
                Wire.metadata(response.path("metadata_base64")),
                Wire.createdAtNs(response),
                Wire.updatedAtNs(response),
                Wire.updateCount(response));
    }

    /**
     * Named-key lookup: every primary row the value points at, plus the
     * serving replica's freshness evidence. {@code value} is a typed
     * scalar or a {@link List} for multi-component postings.
     */
    public StoreRows<K, V> getBy(String namedKey, Object value) {
        return getBy(namedKey, value, null, null, null, false, null);
    }

    /** {@link #getBy(String, Object)} bounded to {@code limit} rows. */
    public StoreRows<K, V> getBy(String namedKey, Object value, Integer limit) {
        return getBy(namedKey, value, null, null, limit, false, null);
    }

    /** {@link #getBy(String, Object)} that bounded-waits for freshness. */
    public StoreRows<K, V> getByStrict(String namedKey, Object value, Duration wait) {
        return getBy(namedKey, value, null, null, null, true, wait.toMillis());
    }

    /** {@link #getByStrict(String, Object, Duration)} bounded to {@code limit} rows. */
    public StoreRows<K, V> getByStrict(String namedKey, Object value, Integer limit, Duration wait) {
        return getBy(namedKey, value, null, null, limit, true, wait.toMillis());
    }

    /**
     * {@link #getBy(String, Object)} bounded to a posting range —
     * {@code lower}/{@code upper} are inclusive/exclusive {@link IndexBound}s,
     * like an Index range predicate.
     */
    public StoreRows<K, V> getBy(String namedKey, Object value,
                                 IndexBound lower, IndexBound upper) {
        return getBy(namedKey, value, lower, upper, null, false, null);
    }

    /** {@link #getBy(String, Object, IndexBound, IndexBound)} bounded to {@code limit} rows. */
    public StoreRows<K, V> getBy(String namedKey, Object value,
                                 IndexBound lower, IndexBound upper, Integer limit) {
        return getBy(namedKey, value, lower, upper, limit, false, null);
    }

    /** {@link #getBy(String, Object, IndexBound, IndexBound)} that bounded-waits for freshness. */
    public StoreRows<K, V> getByStrict(String namedKey, Object value,
                                       IndexBound lower, IndexBound upper, Duration wait) {
        return getBy(namedKey, value, lower, upper, null, true, wait.toMillis());
    }

    /**
     * Bounded named-key lookup: {@code lower}/{@code upper} bound the
     * posting range the lookup scans (inclusive/exclusive), like an
     * Index range predicate.
     */
    public StoreRows<K, V> getBy(String namedKey, Object value,
                                 IndexBound lower, IndexBound upper,
                                 Integer limit, boolean strict, Long waitMs) {
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        body.put("named_key", namedKey);
        var values = body.putArray("values");
        if (value instanceof List<?> list) {
            list.forEach(component -> values.add(Wire.indexValue(component)));
        } else {
            values.add(Wire.indexValue(value));
        }
        body.put("strict", strict);
        if (lower != null) {
            var node = body.putObject("lower");
            node.set("value", Wire.indexValue(lower.value()));
            node.put("inclusive", lower.inclusive());
        }
        if (upper != null) {
            var node = body.putObject("upper");
            node.set("value", Wire.indexValue(upper.value()));
            node.put("inclusive", upper.inclusive());
        }
        if (limit != null) {
            body.put("limit", limit);
        }
        if (waitMs != null) {
            body.put("wait_ms", waitMs);
        }
        return typed(Wire.storeRows(transport.post("/v1/state-stores/get-by", body)));
    }

    /** Remove the row and its named postings; mutation identity auto-generated. */
    public MutationResult delete(K key) {
        return delete(key, null);
    }

    /** Remove the row under a caller-owned idempotency identity. */
    public MutationResult delete(K key, UUID mutationId) {
        Objects.requireNonNull(key, "key");
        ObjectNode op = Transport.json().createObjectNode();
        op.put("kind", "delete_row");
        op.put("key_base64", Wire.b64(keyCodec.encode(key)));
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        body.put("mutation_id", (mutationId == null ? UUID.randomUUID() : mutationId).toString());
        body.set("op", op);
        return Wire.mutationResult(transport.post("/v1/state-stores/mutate", body));
    }

    /** The first iteration page at the default bound. */
    public StorePage<K, V> page() {
        return page(null, null);
    }

    /**
     * One bounded iteration page in primary-key order — the same row set
     * replica transfer serves, pinned to {@link StorePage#pinnedSeq}.
     * Feed {@code page.nextKey()} back in to continue.
     */
    public StorePage<K, V> page(K afterKey, Integer limit) {
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        if (afterKey != null) {
            body.put("after_key_base64", Wire.b64(keyCodec.encode(afterKey)));
        }
        if (limit != null) {
            body.put("limit", limit);
        }
        StorePage<byte[], byte[]> raw = Wire.storePage(transport.post("/v1/state-stores/iterate", body));
        List<StoreRow<K, V>> rows = new ArrayList<>(raw.rows().size());
        raw.rows().forEach(row -> rows.add(typed(row)));
        return new StorePage<>(List.copyOf(rows),
                raw.nextKey() == null ? null : keyCodec.decode(raw.nextKey()),
                raw.pinnedSeq(), raw.servedBy());
    }

    /** Invoke {@code visitor} per row in primary-key order across bounded pages. */
    public void iterate(Consumer<StoreRow<K, V>> visitor) {
        iterate(256, visitor);
    }

    /** {@link #iterate(Consumer)} with an explicit page bound. */
    public void iterate(int pageSize, Consumer<StoreRow<K, V>> visitor) {
        Objects.requireNonNull(visitor, "visitor");
        K after = null;
        while (true) {
            StorePage<K, V> page = page(after, pageSize);
            page.rows().forEach(visitor);
            if (page.nextKey() == null) {
                return;
            }
            after = page.nextKey();
        }
    }

    /** Empty the store as one journaled mutation; mutation identity auto-generated. */
    public MutationResult clear() {
        return clear(null);
    }

    /** Empty the store under a caller-owned idempotency identity —
     * durable and deduplicated on retries. */
    public MutationResult clear(UUID mutationId) {
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        body.put("mutation_id", (mutationId == null ? UUID.randomUUID() : mutationId).toString());
        return Wire.mutationResult(transport.post("/v1/state-stores/clear", body));
    }

    /**
     * Resume a Feed-derived store's replay from its durable frontier,
     * committing up to the bounded pass limit as journaled mutations.
     * {@code complete} reports the pass finished outstanding history.
     */
    public StoreSync sync() {
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        return Wire.storeSync(transport.post("/v1/state-stores/sync", body));
    }

    /** {@link #rebuild(UUID)} with an auto-generated dedup token. */
    public StoreSync rebuild() {
        return rebuild(null);
    }

    /**
     * Re-materialize a Feed-derived store from the beginning of retained
     * source history; {@code token} dedupes a retried rebuild's already
     * committed mutations. Manual stores refuse (they have no source).
     */
    public StoreSync rebuild(UUID token) {
        ObjectNode body = Transport.json().createObjectNode();
        body.put("store", name);
        if (token != null) {
            body.put("token", token.toString());
        }
        return Wire.storeSync(transport.post("/v1/state-stores/rebuild", body));
    }

    /** Tombstone the store: the name cannot be recreated and every data
     * path refuses. Applied rows remain on replicas until reclaim. */
    /** Associate or evolve a schema for this StateStore's {@code KEY} or {@code MESSAGE}. */
    public dev.whitewater.schema.SchemaEntry updateSchema(
            String definition,
            dev.whitewater.schema.SchemaTarget target,
            dev.whitewater.schema.SchemaType type) {
        return transport.schemaRegistry().updateSchema(name, definition, target, type, null);
    }

    /** Associate or evolve a schema for this StateStore with explicit compatibility mode. */
    public dev.whitewater.schema.SchemaEntry updateSchema(
            String definition,
            dev.whitewater.schema.SchemaTarget target,
            dev.whitewater.schema.SchemaType type,
            dev.whitewater.schema.SchemaCompatibility compatibility) {
        return transport.schemaRegistry().updateSchema(name, definition, target, type, compatibility);
    }

    /** Look up the schema associated with this StateStore's {@code KEY} or {@code MESSAGE}. */
    public java.util.Optional<dev.whitewater.schema.SchemaEntry> getSchema(
            dev.whitewater.schema.SchemaTarget target) {
        return transport.schemaRegistry().getSchema(name, target);
    }

    /** Remove the schema associated with this StateStore's {@code KEY} or {@code MESSAGE}. */
    public boolean removeSchema(dev.whitewater.schema.SchemaTarget target) {
        return transport.schemaRegistry().removeSchema(name, target);
    }

    public ControlExecution drop() {
        ObjectNode body = Transport.json().createObjectNode();
        body.put("request_id", UUID.randomUUID().toString());
        var commands = body.putArray("commands");
        ObjectNode command = Transport.json().createObjectNode();
        command.put("command", "drop");
        command.put("kind", "state_store");
        command.put("name", name);
        commands.add(command);
        return Wire.controlExecution(transport.post("/v1/admin/commands", body));
    }

    private StoreRow<K, V> typed(StoreRow<byte[], byte[]> row) {
        return new StoreRow<>(
                keyCodec.decode(row.key()),
                payloadCodec.decode(row.payload()),
                row.appliedCursor(),
                row.freshness(),
                row.metadata(),
                row.createdAtNs(),
                row.updatedAtNs(),
                row.updateCount());
    }

    private StoreRows<K, V> typed(StoreRows<byte[], byte[]> rows) {
        List<StoreRow<K, V>> mapped = new ArrayList<>(rows.rows().size());
        rows.rows().forEach(row -> mapped.add(typed(row)));
        return new StoreRows<>(List.copyOf(mapped), rows.freshness());
    }

    /** The default binding: String keys, UTF-8 String payloads. */
    static StateStore<String, String> defaults(Transport transport, String name) {
        return bound(transport, name, Codecs.utf8(), Codecs.utf8());
    }

    /** A {@link StateStore} view bound to a concrete {@link StoreKeySet} type {@code KS}. */
    public static final class Keyed<K, V, KS extends StoreKeySet> implements ScopedRef {
        private final StateStore<K, V> store;
        private final java.util.function.Supplier<KS> keySetFactory;

        Keyed(StateStore<K, V> store, java.util.function.Supplier<KS> keySetFactory) {
            this.store = store;
            this.keySetFactory = keySetFactory;
        }

        public StateStore<K, V> unwrap() { return store; }
        public String name() { return store.name(); }
        @Override public String resolve(Domain domain) { return store.resolve(domain); }
        public MutationResult put(K key, V value) { return store.put(key, value); }
        public MutationResult put(K key, V value, KS keys) { return store.put(key, value, keys); }
        public MutationResult put(K key, V value, KS keys, UUID mutationId) { return store.put(key, value, keys, mutationId); }
        public MutationResult put(K key, V value, Consumer<KS> builder) { return put(key, value, builder, null); }
        public MutationResult put(K key, V value, Consumer<KS> builder, UUID mutationId) {
            Objects.requireNonNull(builder, "builder");
            KS ks = keySetFactory.get();
            builder.accept(ks);
            return store.put(key, value, ks, mutationId);
        }
        public MutationResult put(K key, V value, String singleSecondaryKey) { return store.put(key, value, singleSecondaryKey); }
        public MutationResult put(K key, V value, Map<String, ?> named) { return store.put(key, value, named); }
        public StoreRow<K, V> get(K key) { return store.get(key); }
        public StoreRow<K, V> getStrict(K key, Duration wait) { return store.getStrict(key, wait); }
        public java.util.Optional<V> find(K key) { return store.find(key); }
        public java.util.Optional<V> findBy(String namedKey, Object value) { return store.findBy(namedKey, value); }
        public StoreRows<K, V> getBy(String namedKey, Object value) { return store.getBy(namedKey, value); }
        public StoreRows<K, V> getByStrict(String namedKey, Object value, Duration wait) { return store.getByStrict(namedKey, value, wait); }
        public MutationResult delete(K key) { return store.delete(key); }
        public void iterate(Consumer<StoreRow<K, V>> visitor) { store.iterate(visitor); }
        public MutationResult clear() { return store.clear(); }
        public ControlExecution drop() { return store.drop(); }
    }
}
