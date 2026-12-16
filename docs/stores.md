# StateStore — coding guide

There is exactly one store: the **node-side StateStore** — durable,
RF3-replicated, Fjall-backed, and queryable from any Node. The SDK's
`StateStore<K, V>` is a typed facade over it: it holds no rows, keeps no
local projection, serializes keys and payloads through bound `Codec`s,
and every operation is an HTTP call with freshness evidence.

## Declaring

Stores live inside Domains like Feeds do — declare through the Domain
handle and every name resolves inside it:

```java
var accounts = client.createDomain("accounts");
var spec = StateStoreSpec.named("employees")
        .addUniqueKey("passport")            // unique: one row per value
        .addNonUniqueKey("department");        // non-unique: value -> many rows

accounts.defineStateStore(spec, (String) null);   // manual store: accounts.employees
```

A feed-sourced store names its source Feed — relative in this Domain,
or a `Feed` handle / `Scoped.absolute` across Domains:

```java
accounts.defineStateStore(spec, accounts.feed("events"));
```

`addUniqueKey`/`addNonUniqueKey` record declaration intent used by `define` — named keys are
declared at creation; at most `StateStoreSpec.MAX_NAMED_KEYS` (10).
Adding a key to an existing store has no effect server-side.

## Binding a typed facade

The store carries raw bytes on the wire; `Codec`s decide what your
application sees. `domain.stateStore(name)` defaults to String keys and
UTF-8 `String` payloads — plain JSON and text flow with no codec
ceremony, and the SDK owns the UTF-8 conversion. Raw `byte[]` is the
explicit opt-in for binary data:

```java
// String keys, UTF-8 String payloads (the default):
StateStore<String, String> store = accounts.stateStore("employees");
store.put("emp-1", "{\"name\":\"alice\"}");          // JSON stays a String

// Raw binary — opt in explicitly:
StateStore<String, byte[]> raw =
        accounts.stateStore("employees", byte[].class);

// Just the class — other classes Jackson-map:
StateStore<String, Employee> typed =
        accounts.stateStore("employees", Employee.class);

// Simple scalar primary keys — String (default), byte[], Long, Integer, Short, Byte, Boolean, or UUID:
StateStore<Long, Employee> byId =
        accounts.stateStore("employees", Long.class, Employee.class);

// Protobuf / Avro payloads — optional codec modules (see below):
StateStore<String, User> proto =
        accounts.stateStore("employees", ProtobufCodecs.of(User.class));
StateStore<String, User> avro =
        accounts.stateStore("employees", AvroCodecs.specific(User.class));

// Anything else — explicit Codecs:
StateStore<String, User> custom =
        accounts.stateStore("employees", Codecs.of(User::toByteArray, b -> User.parseFrom(b)));
```

`accounts.stateStore("employees")` binds `accounts.employees`; a name
already prefixed passes through verbatim. `accounts.resolve("employees")`
composes the full name for `Commands.of()` or a `Scoped.absolute`
reference.

**Simple primary keys only:** StateStore lookups (`get`, `put`, `delete`,
`iterate`) match on exact wire bytes, so primary keys must be a simple
scalar type (`String`, `byte[]`, `Long`, `Integer`, `Short`, `Byte`,
`Boolean`, or `UUID`) bound via a `SimpleKeyCodec`. Passing a POJO/record
class or `Codecs.json(...)` as a StateStore key is rejected at bind time
to prevent silent key-identity mismatches from field ordering or schema
evolution (class instances remain supported on **Feed** keys).

`Codecs` ships `utf8()`, `bytes()`, `int64()`, `int32()`, `int16()`,
`int8()`, `bool()`, `uuid()`, `json(Class)`/`json(TypeReference)`,
`jsonTree()`, `of(encoder, decoder)` for payload formats, and
`forClass(Class)` — the mapping the payload `Class` overloads use.
`store.viewPayload(Other.class)` or `store.view(simpleKeyCodec, payloadCodec)`
rebinds the same store — no wire call.

### Schema codecs — protobuf and Avro

The Riverbed is bytes-only, so schema formats are a client-side
concern: the SDK's `dev.whitewater.codec` package carries optional
codec modules that never transit to consumers who don't use them.
Add the dependency you need alongside the SDK:

```java
// com.google.protobuf:protobuf-java on your classpath:
ProtobufCodecs.of(User.class)         // resolves static parseFrom(byte[])
ProtobufCodecs.of(User.parser())      // explicit Parser

// org.apache.avro:avro on your classpath:
AvroCodecs.specific(User.class)       // generated SpecificRecord classes
AvroCodecs.generic(schema)            // GenericRecord over a caller schema
AvroCodecs.reflect(Pojo.class)        // plain POJOs, no codegen
```

One caveat: `stateStore(name, Employee.class)` always Jackson-maps —
`Class` overloads speak JSON, schema formats go through their codec.
Server-side schema policy (admission validation, compatibility,
identity) is a Control Plane milestone, not shipped; codec binding is
the seam it will plug into.

## Writing & `StoreKeySet`

Define a typed `AbstractStoreKeySet` subclass once for your store's secondary keys so every `put` is self-completing, or use inline builders / maps:

```java
public final class PassportKeySet extends AbstractStoreKeySet {
    public PassportKeySet setPassport(String v)   { return put("passport", v); }
    public PassportKeySet setDepartment(String v) { return put("department", v); }
    public PassportKeySet passport(String v)      { return setPassport(v); }
    public PassportKeySet department(String v)    { return setDepartment(v); }

    public static PassportKeySet with(String passport, String department) {
        return new PassportKeySet().setPassport(passport).setDepartment(department);
    }
    public static PassportKeySet withPassport(String passport) {
        return new PassportKeySet().setPassport(passport);
    }
    public static PassportKeySet of(Consumer<PassportKeySet> builder) {
        var ks = new PassportKeySet();
        builder.accept(ks);
        return ks;
    }
}

// 1A. Static factory one-liner:
store.put("emp-1", employee, PassportKeySet.with("P123", "eng"));

// 1B. Static starter + fluent chaining:
store.put("emp-1", employee, PassportKeySet.withPassport("P123").department("eng"));

// 2A. Lambda / anonymous Consumer on the KeySet class:
store.put("emp-1", employee, PassportKeySet.of(k -> k.passport("P123").department("eng")));

// 2B. Bind the KeySet class onto the store so `k` is typed automatically:
var keyed = store.withKeySet(PassportKeySet.class);
keyed.put("emp-1", employee, k -> k.passport("P123").department("eng"));

// 3. Single default String fallback (maps to the store's first declared key):
store.put("emp-1", employee, employee.passport());

// Raw Map is still supported when you want dynamic keys:
store.put("emp-1", employee, Map.of("passport", "P111", "department", "eng"));
store.put("emp-1", employee, (StoreKeySet) null, stableMutationUuid);  // caller-owned idempotency
store.put("emp-1", employee, Map.of("department", "eng"), stableMutationUuid,
        Map.of("trace", "t-1".getBytes()));                            // optional row Metadata
store.delete("emp-1");                                                  // mutationId auto-generated
store.delete("emp-1", stableMutationUuid);
```

- `put` commits one journaled `put_row` through the store's RF3 quorum
  and returns a `MutationResult(storeId, mutationId, sequence, deduplicated)`.
- Named values are **typed**: `String` -> text, `Byte`/`Short`/`Integer`/
  `Long`/`BigInteger` -> i64, `Boolean` -> bool, `byte[]` -> bytes,
  `null` -> null. A `List` value carries one typed value per posting
  component. `Float`/`Double` are refused — the wire carries exact
  i64/text/bytes.
- Named values must match the store's declared keys — the server
  refuses undeclared names. `unique` claims arbitrate
  first-committed-wins by journal order.
- `mutationId` is the idempotency identity: retry a timed-out `put` with
  the same ID and it dedupes; reuse it with different contents and it
  conflicts. The two- and three-arg `put`/`delete`/`clear` overloads
  generate one — use the explicit form only when you own retry logic.

## Reading

```java
var row = store.get("emp-1");                       // StoreRow<String, Employee> | null
Employee alice = row.payload();                      // decoded — never getBytes
String id = row.key();                               // decoded too
row.metadata();                                      // Map<String, byte[]> optional row Metadata
row.createdAtNs();                                   // Unix epoch ns when first created
row.updatedAtNs();                                   // Unix epoch ns of last mutation
row.updateCount();                                   // monotonic write count (1 on create)

var fresh = store.getStrict("emp-1");               // bounded-waits for the committed frontier

var result = store.getBy("department", "eng");
result.rows();                                       // every match
result.freshness().servedBy();                       // which Node answered

var range = store.getBy("department", "eng",
        IndexBound.inclusive(100), IndexBound.exclusive(200), 25);
var fresh = store.getByStrict("department", "eng", Duration.ofSeconds(5));
```

`freshness()` is **evidence, not a required step**: appliedSeq /
committedSeq / `behind` report whether the serving replica answered
behind its committed frontier, and `servedBy` names it — the handles you
want when a read looks stale. Ignore it when you don't.

`getBy` is the group/list lookup: one non-unique named value resolves
to **every** primary row carrying it. `get` is the fast path — it reads
the serving replica immediately and reports `freshness().behind()`
honestly; `getStrict`/`getByStrict` bounded-wait for the replica to
apply its committed frontier rather than answering stale. The full
wire shape (`get(key, strict, waitMs)`, `getBy(key, value, lower,
upper, limit, strict, waitMs)`) stays available when you need bounds.

## Iterating

```java
store.iterate(row -> export(row));                  // default page bound
store.iterate(256, row -> export(row));

var page = store.page(afterKey, 256);               // one bounded page
page.nextKey();                                      // decoded continuation, or null
page.pinnedSeq();                                    // journal position pinned to
```

`iterate`/`page` ride `/v1/state-stores/iterate` — the same bounded,
key-ordered row set replica catch-up serves — so `pinnedSeq` is the
iteration's freshness evidence. `nextKey` arrives decoded through the
key codec; feed it back into `page(...)`.

## Lifecycle

```java
store.clear();                            // one journaled ClearAll
store.sync();                             // resume feed-derived replay
store.rebuild();                          // re-materialize from retained history
store.drop();                             // or domain.dropStateStore(name)
```

- `clear` empties the store as one durable, idempotent mutation;
  replicas sweep rows and postings in bounded batches.
- `drop` tombstones the definition — the name cannot be recreated and
  every data path refuses. Rows already applied on replicas remain
  until a bounded reclaim pass.
- Feed-sourced stores: `domain.defineStateStore(spec, domain.feed("events"))`
  materializes committed Feed history.

### Feed-sourced named keys

Named keys on a feed-sourced store declare a projection — how each
committed source record maps to typed lookup values. Every key carries
an `Extractor`:

```java
var spec = StateStoreSpec.named("tagged")
        .addUniqueKey("passport", Extractor.metadata("pp"))
        .addNonUniqueKey("department", Extractor.json("dept"));
accounts.defineStateStore(spec, accounts.feed("events"));
```

`Extractor.recordKey()` reads the record's key,
`Extractor.metadata("pp")` a Metadata entry, `Extractor.json("dept")` a
dotted JSON-path over the payload. Missing fields and unparseable
payloads project a `Null` posting rather than stalling replay. Manual
stores omit the extractor — `put` carries the values per row.

### WCL and typed commands

Everything above is a convenience over the Control Plane's two doors.
WCL spells `DEFINE`, `DROP`, `DESCRIBE`, and `SHOW` for stores (data ops
stay typed):

```java
client.wcl("DEFINE STATESTORE accounts.employees KEYS department, passport UNIQUE");
client.wcl("DEFINE STATESTORE accounts.tagged FROM FEED accounts.events KEYS passport = METADATA 'pp' UNIQUE, department = JSON 'dept'");
client.wcl("SHOW STATESTORES");
client.wcl("DESCRIBE STATESTORE accounts.employees"); // stage incl. "dropped"
client.wcl("DROP STATESTORE accounts.employees");
```

`commands` posts the typed command the facade builds for you:

```java
client.commands(Commands.of().defineStateStore(
        "accounts.employees", null,
        List.of(new NamedKey("passport", true), new NamedKey("department", false))));
```

## What a StateStore facade is **not**

- **Not a local store** — there is no in-process copy to drift from
  the Nodes. Every read goes to a replica; freshness evidence tells
  you how current it was.
- **Not unique on non-unique keys** — `getBy` always returns a list.
- **Not a serializer of last resort** — Codecs are explicit per binding;
  the SDK never guesses a payload type from the bytes.

## Errors

| Where | Type | Meaning / remedy |
|---|---|---|
| `addUniqueKey`/`addNonUniqueKey`/`addKey` #11 / duplicate / blank | `IllegalStateException` / `IllegalArgumentException` | Declaration contract (10-key bound, distinct names). |
| `define` spec + `source` + bare named keys | `IllegalArgumentException` | Feed-sourced keys need an `Extractor` — checked before the call. |
| `define` manual spec + `Extractor` | `IllegalArgumentException` | Extractors apply to feed-sourced stores only. |
| Codec decode of a foreign payload | `IllegalArgumentException` | The stored bytes aren't your type — bind the matching `Codec` or `bytes()`. |
| `Float`/`Double` named value | `IllegalArgumentException` | The wire carries exact i64 — pass an integral type. |
| Undeclared named key / missing store | `WhitewaterException` 400 | Server-side contract — fix the declaration. |
| `mutationId` reused differently | `WhitewaterException` 409 | Retry with the original contents or a fresh ID. |
| No quorum / replica down | `WhitewaterException` 503 | Retry — the journal needs a quorum to commit. |
| `strict` read can't catch up | `WhitewaterException` 409 `index_behind` | Bounded wait expired; retry or drop `strict`. |
