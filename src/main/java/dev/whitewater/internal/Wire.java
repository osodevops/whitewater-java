package dev.whitewater.internal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.whitewater.model.*;

import java.util.*;

/**
 * Wire <-> model codecs. Nanosecond times travel as decimal strings,
 * binary as base64, cursors as opaque strings.
 */
public final class Wire {

    private Wire() {}

    public static byte[] b64(String value) {
        return value == null ? null : Base64.getDecoder().decode(value);
    }

    public static String b64(byte[] value) {
        return value == null ? null : Base64.getEncoder().encodeToString(value);
    }

    public static Map<String, byte[]> metadata(JsonNode node) {
        if (node == null || !node.isObject()) {
            return Map.of();
        }
        Map<String, byte[]> metadata = new LinkedHashMap<>();
        node.properties().forEach(entry ->
                metadata.put(entry.getKey(), b64(entry.getValue().asText())));
        return Map.copyOf(metadata);
    }

    public static FeedRecord record(JsonNode node) {
        return new FeedRecord(
                Cursor.of(node.path("cursor").asText()),
                UUID.fromString(node.path("message_id").asText()),
                UUID.fromString(node.path("producer_id").asText()),
                node.path("sequence").asLong(),
                Long.parseLong(node.path("event_time_ns").asText()),
                Long.parseLong(node.path("ingest_time_ns").asText()),
                b64(node.path("key_base64").asText()),
                b64(node.path("payload_base64").asText()),
                metadata(node.path("metadata_base64")));
    }

    public static List<FeedRecord> records(JsonNode array) {
        if (array == null || !array.isArray()) {
            return List.of();
        }
        List<FeedRecord> out = new ArrayList<>(array.size());
        array.forEach(node -> out.add(record(node)));
        return List.copyOf(out);
    }

    public static ServerFeedback feedback(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        return new ServerFeedback(
                node.path("recommended_batch_count").asInt(),
                node.path("recommended_batch_bytes").asInt(),
                node.path("pressure").asDouble(),
                node.path("retry_after_ms").asLong(),
                node.path("max_frame_bytes").asLong(),
                node.path("hot_key").asBoolean(false),
                node.path("route_epoch").asLong(0L),
                node.path("queue_depth").asLong(0L),
                node.path("commit_latency_us").asLong(0L));
    }

    public static AppendResult appendResult(JsonNode node) {
        return new AppendResult(
                UUID.fromString(node.path("message_id").asText()),
                Cursor.of(node.path("cursor").asText()),
                node.path("deduplicated").asBoolean(false),
                node.path("durability").asText(),
                feedback(node.path("feedback")));
    }

    public static ReaderSession readerSession(JsonNode node) {
        return new ReaderSession(
                UUID.fromString(node.path("reader_id").asText()),
                UUID.fromString(node.path("feed_id").asText()),
                node.path("session_epoch").asLong(),
                node.path("capacity").asInt(),
                Cursor.of(node.path("delivered_cursor").isNull() ? null : node.path("delivered_cursor").asText()),
                Cursor.of(node.path("acknowledged_cursor").isNull() ? null : node.path("acknowledged_cursor").asText()));
    }

    public static ReaderPage readerPage(JsonNode node) {
        return new ReaderPage(
                records(node.path("records")),
                Cursor.of(node.path("delivered_cursor").isNull() ? null : node.path("delivered_cursor").asText()),
                Cursor.of(node.path("acknowledged_cursor").isNull() ? null : node.path("acknowledged_cursor").asText()),
                node.path("recommended_capacity").asInt(),
                node.path("retry_after_ms").asLong());
    }

    public static ControlExecution controlExecution(JsonNode node) {
        List<ControlExecution.StatementResult> results = new ArrayList<>();
        node.path("results").forEach(result -> results.add(new ControlExecution.StatementResult(
                result.path("statement").asText(),
                result.path("message").asText(),
                result.path("data"))));
        return new ControlExecution(
                UUID.fromString(node.path("request_id").asText()),
                node.path("revision").asLong(),
                node.path("authority").asText(),
                node.path("warning").asText(),
                List.copyOf(results));
    }

    public static ObjectNode appendRequest(
            UUID requestId,
            String writer,
            long sessionEpoch,
            byte[] key,
            byte[] payload,
            Long eventTimeNs,
            Map<String, byte[]> metadata) {
        ObjectNode node = Transport.json().createObjectNode();
        node.put("request_id", requestId.toString());
        node.put("writer", writer);
        node.put("session_epoch", sessionEpoch);
        if (eventTimeNs != null) {
            node.put("event_time_ns", Long.toString(eventTimeNs));
        }
        node.put("key_base64", b64(key));
        node.put("payload_base64", b64(payload));
        ObjectNode meta = node.putObject("metadata_base64");
        if (metadata != null) {
            metadata.forEach((name, value) -> meta.put(name, b64(value)));
        }
        return node;
    }

    public static ObjectNode feedAppendRequest(String feed, FeedAppend record) {
        ObjectNode node = Transport.json().createObjectNode();
        node.put("request_id", record.requestId().toString());
        node.put("feed", feed);
        node.put("writer_session_id", record.writerSessionId().toString());
        node.put("writer_epoch", record.writerEpoch());
        node.put("sequence", record.sequence());
        if (record.eventTimeNs() != null) {
            node.put("event_time_ns", Long.toString(record.eventTimeNs()));
        }
        node.put("key_base64", b64(record.key()));
        node.put("payload_base64", b64(record.payload()));
        ObjectNode meta = node.putObject("metadata_base64");
        if (record.metadata() != null) {
            record.metadata().forEach((name, value) -> meta.put(name, b64(value)));
        }
        return node;
    }

    /**
     * One typed StateStore/Index value for the wire: {@code null} -> null,
     * {@link Boolean} -> bool, {@link Byte}/{@link Short}/{@link Integer}/
     * {@link Long}/{@link java.math.BigInteger} -> i64, {@link String} ->
     * text, {@code byte[]} -> bytes. Floats/doubles are refused — the wire
     * carries exact i64/text/bytes.
     */
    public static JsonNode indexValue(Object value) {
        ObjectNode node = Transport.json().createObjectNode();
        if (value == null) {
            node.put("kind", "null");
        } else if (value instanceof Boolean bool) {
            node.put("kind", "bool").put("value", bool);
        } else if (value instanceof Byte || value instanceof Short
                || value instanceof Integer || value instanceof Long) {
            node.put("kind", "i64").put("value", ((Number) value).longValue());
        } else if (value instanceof java.math.BigInteger big) {
            node.put("kind", "i64").put("value", big.longValueExact());
        } else if (value instanceof String text) {
            node.put("kind", "text").put("value", text);
        } else if (value instanceof byte[] bytes) {
            node.put("kind", "bytes").put("value_base64", b64(bytes));
        } else {
            throw new IllegalArgumentException(
                    "unsupported StateStore value type: " + value.getClass().getSimpleName());
        }
        return node;
    }

    /** {@code {department: "eng", composite: List.of(v1, v2)}} -> the mutation's named entries. */
    public static com.fasterxml.jackson.databind.node.ArrayNode namedValues(Map<String, ?> named) {
        var array = Transport.json().createArrayNode();
        named.forEach((name, value) -> {
            ObjectNode entry = Transport.json().createObjectNode();
            entry.put("name", name);
            var values = entry.putArray("values");
            if (value instanceof List<?> list) {
                list.forEach(component -> values.add(indexValue(component)));
            } else {
                values.add(indexValue(value));
            }
            array.add(entry);
        });
        return array;
    }

    public static MutationResult mutationResult(JsonNode node) {
        return new MutationResult(
                UUID.fromString(node.path("store_id").asText()),
                UUID.fromString(node.path("mutation_id").asText()),
                node.path("sequence").asLong(),
                node.path("deduplicated").asBoolean(false));
    }

    public static StoreFreshness storeFreshness(JsonNode node) {
        return new StoreFreshness(
                node.path("applied_seq").asLong(),
                node.path("committed_seq").asLong(),
                node.path("behind").asBoolean(false),
                node.path("served_by").asText());
    }

    public static StoreRow<byte[], byte[]> storeRow(JsonNode node, StoreFreshness freshness) {
        JsonNode cursor = node.path("applied_cursor");
        return new StoreRow<>(
                b64(node.path("key_base64").asText()),
                b64(node.path("payload_base64").asText()),
                cursor.isNull() || cursor.isMissingNode() ? null : cursor.asText(),
                freshness,
                metadata(node.path("metadata_base64")),
                createdAtNs(node),
                updatedAtNs(node),
                updateCount(node));
    }

    public static long createdAtNs(JsonNode node) {
        return longField(node, "created_at_ns");
    }

    public static long updatedAtNs(JsonNode node) {
        return longField(node, "updated_at_ns");
    }

    public static long updateCount(JsonNode node) {
        return longField(node, "update_count");
    }

    /** Row numeric/decimal-string field; zero when the server predates the field. */
    private static long longField(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (value.isMissingNode() || value.isNull()) {
            return 0L;
        }
        if (value.isNumber()) {
            return value.asLong();
        }
        try {
            return Long.parseLong(value.asText());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    public static StoreRows<byte[], byte[]> storeRows(JsonNode node) {
        StoreFreshness freshness = storeFreshness(node);
        List<StoreRow<byte[], byte[]>> rows = new ArrayList<>();
        JsonNode list = node.path("rows");
        if (list.isArray()) {
            list.forEach(item -> rows.add(storeRow(item, freshness)));
        }
        return new StoreRows<>(List.copyOf(rows), freshness);
    }

    public static Health health(JsonNode node) {
        JsonNode protocol = node.path("protocol");
        JsonNode limits = node.path("limits");
        return new Health(
                node.path("status").asText(),
                node.path("node_id").asText(null),
                node.path("members").asInt(0),
                new Health.Protocol(
                        protocol.path("major").asInt(0),
                        protocol.path("minor").asInt(0)),
                new Health.Limits(
                        limits.path("max_frame_bytes").asLong(0),
                        limits.path("max_committed_read_bytes").asLong(0),
                        limits.path("max_logical_read_frames").asLong(0),
                        limits.path("max_logical_read_ranges").asLong(0),
                        limits.path("subscription_member_fetch_max_limit").asLong(0),
                        limits.path("subscription_member_max_lease_ticks").asLong(0)));
    }

    public static IndexPage indexPage(JsonNode node) {
        List<IndexPage.Row> rows = new ArrayList<>();
        JsonNode list = node.path("rows");
        if (list.isArray()) {
            list.forEach(item -> rows.add(new IndexPage.Row(
                    b64(item.path("key_base64").asText()),
                    b64(item.path("payload_base64").asText()))));
        }
        return new IndexPage(
                node.path("index").asText(),
                node.path("index_id").isTextual()
                        ? UUID.fromString(node.path("index_id").asText()) : null,
                node.path("generation").asLong(),
                List.copyOf(rows),
                node.path("applied_cursor").isTextual()
                        ? Cursor.of(node.path("applied_cursor").asText()) : null,
                node.path("target_cursor").isTextual()
                        ? Cursor.of(node.path("target_cursor").asText()) : null,
                node.path("behind").asBoolean(false),
                node.path("truncated").asBoolean(false),
                node.path("served_by").asText());
    }

    public static MemberState memberState(JsonNode node) {
        Map<String, Long> memberEpochs = new LinkedHashMap<>();
        node.path("member_epochs").properties().forEach(entry ->
                memberEpochs.put(entry.getKey(), entry.getValue().asLong()));
        return new MemberState(
                node.path("subscription").asText(),
                node.path("ownership_epoch").asLong(),
                node.path("tick").asLong(),
                Map.copyOf(memberEpochs),
                node.path("leases"));
    }

    public static SeekResult seekResult(JsonNode node) {
        Map<String, String> positions = new LinkedHashMap<>();
        node.path("positions").properties().forEach(entry ->
                positions.put(entry.getKey(), entry.getValue().asText()));
        return new SeekResult(
                node.path("request_id").isTextual()
                        ? UUID.fromString(node.path("request_id").asText()) : null,
                Cursor.of(node.path("cursor").asText(null)),
                Map.copyOf(positions),
                node.path("ownership_epoch").asLong());
    }

    public static StoreSync storeSync(JsonNode node) {
        return new StoreSync(
                node.path("store_id").isTextual()
                        ? UUID.fromString(node.path("store_id").asText()) : null,
                node.path("applied").asLong(),
                node.path("frontier").isNull() ? null : node.path("frontier").asText(),
                node.path("complete").asBoolean(false));
    }

    public static StorePage<byte[], byte[]> storePage(JsonNode node) {
        List<StoreRow<byte[], byte[]>> rows = new ArrayList<>();
        JsonNode list = node.path("rows");
        if (list.isArray()) {
            list.forEach(item -> rows.add(storeRow(item, null)));
        }
        JsonNode next = node.path("next_key_base64");
        return new StorePage<>(
                List.copyOf(rows),
                next.isNull() || next.isMissingNode() || next.asText().isEmpty()
                        ? null
                        : b64(next.asText()),
                node.path("pinned_seq").asLong(),
                node.path("served_by").asText());
    }

    public static byte[] encodeAppendPage(
            String writer, long sessionEpoch, boolean useCompression,
            List<dev.whitewater.Writer.Record> records) {
        byte[] writerBytes = writer.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        int exact = 4;
        for (var r : records) {
            int kLen = r.key() == null ? 0 : r.key().length;
            int pLen = r.payload() == null ? 0 : r.payload().length;
            boolean hasTime = r.eventTimeNs() != null;
            int metaBytes = 2;
            if (r.metadata() != null && !r.metadata().isEmpty()) {
                for (var e : r.metadata().entrySet()) {
                    metaBytes += 6 + e.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                            + (e.getValue() == null ? 0 : e.getValue().length);
                }
            }
            int bodyLen = 4 + 2 + writerBytes.length + 16 + 8 + 1 + (hasTime ? 8 : 0)
                    + 4 + kLen + 4 + pLen + metaBytes;
            exact += 4 + bodyLen + 4;
        }
        java.nio.ByteBuffer page = java.nio.ByteBuffer.allocate(exact);
        page.putInt(records.size());
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        for (var r : records) {
            UUID reqId = r.requestId();
            if (reqId == null) {
                var tlr = java.util.concurrent.ThreadLocalRandom.current();
                reqId = new UUID((tlr.nextLong() & ~0xF000L) | 0x4000L, (tlr.nextLong() & ~(3L << 62)) | (2L << 62));
            }
            byte[] key = r.key() == null ? new byte[0] : r.key();
            byte[] payload = r.payload() == null ? new byte[0] : r.payload();
            var meta = r.metadata() == null ? Map.<String, byte[]>of() : r.metadata();
            int metaBytes = 2;
            for (var e : meta.entrySet()) {
                metaBytes += 6 + e.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                        + (e.getValue() == null ? 0 : e.getValue().length);
            }
            boolean hasTime = r.eventTimeNs() != null;
            int bodyLen = 4 + 2 + writerBytes.length + 16 + 8 + 1 + (hasTime ? 8 : 0)
                    + 4 + key.length + 4 + payload.length + metaBytes;
            if (page.remaining() < bodyLen + 8) {
                java.nio.ByteBuffer grown = java.nio.ByteBuffer.allocate(
                        Math.max(page.capacity() * 2, page.position() + bodyLen + 8));
                page.flip();
                grown.put(page);
                page = grown;
            }
            page.putInt(bodyLen);
            int bodyStart = page.position();
            page.put((byte) 'F').put((byte) 'S').put((byte) 'A').put((byte) '1');
            page.putShort((short) writerBytes.length);
            page.put(writerBytes);
            page.putLong(reqId.getMostSignificantBits());
            page.putLong(reqId.getLeastSignificantBits());
            page.putLong(sessionEpoch);
            int flags = (hasTime ? 1 : 0) | (useCompression ? 2 : 0);
            page.put((byte) flags);
            if (hasTime) {
                page.putLong(r.eventTimeNs());
            }
            page.putInt(key.length);
            page.put(key);
            page.putInt(payload.length);
            page.put(payload);
            page.putShort((short) meta.size());
            for (var e : meta.entrySet()) {
                byte[] k = e.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                byte[] v = e.getValue() == null ? new byte[0] : e.getValue();
                page.putShort((short) k.length);
                page.putInt(v.length);
                page.put(k);
                page.put(v);
            }
            int bodyEnd = page.position();
            crc.reset();
            crc.update(page.array(), bodyStart, bodyEnd - bodyStart);
            page.putInt((int) crc.getValue());
        }
        return page.position() == page.capacity() ? page.array() : Arrays.copyOf(page.array(), page.position());
    }

    public static TemporaryFetchPage decodeFramePage(byte[] bytes) {
        java.nio.ByteBuffer buf = java.nio.ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN);
        int count = buf.getInt();
        int nextLen = buf.getInt();
        String nextStr = "";
        if (nextLen > 0) {
            int pos = buf.position();
            nextStr = new String(bytes, pos, nextLen, java.nio.charset.StandardCharsets.ISO_8859_1);
            buf.position(pos + nextLen);
        }
        List<FeedRecord> out = new ArrayList<>(Math.max(0, count));
        for (int i = 0; i < count; i++) {
            buf.order(java.nio.ByteOrder.LITTLE_ENDIAN);
            int curLen = buf.getInt();
            int curPos = buf.position();
            String cur = new String(bytes, curPos, curLen, java.nio.charset.StandardCharsets.ISO_8859_1);
            buf.position(curPos + curLen);
            int frameLen = buf.getInt();
            int frameStart = buf.position();
            buf.order(java.nio.ByteOrder.BIG_ENDIAN);
            buf.position(frameStart + 8);
            UUID msgId = new UUID(buf.getLong(), buf.getLong());
            UUID prodId = new UUID(buf.getLong(), buf.getLong());
            long seq = buf.getLong();
            long eventTimeNs = buf.getLong();
            long ingestTimeNs = buf.getLong();
            int keyLen = buf.getInt();
            int valLen = buf.getInt();
            int metaCount = Short.toUnsignedInt(buf.getShort());
            int kvPos = buf.position();
            byte[] key = Arrays.copyOfRange(bytes, kvPos, kvPos + keyLen);
            byte[] val = Arrays.copyOfRange(bytes, kvPos + keyLen, kvPos + keyLen + valLen);
            buf.position(kvPos + keyLen + valLen);
            Map<String, byte[]> meta = metaCount == 0 ? Map.of() : new LinkedHashMap<>();
            for (int m = 0; m < metaCount; m++) {
                int nLen = Short.toUnsignedInt(buf.getShort());
                int vLen = buf.getInt();
                int mp = buf.position();
                String mName = new String(bytes, mp, nLen, java.nio.charset.StandardCharsets.UTF_8);
                byte[] vb = Arrays.copyOfRange(bytes, mp + nLen, mp + nLen + vLen);
                buf.position(mp + nLen + vLen);
                meta.put(mName, vb);
            }
            out.add(new FeedRecord(
                    new Cursor(cur), msgId, prodId, seq, eventTimeNs, ingestTimeNs,
                    key, val, meta));
            buf.position(frameStart + frameLen);
        }
        return new TemporaryFetchPage(
                out,
                nextStr.isEmpty() ? null : new Cursor(nextStr));
    }

    public static dev.whitewater.Writer.BatchResult decodeBatchResult(byte[] bytes) {
        if (bytes.length >= 4 && bytes[0] == 'F' && bytes[1] == 'S' && bytes[2] == 'B' && bytes[3] == '1') {
            java.nio.ByteBuffer be = java.nio.ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.BIG_ENDIAN);
            be.position(4);
            int count = be.getInt();
            int recCount = be.getInt();
            int recBytes = be.getInt();
            double pressure = be.getDouble();
            long retryAfter = be.getLong();
            long maxFrame = be.getLong();
            boolean batchHotKey = be.get() != 0;
            ServerFeedback fb = new ServerFeedback(recCount, recBytes, pressure, retryAfter, maxFrame, batchHotKey);
            List<AppendResult> out = new ArrayList<>(Math.max(0, count));
            for (int i = 0; i < count; i++) {
                UUID msgId = new UUID(be.getLong(), be.getLong());
                boolean dedup = be.get() != 0;
                boolean itemHot = be.get() != 0;
                int curLen = Short.toUnsignedInt(be.getShort());
                byte[] curBytes = new byte[curLen];
                be.get(curBytes);
                String cur = new String(curBytes, java.nio.charset.StandardCharsets.UTF_8);
                ServerFeedback itemFb = itemHot == batchHotKey ? fb
                        : new ServerFeedback(recCount, recBytes, pressure, retryAfter, maxFrame, itemHot);
                out.add(new AppendResult(msgId, Cursor.of(cur), dedup, "majority_committed", itemFb));
            }
            return new dev.whitewater.Writer.BatchResult(out, fb);
        }
        try {
            JsonNode response = Transport.json().readTree(bytes);
            List<AppendResult> results = new ArrayList<>(response.path("results").size());
            response.path("results").forEach(node -> results.add(appendResult(node)));
            return new dev.whitewater.Writer.BatchResult(List.copyOf(results), feedback(response.path("feedback")));
        } catch (java.io.IOException e) {
            throw new IllegalStateException("failed to decode batch response", e);
        }
    }

    public static Cursor peekFramePageNextCursor(byte[] bytes) {
        if (bytes == null || bytes.length < 8) return null;
        java.nio.ByteBuffer le = java.nio.ByteBuffer.wrap(bytes, 0, Math.min(bytes.length, 512))
                .order(java.nio.ByteOrder.LITTLE_ENDIAN);
        int count = le.getInt();
        int nextLen = le.getInt();
        if (count <= 0 || nextLen <= 0 || 8 + nextLen > bytes.length) return null;
        return Cursor.of(new String(bytes, 8, nextLen, java.nio.charset.StandardCharsets.UTF_8));
    }

    private static final int[] BLAKE3_IV = {
        0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
        0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19
    };
    private static final int[][] BLAKE3_SCHED = {
        {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
        {2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8},
        {3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1},
        {10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6},
        {12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4},
        {9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7},
        {11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13}
    };

    private static void b3G(int[] v, int a, int b, int c, int d, int mx, int my) {
        v[a] = v[a] + v[b] + mx;
        v[d] = Integer.rotateRight(v[d] ^ v[a], 16);
        v[c] = v[c] + v[d];
        v[b] = Integer.rotateRight(v[b] ^ v[c], 12);
        v[a] = v[a] + v[b] + my;
        v[d] = Integer.rotateRight(v[d] ^ v[a], 8);
        v[c] = v[c] + v[d];
        v[b] = Integer.rotateRight(v[b] ^ v[c], 7);
    }

    /** Compute the 16-byte big-endian unsigned KeyToken (first 16 bytes of BLAKE3(key)) for keys <= 64B. */
    public static byte[] keyToken(byte[] key) {
        int len = Math.min(key.length, 64);
        int[] m = new int[16];
        for (int i = 0; i < len; i++) {
            m[i >> 2] |= (key[i] & 0xFF) << ((i & 3) << 3);
        }
        int[] v = {
            BLAKE3_IV[0], BLAKE3_IV[1], BLAKE3_IV[2], BLAKE3_IV[3],
            BLAKE3_IV[4], BLAKE3_IV[5], BLAKE3_IV[6], BLAKE3_IV[7],
            BLAKE3_IV[0], BLAKE3_IV[1], BLAKE3_IV[2], BLAKE3_IV[3],
            0, 0, len, 11
        };
        for (int r = 0; r < 7; r++) {
            int[] s = BLAKE3_SCHED[r];
            b3G(v, 0, 4,  8, 12, m[s[0]],  m[s[1]]);
            b3G(v, 1, 5,  9, 13, m[s[2]],  m[s[3]]);
            b3G(v, 2, 6, 10, 14, m[s[4]],  m[s[5]]);
            b3G(v, 3, 7, 11, 15, m[s[6]],  m[s[7]]);
            b3G(v, 0, 5, 10, 15, m[s[8]],  m[s[9]]);
            b3G(v, 1, 6, 11, 12, m[s[10]], m[s[11]]);
            b3G(v, 2, 7,  8, 13, m[s[12]], m[s[13]]);
            b3G(v, 3, 4,  9, 14, m[s[14]], m[s[15]]);
        }
        byte[] out = new byte[16];
        for (int i = 0; i < 4; i++) {
            int word = v[i] ^ v[i + 8];
            out[i * 4]     = (byte) (word);
            out[i * 4 + 1] = (byte) (word >>> 8);
            out[i * 4 + 2] = (byte) (word >>> 16);
            out[i * 4 + 3] = (byte) (word >>> 24);
        }
        return out;
    }
}
