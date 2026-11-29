import dev.whitewater.Domain;
import dev.whitewater.Feed;
import dev.whitewater.FeedWriter;
import dev.whitewater.WhitewaterClient;
import dev.whitewater.Writer;
import dev.whitewater.model.Cursor;
import dev.whitewater.model.FeedEvent;
import dev.whitewater.schema.SchemaCompatibility;
import dev.whitewater.schema.SchemaTarget;
import dev.whitewater.schema.SchemaType;

import java.math.BigInteger;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

public class BenchFeed {

    static int envInt(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value.trim());
    }

    static String envStr(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    static List<URI> endpoints() {
        String raw = System.getenv("WHITEWATER_ENDPOINTS");
        if (raw == null || raw.isBlank()) {
            raw = "http://localhost:7771,http://localhost:7772,http://localhost:7773";
        }
        return Arrays.stream(raw.split("[,;]"))
                .map(String::trim)
                .filter(item -> !item.isEmpty())
                .map(item -> item.contains("://") ? item : "http://" + item)
                .map(URI::create)
                .toList();
    }

    static void preSplit(URI endpoint, String apiKey, String feed, int ranges) throws Exception {
        BigInteger two128 = BigInteger.ONE.shiftLeft(128);
        var http = java.net.http.HttpClient.newHttpClient();
        for (int index = 1; index < ranges; index++) {
            String token = String.format("%032x",
                    two128.multiply(BigInteger.valueOf(index))
                            .divide(BigInteger.valueOf(ranges)));
            String body = String.format(
                    "{\"request_id\":\"%s\",\"feed\":\"%s\",\"split_at\":\"%s\"}",
                    UUID.randomUUID(), feed, token);
            var req = java.net.http.HttpRequest.newBuilder(endpoint.resolve("/v1/admin/ranges/split"))
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body))
                    .header("authorization", "Bearer " + apiKey)
                    .header("content-type", "application/json")
                    .build();
            var resp = http.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200 || !resp.body().contains("\"activated\"")) {
                throw new IllegalStateException("pre-split failed: " + resp.body());
            }
        }
    }

    record RangeRoute(byte[] endExclusive, URI ownerUri) {}

    static byte[] hexToBytes16(String hex) {
        if (hex == null || hex.length() != 32) return null;
        byte[] out = new byte[16];
        for (int i = 0; i < 16; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    static URI mapOwnerToEndpoint(String ownerId, List<URI> eps) {
        if (ownerId != null) {
            for (int i = 0; i < eps.size(); i++) {
                String idxStr = String.valueOf(i + 1);
                if (ownerId.endsWith("node" + idxStr) || ownerId.endsWith("-" + idxStr)) {
                    return eps.get(i);
                }
            }
        }
        return eps.get(0);
    }

    static List<RangeRoute> resolveRangeRoutes(WhitewaterClient client, String fullFeed, List<URI> eps) {
        var exec = client.wcl("INSPECT PLACEMENT FOR FEED " + fullFeed + ";");
        var data = exec.results().get(0).data();
        var routesNode = data.path("range_map").path("routes");
        var assignsNode = data.path("range_assignments");
        if (!routesNode.isArray() || routesNode.isEmpty()) {
            URI ownerUri = mapOwnerToEndpoint(data.path("owner").asText(null), eps);
            return List.of(new RangeRoute(null, ownerUri));
        }
        var ownerByRange = new java.util.HashMap<Long, URI>();
        if (assignsNode.isArray()) {
            for (var a : assignsNode) {
                ownerByRange.put(a.path("range_id").asLong(),
                        mapOwnerToEndpoint(a.path("owner").asText(null), eps));
            }
        }
        var out = new ArrayList<RangeRoute>(routesNode.size());
        for (var r : routesNode) {
            long rId = r.path("range_id").asLong();
            var endNode = r.path("bounds").path("end_exclusive");
            byte[] endBytes = endNode.isTextual() ? hexToBytes16(endNode.asText()) : null;
            URI ownerUri = ownerByRange.getOrDefault(rId, eps.get(0));
            out.add(new RangeRoute(endBytes, ownerUri));
        }
        return out;
    }

    static int routeIndex(List<RangeRoute> routes, byte[] keyBytes) {
        if (routes.size() <= 1) return 0;
        byte[] token = dev.whitewater.internal.Wire.keyToken(keyBytes);
        for (int i = 0; i < routes.size(); i++) {
            byte[] end = routes.get(i).endExclusive();
            if (end == null || Arrays.compareUnsigned(token, end) < 0) {
                return i;
            }
        }
        return routes.size() - 1;
    }

    static byte[] fastKey(long idx) {
        byte[] out = new byte[16];
        out[0] = 'k'; out[1] = 'e'; out[2] = 'y'; out[3] = '-';
        long v = idx;
        for (int i = 15; i >= 4; i--) {
            out[i] = (byte) ('0' + (v % 10));
            v /= 10;
        }
        return out;
    }

    static byte[] buildSchemaPayload(int bytes) {
        String prefix = "{\"id\":\"ord-000001\",\"amount\":125.5,\"currency\":\"EUR\",\"pad\":\"";
        String suffix = "\"}";
        int padLen = Math.max(0, bytes - prefix.length() - suffix.length());
        StringBuilder sb = new StringBuilder(bytes);
        sb.append(prefix);
        for (int i = 0; i < padLen; i++) sb.append('a');
        sb.append(suffix);
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    static String resultJson(
            String mode, long records, int bytesPerRecord, double seconds,
            List<Long> latencyNanos, int writers, int batch, boolean schema) {
        double recordsPerSec = seconds > 0 ? records / seconds : 0;
        double mibPerSec = seconds > 0 ? records * (double) bytesPerRecord / seconds / 1048576.0 : 0;
        var json = new StringBuilder(String.format(
                java.util.Locale.ROOT,
                "{\"system\":\"whitewater-java\",\"mode\":\"%s\",\"records\":%d,"
                        + "\"record_bytes\":%d,\"schema\":%s,\"seconds\":%.3f,"
                        + "\"records_per_sec\":%.1f,\"mib_per_sec\":%.2f",
                mode, records, bytesPerRecord, schema, seconds, recordsPerSec, mibPerSec));
        if (!latencyNanos.isEmpty()) {
            var ordered = new ArrayList<>(latencyNanos);
            Collections.sort(ordered);
            java.util.function.DoubleFunction<Double> pct = q ->
                    ordered.get((int) Math.min(ordered.size() - 1,
                            Math.max(0, Math.round(q * (ordered.size() - 1))))) / 1e6;
            json.append(String.format(
                    java.util.Locale.ROOT,
                    ",\"p50_ms\":%.2f,\"p95_ms\":%.2f,\"p99_ms\":%.2f",
                    pct.apply(0.50), pct.apply(0.95), pct.apply(0.99)));
        }
        if (writers > 0) {
            json.append(String.format(java.util.Locale.ROOT,
                    ",\"writers\":%d,\"batch\":%d", writers, batch));
        }
        return json.append('}').toString();
    }
    public static void main(String[] args) throws Exception {
        int records = envInt("BENCH_RECORDS", 2000);
        int bytes = envInt("BENCH_BYTES", 1024);
        int writers = envInt("BENCH_WRITERS", 4);
        int batch = Math.max(1, envInt("BENCH_BATCH", 512));
        int ranges = Math.max(1, envInt("BENCH_RANGES", 1));
        int inFlight = Math.max(1, envInt("BENCH_IN_FLIGHT", 5));
        int pageLimit = Math.max(1, envInt("BENCH_PAGE_LIMIT", 16384));
        boolean useSchema = envInt("BENCH_SCHEMA", 0) != 0;
        boolean binaryWrites = "binary".equalsIgnoreCase(envStr("BENCH_WRITE_FORMAT", "binary"));
        boolean binaryReads = "binary".equalsIgnoreCase(envStr("BENCH_READ_FORMAT", "binary"));
        String mode = envStr("BENCH_MODE", "all");

        var client = WhitewaterClient.builder()
                .endpoints(endpoints().toArray(URI[]::new))
                .apiKey(envStr("WHITEWATER_API_KEY", "whitewater-local-development-admin-key"))
                .build();

        String suffix = String.valueOf(System.currentTimeMillis());
        String domainName = "jbench" + suffix.substring(suffix.length() - 10);
        String fullFeed = domainName + ".events";
        var script = new StringBuilder("CREATE DOMAIN ").append(domainName)
                .append("; CREATE FEED ").append(fullFeed).append("; ");
        for (int w = 0; w < writers; w++) {
            script.append("CREATE WRITER ").append(domainName).append(".benchw").append(w)
                    .append(" TO ").append(fullFeed).append("; ");
        }
        client.wcl(script.toString());
        Domain d = client.domain(domainName);
        if (ranges > 1) {
            preSplit(endpoints().get(0), envStr("WHITEWATER_API_KEY", "whitewater-local-development-admin-key"), fullFeed, ranges);
        }
        if (useSchema) {
            String schemaDef = "{\"type\":\"object\",\"required\":[\"id\",\"amount\",\"currency\",\"pad\"],"
                    + "\"properties\":{\"id\":{\"type\":\"string\",\"minLength\":3},"
                    + "\"amount\":{\"type\":\"number\",\"minimum\":0},"
                    + "\"currency\":{\"type\":\"string\",\"minLength\":3},"
                    + "\"pad\":{\"type\":\"string\"}},\"additionalProperties\":false}";
            d.updateSchema("events", schemaDef, SchemaTarget.MESSAGE, SchemaType.JSON, SchemaCompatibility.BACKWARD);
            client.schemas().setCacheTtl(Duration.ofSeconds(60));
        }

        Feed<String, byte[]> feed = d.feed("events", byte[].class);
        byte[] payload = useSchema ? buildSchemaPayload(bytes) : new byte[bytes];
        if (!useSchema) {
            Arrays.fill(payload, (byte) 0xAB);
        }

        if (mode.equals("write") || mode.equals("all")) {
            var latencies = new ConcurrentLinkedQueue<Long>();
            var errors = new CopyOnWriteArrayList<Throwable>();
            var acknowledged = new AtomicLong();
            var refused = new AtomicLong();
            int per = records / writers, extra = records % writers;
            var writerHandles = new ArrayList<Writer>(writers);
            for (int w = 0; w < writers; w++) {
                Writer raw = d.openDeclaredWriter("benchw" + w, "events");
                if (binaryWrites) {
                    raw.binaryAppends();
                }
                writerHandles.add(raw);
            }
            client.schemas().hasActiveSchema(fullFeed);
            Thread.sleep(300);
            var ioPool = java.util.concurrent.Executors.newFixedThreadPool(writers * inFlight);
            var threads = new ArrayList<Thread>();
            final List<RangeRoute> routes = resolveRangeRoutes(client, fullFeed, endpoints());
            long started = System.nanoTime();
            for (int w = 0; w < writers; w++) {
                final int share = per + (w < extra ? 1 : 0);
                final long offset = (long) w * records;
                final Writer rawWriter = writerHandles.get(w);
                Thread thread = new Thread(() -> {
                    Semaphore sem = new Semaphore(inFlight);
                    List<CompletableFuture<Void>> futures = new ArrayList<>();
                    int numRoutes = routes.size();
                    List<List<Writer.Record>> buckets = new ArrayList<>(numRoutes);
                    for (int r = 0; r < numRoutes; r++) buckets.add(new ArrayList<>(batch));
                    var tlr = java.util.concurrent.ThreadLocalRandom.current();
                    java.util.function.BiConsumer<Integer, List<Writer.Record>> flushBucket = (rIdx, recs) -> {
                        int count = recs.size();
                        List<Writer.Record> copy = new ArrayList<>(recs);
                        recs.clear();
                        URI ownerUri = routes.get(rIdx).ownerUri();
                        sem.acquireUninterruptibly();
                        long t0 = System.nanoTime();
                        CompletableFuture<Void> fut = CompletableFuture.runAsync(() -> {
                            try {
                                byte[] encodedPage = rawWriter.encodeBatch(copy);
                                boolean ok = false;
                                for (int attempt = 0; attempt < 5 && !ok; attempt++) {
                                    try {
                                        rawWriter.sendEncodedBatchOn(ownerUri, encodedPage);
                                        ok = true;
                                    } catch (Exception ex) {
                                        if (attempt == 4) {
                                            errors.add(ex);
                                        } else {
                                            try { Thread.sleep(100); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
                                        }
                                    }
                                }
                                latencies.add(System.nanoTime() - t0);
                                if (ok) {
                                    acknowledged.addAndGet(count);
                                } else {
                                    refused.addAndGet(count);
                                }
                            } finally {
                                sem.release();
                            }
                        }, ioPool);
                        futures.add(fut);
                    };
                    for (int i = 0; i < share; i++) {
                        long idx = offset + i;
                        byte[] keyBytes = fastKey(idx);
                        int rIdx = routeIndex(routes, keyBytes);
                        UUID reqId = new UUID((tlr.nextLong() & ~0xF000L) | 0x4000L, (tlr.nextLong() & ~(3L << 62)) | (2L << 62));
                        List<Writer.Record> b = buckets.get(rIdx);
                        b.add(new Writer.Record(reqId, keyBytes, payload, 1_700_000_000_000_000_000L + idx, null));
                        if (b.size() >= batch) flushBucket.accept(rIdx, b);
                    }
                    for (int r = 0; r < numRoutes; r++) {
                        if (!buckets.get(r).isEmpty()) flushBucket.accept(r, buckets.get(r));
                    }
                    for (var f : futures) {
                        f.join();
                    }
                });
                thread.start();
                threads.add(thread);
            }
            for (Thread thread : threads) {
                thread.join();
            }
            ioPool.shutdown();
            double seconds = (System.nanoTime() - started) / 1e9;
            long ackedRecords = acknowledged.get();
            String json = resultJson("write", ackedRecords, bytes, seconds,
                    new ArrayList<>(latencies), writers, batch, useSchema);
            json = json.substring(0, json.length() - 1) + String.format(
                    java.util.Locale.ROOT,
                    ",\"requested\":%d,\"refused\":%d,\"errors\":%d}",
                    records, refused.get(), errors.size());
            System.out.println("BENCH_RESULT " + json);
            if (!errors.isEmpty()) {
                errors.get(0).printStackTrace();
                throw new AssertionError("append errors during benchmark");
            }
        }

        if (mode.equals("read") || mode.equals("all")) {
            var readPool = java.util.concurrent.Executors.newFixedThreadPool(8);
            long started = System.nanoTime();
            long count = 0;
            long bytesRead = 0;
            Cursor cursor = null;
            if (binaryReads) {
                record PageHeader(int count, Cursor nextCur, java.io.InputStream stream) {}
                java.util.function.Function<Cursor, CompletableFuture<PageHeader>> startPage = cur ->
                        CompletableFuture.supplyAsync(() -> {
                            try {
                                var in = feed.fetchBinaryStream(cur, pageLimit);
                                byte[] hdr = in.readNBytes(8);
                                if (hdr.length < 8) { in.close(); return new PageHeader(0, null, in); }
                                var le = java.nio.ByteBuffer.wrap(hdr).order(java.nio.ByteOrder.LITTLE_ENDIAN);
                                int c = le.getInt();
                                int nLen = le.getInt();
                                if (c <= 0) { in.close(); return new PageHeader(0, null, in); }
                                byte[] nb = nLen > 0 ? in.readNBytes(nLen) : new byte[0];
                                Cursor nc = nb.length > 0 ? Cursor.of(new String(nb, StandardCharsets.ISO_8859_1)) : null;
                                return new PageHeader(c, nc, in);
                            } catch (Exception ex) {
                                throw new RuntimeException(ex);
                            }
                        }, readPool);
                var decodeFutures = new ArrayList<CompletableFuture<Long>>();
                CompletableFuture<PageHeader> curFut = startPage.apply(null);
                while (count < records && curFut != null) {
                    PageHeader ph = curFut.join();
                    if (ph.count() <= 0) break;
                    CompletableFuture<PageHeader> nextFut = (ph.nextCur() != null && !ph.nextCur().equals(cursor) && (count + ph.count()) < records)
                            ? startPage.apply(ph.nextCur()) : null;
                    final int pc = ph.count();
                    final var inStream = ph.stream();
                    decodeFutures.add(CompletableFuture.supplyAsync(() -> {
                        try (inStream) {
                            byte[] tail = new byte[pc * (bytes + 180)];
                            int filled = 0;
                            while (filled < tail.length) {
                                int n = inStream.read(tail, filled, tail.length - filled);
                                if (n < 0) break;
                                filled += n;
                            }
                            java.nio.ByteBuffer buf = java.nio.ByteBuffer.wrap(tail, 0, filled);
                            int pos = 0;
                            long b = 0;
                            for (int i = 0; i < pc; i++) {
                                buf.order(java.nio.ByteOrder.LITTLE_ENDIAN);
                                int curLen = buf.getInt(pos);
                                pos += 4 + curLen;
                                int frameLen = buf.getInt(pos);
                                pos += 4;
                                buf.order(java.nio.ByteOrder.BIG_ENDIAN);
                                b += Integer.toUnsignedLong(buf.getInt(pos + 68));
                                pos += frameLen;
                            }
                            return b;
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }, readPool));
                    count += pc;
                    cursor = ph.nextCur();
                    curFut = nextFut;
                }
                for (var df : decodeFutures) {
                    bytesRead += df.join();
                }
                readPool.shutdown();
            } else {
                while (count < records) {
                    var page = feed.fetch(cursor, pageLimit);
                    if (page.records().isEmpty()) {
                        break;
                    }
                    count += page.records().size();
                    for (var message : page.records()) {
                        bytesRead += message.value() == null ? 0 : message.value().length;
                    }
                    if (page.nextCursor() == null || page.nextCursor().equals(cursor)) {
                        break;
                    }
                    cursor = page.nextCursor();
                }
            }
            double seconds = (System.nanoTime() - started) / 1e9;
            int perRecord = count > 0 ? (int) (bytesRead / count) : bytes;
            String json = resultJson("read", count, perRecord, seconds,
                    List.of(), 0, 0, useSchema);
            System.out.println("BENCH_RESULT " + json);
        }

        client.close();
        System.out.println("BENCH PASSED");
    }
}
