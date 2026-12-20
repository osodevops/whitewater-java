import dev.whitewater.Feed;
import dev.whitewater.FeedReader;
import dev.whitewater.FeedWriter;
import dev.whitewater.WhitewaterClient;
import dev.whitewater.model.AppendResult;

import java.math.BigInteger;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures what an application gets from the documented Java API — no
 * hand-rolled routing, encoding, or frame skipping. Writes go through
 * {@code feed.writer(name).write(key, value)}; reads drain a durable
 * {@code feed.reader(name, capacity)} and decode every record.
 *
 * <p>Env: {@code WHITEWATER_ENDPOINTS}, {@code BENCH_RECORDS} (default
 * 100000), {@code BENCH_BYTES} (1024), {@code BENCH_WRITERS} (8),
 * {@code BENCH_RANGES} (1), {@code BENCH_CAPACITY} (2048),
 * {@code BENCH_WARMUP} (20000 untimed writes), {@code BENCH_BATCH} (SDK
 * default 256), {@code BENCH_IN_FLIGHT} (SDK default 4), {@code BENCH_JSON}
 * (1 = {@code jsonAppends()}; default is binary), {@code BENCH_READ_MODE}
 * ({@code durable} default, or {@code temporary} for ad-hoc
 * {@code feed.fetchBinary} with full CRC + decode), {@code BENCH_READ_LOOP}
 * ({@code fetch+ack} for the two-call durable loop; default
 * {@code fetchAndAck}), {@code BENCH_MODE} (write|read|all). Writers open
 * eagerly before timing. Prints one {@code BENCH_RESULT} JSON line per phase.
 */
public class IdiomaticBench {

    static int envInt(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value.trim());
    }

    static List<URI> endpoints() {
        String raw = System.getenv().getOrDefault("WHITEWATER_ENDPOINTS",
                "http://localhost:7771,http://localhost:7772,http://localhost:7773");
        return Arrays.stream(raw.split("[,;]")).map(String::trim).filter(s -> !s.isEmpty())
                .map(s -> URI.create(s.contains("://") ? s : "http://" + s)).toList();
    }

    static void preSplit(URI endpoint, String apiKey, String feed, int ranges) throws Exception {
        BigInteger two128 = BigInteger.ONE.shiftLeft(128);
        var http = java.net.http.HttpClient.newHttpClient();
        for (int index = 1; index < ranges; index++) {
            String token = String.format("%032x",
                    two128.multiply(BigInteger.valueOf(index)).divide(BigInteger.valueOf(ranges)));
            String body = String.format("{\"request_id\":\"%s\",\"feed\":\"%s\",\"split_at\":\"%s\"}",
                    UUID.randomUUID(), feed, token);
            var req = java.net.http.HttpRequest.newBuilder(endpoint.resolve("/v1/admin/ranges/split"))
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body))
                    .header("authorization", "Bearer " + apiKey)
                    .header("content-type", "application/json").build();
            var resp = http.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200 || !resp.body().contains("\"activated\"")) {
                throw new IllegalStateException("pre-split failed: " + resp.body());
            }
        }
    }

    static double pct(long[] sorted, double p) {
        if (sorted.length == 0) return 0;
        return sorted[Math.min(sorted.length - 1, (int) Math.ceil(p * sorted.length) - 1)] / 1e6;
    }

    public static void main(String[] args) throws Exception {
        int records = envInt("BENCH_RECORDS", 100_000);
        int bytes = envInt("BENCH_BYTES", 1024);
        int writers = envInt("BENCH_WRITERS", 8);
        int ranges = Math.max(1, envInt("BENCH_RANGES", 1));
        int capacity = envInt("BENCH_CAPACITY", 2048);
        String mode = System.getenv().getOrDefault("BENCH_MODE", "all");
        String apiKey = System.getenv().getOrDefault("WHITEWATER_API_KEY",
                "whitewater-local-development-admin-key");

        var client = WhitewaterClient.builder()
                .endpoints(endpoints().toArray(URI[]::new)).apiKey(apiKey).build();
        String suffix = String.valueOf(System.currentTimeMillis());
        String domainName = "ibench" + suffix.substring(suffix.length() - 9);
        client.wcl("CREATE DOMAIN " + domainName + "; CREATE FEED " + domainName + ".events;");
        if (ranges > 1) {
            preSplit(endpoints().get(0), apiKey, domainName + ".events", ranges);
        }
        Feed<String, byte[]> feed = client.domain(domainName).feed("events", byte[].class);
        byte[] payload = new byte[bytes];
        Arrays.fill(payload, (byte) 0xAB);

        if (mode.equals("write") || mode.equals("all")) {
            var handles = new ArrayList<FeedWriter<String, byte[]>>();
            int batch = envInt("BENCH_BATCH", 0);
            int inFlight = envInt("BENCH_IN_FLIGHT", 0);
            for (int w = 0; w < writers; w++) {
                var builder = client.domain(domainName).createWriter(feed).writerId("w" + w);
                if (batch > 0) builder.maxBatchRecords(batch);
                if (inFlight > 0) builder.maxInFlight(inFlight);
                if ("1".equals(System.getenv("BENCH_JSON"))) {
                    builder.jsonAppends();
                }
                handles.add(builder.open());
            }
            int warmup = envInt("BENCH_WARMUP", 20_000);
            var warm = new ArrayList<CompletableFuture<AppendResult>>();
            for (int i = 0; i < warmup; i++) {
                warm.add(handles.get(i % writers).write("warm" + i, payload));
            }
            warm.forEach(CompletableFuture::join);
            var latencies = new ConcurrentLinkedQueue<Long>();
            var failed = new AtomicLong();
            var futures = new ConcurrentLinkedQueue<CompletableFuture<AppendResult>>();
            long started = System.nanoTime();
            var threads = new ArrayList<Thread>();
            for (int w = 0; w < writers; w++) {
                final FeedWriter<String, byte[]> writer = handles.get(w);
                final int share = records / writers + (w < records % writers ? 1 : 0);
                final int base = w * (records / writers + 1);
                Thread t = new Thread(() -> {
                    for (int i = 0; i < share; i++) {
                        long t0 = System.nanoTime();
                        futures.add(writer.write("k" + (base + i), payload).whenComplete((r, e) -> {
                            latencies.add(System.nanoTime() - t0);
                            if (e != null) failed.incrementAndGet();
                        }));
                    }
                });
                t.start();
                threads.add(t);
            }
            for (Thread t : threads) t.join();
            for (var f : futures) {
                try { f.join(); } catch (RuntimeException ignored) { }
            }
            double seconds = (System.nanoTime() - started) / 1e9;
            for (var h : handles) h.close();
            long[] lat = latencies.stream().mapToLong(Long::longValue).sorted().toArray();
            System.out.printf(Locale.ROOT,
                    "BENCH_RESULT {\"phase\":\"write\",\"records\":%d,\"failed\":%d,\"seconds\":%.3f,"
                            + "\"records_per_sec\":%.1f,\"mib_per_sec\":%.2f,\"p50_ms\":%.1f,\"p99_ms\":%.1f}%n",
                    records, failed.get(), seconds, records / seconds,
                    records * (double) bytes / seconds / (1 << 20), pct(lat, 0.50), pct(lat, 0.99));
            if (failed.get() > 0) throw new AssertionError(failed.get() + " writes failed");
        }

        if (mode.equals("read") || mode.equals("all")) {
            long count = 0;
            long payloadBytes = 0;
            boolean temporary = "temporary".equals(System.getenv("BENCH_READ_MODE"));
            long started = System.nanoTime();
            if (temporary) {
                dev.whitewater.model.Cursor after = null;
                while (count < records) {
                    var page = feed.fetchBinary(after, capacity);
                    if (page.records().isEmpty()) break;
                    for (var m : page.records()) {
                        count++;
                        payloadBytes += m.value().length;
                    }
                    after = page.nextCursor();
                    if (after == null) break;
                }
            } else {
                try (FeedReader<String, byte[]> reader = feed.reader("r" + suffix.substring(suffix.length() - 6), capacity)) {
                    boolean piggyback = !"fetch+ack".equals(System.getenv("BENCH_READ_LOOP"));
                    while (count < records) {
                        var page = piggyback ? reader.fetchAndAck() : reader.fetch();
                        if (page.records().isEmpty()) break;
                        for (var m : page.records()) {
                            count++;
                            payloadBytes += m.value().length;
                        }
                        if (!piggyback) reader.ack();
                    }
                }
            }
            double seconds = (System.nanoTime() - started) / 1e9;
            System.out.printf(Locale.ROOT,
                    "BENCH_RESULT {\"phase\":\"read\",\"records\":%d,\"seconds\":%.3f,"
                            + "\"records_per_sec\":%.1f,\"mib_per_sec\":%.2f}%n",
                    count, seconds, count / seconds, payloadBytes / seconds / (1 << 20));
            if (count < records) throw new AssertionError("read " + count + " of " + records);
        }
        client.close();
    }
}
