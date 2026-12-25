package dev.whitewater.internal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.whitewater.WhitewaterException;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Minimal JSON-over-HTTP transport: round-robins the configured Node
 * endpoints, attaches the bearer key, and maps (status, code) to typed
 * exceptions. Wire serialization lives here and nowhere else.
 */
public final class Transport {

    private static final ObjectMapper JSON = new ObjectMapper()
            .setPropertyNamingStrategy(
                    com.fasterxml.jackson.databind.PropertyNamingStrategies.SNAKE_CASE);
    public static ObjectMapper json() {
        return JSON;
    }

    private final List<URI> endpoints;
    private final String apiKey;
    private final HttpClient http;

    private HttpClient http() {
        return http;
    }
    private final AtomicInteger next = new AtomicInteger();
    /** storage_node_id -> the configured endpoint that reported it on /health. */
    private final java.util.Map<String, URI> nodeIdentities = new java.util.concurrent.ConcurrentHashMap<>();
    private volatile long identitiesProbedAtNs;
    private static final long IDENTITY_REPROBE_NS = Duration.ofSeconds(30).toNanos();
    private final dev.whitewater.schema.SchemaRegistry schemaRegistry =
            new dev.whitewater.schema.SchemaRegistry(this);

    public dev.whitewater.schema.SchemaRegistry schemaRegistry() {
        return schemaRegistry;
    }

    public Transport(List<URI> endpoints, String apiKey, Duration timeout) {
        this(endpoints, apiKey, timeout, null);
    }

    public Transport(List<URI> endpoints, String apiKey, Duration timeout, String tlsCaPem) {
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException("at least one endpoint is required");
        }
        this.endpoints = List.copyOf(endpoints);
        this.apiKey = apiKey;
        HttpClient.Builder builder = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(timeout);
        if (tlsCaPem != null && !tlsCaPem.isBlank()) {
            builder.sslContext(buildSslContextFromPem(tlsCaPem));
        }
        this.http = builder.build();
    }

    public static javax.net.ssl.SSLContext buildSslContextFromPem(String pem) {
        if (pem == null || pem.isBlank()) {
            throw new IllegalArgumentException("TLS CA PEM must not be blank");
        }
        try {
            var factory = java.security.cert.CertificateFactory.getInstance("X.509");
            var certs = factory.generateCertificates(
                    new java.io.ByteArrayInputStream(pem.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            if (certs.isEmpty()) {
                throw new IllegalArgumentException("TLS CA PEM contains no X.509 certificates");
            }
            var ks = java.security.KeyStore.getInstance(java.security.KeyStore.getDefaultType());
            ks.load(null, null);
            int idx = 0;
            for (var cert : certs) {
                ks.setCertificateEntry("whitewater-ca-" + (idx++), cert);
            }
            var tmf = javax.net.ssl.TrustManagerFactory.getInstance(
                    javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            var ctx = javax.net.ssl.SSLContext.getInstance("TLS");
            ctx.init(null, tmf.getTrustManagers(), null);
            return ctx;
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid TLS CA PEM: " + e.getMessage(), e);
        }
    }

    private URI endpoint() {
        return endpoints.get(Math.floorMod(next.getAndIncrement(), endpoints.size()));
    }

    public JsonNode get(String path) {
        return roundTrip(() -> HttpRequest.newBuilder(endpoint().resolve(path))
                .GET()
                .header("authorization", "Bearer " + apiKey)
                .header("accept", "application/json")
                .timeout(Duration.ofSeconds(60))
                .build());
    }

    public JsonNode post(String path, JsonNode body) {
        return roundTrip(() -> {
            try {
                return HttpRequest.newBuilder(endpoint().resolve(path))
                        .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)))
                        .header("authorization", "Bearer " + apiKey)
                        .header("content-type", "application/json")
                        .header("accept", "application/json")
                        .timeout(Duration.ofSeconds(60))
                        .build();
            } catch (IOException e) {
                throw new IllegalStateException("request serialization failed", e);
            }
        });
    }

    public URI nextEndpoint() {
        return endpoint();
    }

    /**
     * The configured endpoint whose {@code GET /health} reports
     * {@code storageNodeId} — how a range {@code owner} from the routes
     * table maps to an address this client can reach. Null when no
     * configured endpoint reports it; the caller then sends to any Node,
     * which forwards. Probes lazily, at most once per 30s.
     */
    public URI endpointForNode(String storageNodeId) {
        if (storageNodeId == null || storageNodeId.isEmpty()) {
            return null;
        }
        URI known = nodeIdentities.get(storageNodeId);
        if (known != null) {
            return known;
        }
        synchronized (nodeIdentities) {
            known = nodeIdentities.get(storageNodeId);
            long probed = identitiesProbedAtNs;
            if (known == null && (probed == 0 || System.nanoTime() - probed >= IDENTITY_REPROBE_NS)) {
                probeIdentities();
                identitiesProbedAtNs = System.nanoTime();
                known = nodeIdentities.get(storageNodeId);
            }
        }
        return known;
    }

    private void probeIdentities() {
        for (URI endpoint : endpoints) {
            try {
                HttpRequest request = HttpRequest.newBuilder(endpoint.resolve("/health"))
                        .GET()
                        .header("authorization", "Bearer " + apiKey)
                        .header("accept", "application/json")
                        .timeout(Duration.ofSeconds(5))
                        .build();
                HttpResponse<byte[]> response = http().send(request, HttpResponse.BodyHandlers.ofByteArray());
                if (response.statusCode() / 100 == 2) {
                    String id = parse(response.body()).path("storage_node_id").asText("");
                    if (!id.isEmpty()) {
                        nodeIdentities.put(id, endpoint);
                    }
                }
            } catch (IOException unreachable) {
                // An unreachable Node simply stays unmapped until the next probe.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    public List<URI> endpoints() {
        return endpoints;
    }

    public JsonNode postOn(URI target, String path, JsonNode body) {
        return roundTrip(() -> {
            try {
                return HttpRequest.newBuilder(target.resolve(path))
                        .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)))
                        .header("authorization", "Bearer " + apiKey)
                        .header("content-type", "application/json")
                        .header("accept", "application/json")
                        .timeout(Duration.ofSeconds(60))
                        .build();
            } catch (IOException e) {
                throw new IllegalStateException("request serialization failed", e);
            }
        });
    }

    public JsonNode postBinary(String path, byte[] body) {
        return roundTrip(() -> HttpRequest.newBuilder(endpoint().resolve(path))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .header("authorization", "Bearer " + apiKey)
                .header("content-type", "application/vnd.whitewater.frames")
                .header("accept", "application/json")
                .timeout(Duration.ofSeconds(60))
                .build());
    }

    /** A binary append reply plus the Feed route epoch the Node reported. */
    public record BinaryReply(byte[] body, long routeEpoch) {}

    /** {@link #postBinaryFrames} that also returns {@code x-whitewater-route-epoch}. */
    public BinaryReply postBinaryFramesReply(URI target, String path, byte[] body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(target.resolve(path))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .header("authorization", "Bearer " + apiKey)
                    .header("content-type", "application/vnd.whitewater.frames")
                    .header("accept", "application/vnd.whitewater.frames")
                    .timeout(Duration.ofSeconds(60))
                    .build();
            HttpResponse<byte[]> response = http().send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() / 100 != 2) {
                throw mapError(response.statusCode(), parse(response.body()));
            }
            long epoch = response.headers().firstValue("x-whitewater-route-epoch")
                    .map(value -> {
                        try {
                            return Long.parseLong(value.trim());
                        } catch (NumberFormatException e) {
                            return 0L;
                        }
                    })
                    .orElse(0L);
            return new BinaryReply(response.body(), epoch);
        } catch (IOException e) {
            throw new WhitewaterException.Unavailable(0, null, "Node unreachable: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WhitewaterException.Unavailable(0, null, "interrupted while awaiting response");
        }
    }

    public byte[] postBinaryFrames(URI target, String path, byte[] body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(target.resolve(path))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .header("authorization", "Bearer " + apiKey)
                    .header("content-type", "application/vnd.whitewater.frames")
                    .header("accept", "application/vnd.whitewater.frames")
                    .timeout(Duration.ofSeconds(60))
                    .build();
            HttpResponse<byte[]> response = http().send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() / 100 == 2) {
                return response.body();
            }
            throw mapError(response.statusCode(), parse(response.body()));
        } catch (IOException e) {
            throw new WhitewaterException.Unavailable(0, null,
                    "Node unreachable: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WhitewaterException.Unavailable(0, null, "interrupted while awaiting response");
        }
    }

    public byte[] postFramePage(String path, JsonNode body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(endpoint().resolve(path))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)))
                    .header("authorization", "Bearer " + apiKey)
                    .header("content-type", "application/json")
                    .header("accept", "application/vnd.whitewater.frames")
                    .timeout(Duration.ofSeconds(60))
                    .build();
            HttpResponse<byte[]> response = http().send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() / 100 == 2) {
                return response.body();
            }
            throw mapError(response.statusCode(), parse(response.body()));
        } catch (IOException e) {
            throw new WhitewaterException.Unavailable(0, null,
                    "Node unreachable: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WhitewaterException.Unavailable(0, null, "interrupted while awaiting response");
        }
    }

    /**
     * A 2xx reply to a request that offered {@code application/vnd.whitewater.frames}:
     * the Node either honoured it ({@link #frames()}) or answered JSON.
     */
    public record FrameReply(byte[] body, boolean frames, java.net.http.HttpHeaders headers) {
        public JsonNode json() {
            return parse(body);
        }

        public String header(String name) {
            return headers.firstValue(name).orElse(null);
        }
    }

    /** POST a JSON body to {@code target}, preferring a binary frames reply. */
    public FrameReply postFramesOn(URI target, String path, JsonNode body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(target.resolve(path))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)))
                    .header("authorization", "Bearer " + apiKey)
                    .header("content-type", "application/json")
                    .header("accept", "application/vnd.whitewater.frames, application/json")
                    .timeout(Duration.ofSeconds(60))
                    .build();
            HttpResponse<byte[]> response = http().send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() / 100 != 2) {
                throw mapError(response.statusCode(), parse(response.body()));
            }
            boolean frames = response.headers().firstValue("content-type")
                    .map(type -> type.startsWith("application/vnd.whitewater.frames"))
                    .orElse(false);
            return new FrameReply(response.body(), frames, response.headers());
        } catch (IOException e) {
            throw new WhitewaterException.Unavailable(0, null, "Node unreachable: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WhitewaterException.Unavailable(0, null, "interrupted while awaiting response");
        }
    }

    /** One HTTP exchange as status + parsed body, without error mapping. */
    public record Reply(int status, JsonNode body) {}

    /**
     * Send a request and return the raw {@link Reply} instead of mapping
     * non-2xx responses to typed exceptions. Conformance-style callers that
     * must observe the wire status (e.g. {@code error_status} assertions)
     * use this; application code should prefer {@link #get}/{@link #post}.
     */
    public Reply exchange(String method, String path, JsonNode body) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint().resolve(path))
                .method(method, body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : publish(body))
                .header("authorization", "Bearer " + apiKey)
                .header("accept", "application/json")
                .timeout(Duration.ofSeconds(60));
        if (body != null) {
            builder.header("content-type", "application/json");
        }
        HttpResponse<byte[]> response;
        try {
            response = http().send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException e) {
            throw new WhitewaterException.Unavailable(0, null,
                    "Node unreachable: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WhitewaterException.Unavailable(0, null, "interrupted while awaiting response");
        }
        return new Reply(response.statusCode(), parse(response.body()));
    }

    private static HttpRequest.BodyPublisher publish(JsonNode body) {
        try {
            return HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body));
        } catch (IOException e) {
            throw new IllegalStateException("request serialization failed", e);
        }
    }

    /**
     * One exchange; a supplier that picks {@link #endpoint()} per call fails
     * over to the next Node when the connection itself could not be made
     * (refused / connect timeout) — the request never reached a Node, so the
     * retry cannot double-apply.
     */
    private JsonNode roundTrip(java.util.function.Supplier<HttpRequest> requestSupplier) {
        HttpResponse<byte[]> response;
        try {
            response = sendWithConnectFailover(requestSupplier);
        } catch (IOException e) {
            throw new WhitewaterException.Unavailable(0, null,
                    "Node unreachable: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WhitewaterException.Unavailable(0, null, "interrupted while awaiting response");
        }
        JsonNode body = parse(response.body());
        if (response.statusCode() / 100 == 2) {
            return body;
        }
        throw mapError(response.statusCode(), body);
    }

    private HttpResponse<byte[]> sendWithConnectFailover(java.util.function.Supplier<HttpRequest> requestSupplier)
            throws IOException, InterruptedException {
        HttpRequest request = requestSupplier.get();
        for (int attempt = 1; ; attempt++) {
            try {
                return http().send(request, HttpResponse.BodyHandlers.ofByteArray());
            } catch (java.net.ConnectException | java.net.http.HttpConnectTimeoutException e) {
                if (attempt >= endpoints.size()) {
                    throw e;
                }
                HttpRequest next = requestSupplier.get();
                if (next.uri().equals(request.uri())) {
                    throw e;            // a pinned target: no other Node to try
                }
                request = next;
            }
        }
    }

    private static JsonNode parse(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return JSON.nullNode();
        }
        try {
            return JSON.readTree(bytes);
        } catch (IOException e) {
            return JSON.nullNode();
        }
    }

    /** Map a non-2xx {@link Reply} to the typed exception it represents. */
    public static WhitewaterException mapError(int status, JsonNode body) {
        String message = body.path("error").asText("http " + status);
        String code = body.hasNonNull("code") ? body.get("code").asText() : null;
        if (code != null) {
            switch (code) {
                case "stale_epoch" -> {
                    return new WhitewaterException.StaleSession(status, code, message);
                }
                case "lease.busy", "lease.stale_lease", "lease.capacity" -> {
                    return new WhitewaterException.LeaseConflict(status, code, message);
                }
            }
        }
        if (status == 409) {
            return new WhitewaterException.Conflict(status, code, message);
        }
        if (status == 503 || status == 0) {
            return new WhitewaterException.Unavailable(status, code, message);
        }
        if (status >= 500) {
            return new WhitewaterException.AmbiguousResult(status, code, message);
        }
        return new WhitewaterException.Refused(status, code, message);
    }
    public java.util.concurrent.CompletableFuture<byte[]> postBinaryFramesAsync(URI target, String path, byte[] body) {
        HttpRequest request = HttpRequest.newBuilder(target.resolve(path))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .header("authorization", "Bearer " + apiKey)
                .header("content-type", "application/vnd.whitewater.frames")
                .header("accept", "application/vnd.whitewater.frames")
                .timeout(Duration.ofSeconds(60))
                .build();
        return http().sendAsync(request, HttpResponse.BodyHandlers.ofByteArray())
                .thenApply(response -> {
                    if (response.statusCode() / 100 == 2) {
                        return response.body();
                    }
                    throw mapError(response.statusCode(), parse(response.body()));
                });
    }
    public java.io.InputStream postFramePageStream(String path, JsonNode body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(endpoint().resolve(path))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)))
                    .header("authorization", "Bearer " + apiKey)
                    .header("content-type", "application/json")
                    .header("accept", "application/vnd.whitewater.frames")
                    .timeout(Duration.ofSeconds(60))
                    .build();
            HttpResponse<java.io.InputStream> response = http().send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() / 100 == 2) {
                return response.body();
            }
            byte[] errBytes = response.body().readAllBytes();
            throw mapError(response.statusCode(), parse(errBytes));
        } catch (IOException e) {
            throw new WhitewaterException.Unavailable(0, null,
                    "Node unreachable: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WhitewaterException.Unavailable(0, null, "interrupted while awaiting response");
        }
    }
}
