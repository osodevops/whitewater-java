package dev.whitewater;

import dev.whitewater.testing.FakeRiverbed;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Durable Reader sessions: piggybacked acks, session affinity, and failover. */
class ReaderRoundTripTest {

    private FakeRiverbed riverbed;
    private WhitewaterClient client;

    @BeforeEach
    void setUp() throws Exception {
        riverbed = FakeRiverbed.start();
        client = riverbed.client();
        try (var writer = client.domain("orders").feed("events", String.class).writer("orders.ingest")) {
            for (int i = 0; i < 6; i++) {
                writer.write("k-" + i, "v-" + i).get(10, TimeUnit.SECONDS);
            }
        }
    }

    @AfterEach
    void tearDown() {
        client.close();
        riverbed.close();
    }

    @Test
    void fetchAndAckFoldsThePreviousPageAckIntoOneRoundTrip() {
        try (var reader = client.domain("orders").feed("events", String.class).reader("orders.audit", 2)) {
            assertEquals(2, reader.fetchAndAck().records().size());
            assertEquals(0, riverbed.readerProgress("orders.audit"), "nothing acked before processing");

            int before = riverbed.requests();
            assertEquals(2, reader.fetchAndAck().records().size());
            assertEquals(before + 1, riverbed.requests(), "ack + fetch must be one request");
            assertEquals(2, riverbed.readerProgress("orders.audit"));

            assertEquals(2, reader.fetchAndAck().records().size());
            assertTrue(reader.fetchAndAck().records().isEmpty());
            assertEquals(6, riverbed.readerProgress("orders.audit"), "the empty fetch acks the last page");
            assertNotNull(reader.acknowledgedCursor());

            int idle = riverbed.requests();
            assertTrue(reader.fetchAndAck().records().isEmpty());
            assertEquals(idle + 1, riverbed.requests());
            assertEquals(6, riverbed.readerProgress("orders.audit"), "nothing new to ack");
        }
    }

    @Test
    void forEachAcksEveryHandledPageWithoutSeparateAckCalls() throws Exception {
        try (var reader = client.domain("orders").feed("events", String.class).reader("orders.audit", 2)) {
            var seen = new java.util.ArrayList<String>();
            reader.forEachWhile(m -> {
                seen.add(m.value());
                return seen.size() < 6;     // stop on the last record: that page stays unacked
            });
            assertEquals(6, seen.size());
            assertEquals(4, riverbed.readerProgress("orders.audit"),
                    "fully handled pages are acked; the stopped page replays");
        }
    }

    @Test
    void sessionFailsOverFromAnUnreachableNodeWithTheIdenticalRequest() {
        URI dead = URI.create("http://127.0.0.1:1");
        try (var failover = WhitewaterClient.builder()
                .endpoints(dead, riverbed.endpoint()).apiKey("test-key").build();
             var reader = failover.domain("orders").feed("events", String.class).reader("orders.audit", 3)) {
            assertEquals(riverbed.endpoint(), reader.raw().endpoint(), "re-pinned off the dead Node");
            assertEquals(3, reader.fetchAndAck().records().size());
            assertEquals(3, reader.fetchAndAck().records().size());
            assertEquals(3, riverbed.readerProgress("orders.audit"));
        }
    }

    @Test
    void roundRobinCallsSkipAnUnreachableNode() {
        URI dead = URI.create("http://127.0.0.1:1");
        try (var failover = WhitewaterClient.builder()
                .endpoints(dead, riverbed.endpoint()).apiKey("test-key").build()) {
            for (int i = 0; i < 4; i++) {
                assertNotNull(failover.wcl("SHOW FEEDS;"), "call " + i + " must not land on the dead Node");
            }
        }
    }

    @Test
    void managedSubscriptionAcksEveryHandledPageIncludingTheLastOnStop() throws Exception {
        var handled = new java.util.concurrent.atomic.AtomicInteger();
        var sub = client.domain("orders").subscribe("orders.audit", "events",
                dev.whitewater.model.ReaderStart.beginning(), records -> handled.addAndGet(records.size()));
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (handled.get() < 6 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(6, handled.get());
        } finally {
            sub.close();
        }
        assertEquals(6, riverbed.readerProgress("orders.audit"),
                "the final handled page's piggybacked ack is flushed on stop");
    }

    @Test
    void writerBuilderOptsIntoBinaryAppends() throws Exception {
        try (var writer = client.domain("orders").createWriter(
                client.domain("orders").feed("events", String.class))
                .writerId("binary").binaryAppends().maxInFlight(2).open()) {
            assertEquals(2, writer.maxInFlight());
        }
    }
}
