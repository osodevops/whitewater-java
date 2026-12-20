package dev.whitewater;

import dev.whitewater.model.ReaderStart;
import dev.whitewater.testing.FakeRiverbed;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Wire defaults: binary appends, identity-based owner routing, route refresh, page size. */
class WireDefaultsTest {

    private FakeRiverbed riverbed;
    private WhitewaterClient client;

    @BeforeEach
    void setUp() {
        riverbed = FakeRiverbed.start();
        client = riverbed.client();
    }

    @AfterEach
    void tearDown() {
        client.close();
        riverbed.close();
    }

    @Test
    void writesUseBinaryFramesByDefaultAndGoOwnerDirectByIdentity() throws Exception {
        try (var writer = client.domain("orders").feed("events", String.class).writer("orders.ingest")) {
            writer.write("k", "v").get(10, TimeUnit.SECONDS);
            assertEquals(1, writer.raw().routeCount());
        }
        assertTrue(riverbed.binaryAppendBatches() > 0, "binary FSA1 is the default wire form");
        assertEquals(1, riverbed.feedSize("orders.events"));
        var transport = client.transport();
        assertEquals(riverbed.endpoint(), transport.endpointForNode("fake-0"),
                "an owner maps to the endpoint that reported its storage_node_id");
        assertNull(transport.endpointForNode("whitewater-node1"),
                "a name that merely looks like an endpoint is never guessed");
    }

    @Test
    void jsonAppendsStayAvailableAsAnOptOut() throws Exception {
        try (var writer = client.domain("orders").createWriter(
                client.domain("orders").feed("events", String.class)).writerId("json").jsonAppends().open()) {
            writer.write("k", "v").get(10, TimeUnit.SECONDS);
        }
        assertEquals(0, riverbed.binaryAppendBatches());
        assertEquals(1, riverbed.feedSize("orders.events"));
    }

    @Test
    void aBinaryReplyAdvertisingNewRoutesRefreshesTheTable() throws Exception {
        try (var writer = client.domain("orders").feed("events", String.class).writer("orders.ingest")) {
            writer.write("k1", "v1").get(10, TimeUnit.SECONDS);
            assertEquals(1, writer.raw().routeEpoch());
            riverbed.moveRanges();
            writer.write("k2", "v2").get(10, TimeUnit.SECONDS);
            assertEquals(2, writer.raw().routeEpoch(), "x-whitewater-route-epoch triggered a refresh");
        }
        assertEquals(2, riverbed.feedSize("orders.events"));
    }

    @Test
    void alreadyExistsIsDecidedByCodeNotLooseText() {
        assertTrue(new WhitewaterException.Refused(400, "resource.exists", "anything").isAlreadyExists());
        assertFalse(new WhitewaterException.Refused(400, "conflict", "resource already exists: x").isAlreadyExists(),
                "a code decides; the message is not consulted");
        assertTrue(new WhitewaterException.Refused(400, null, "resource already exists: Feed a.b").isAlreadyExists(),
                "servers before the code: exact server prefix only");
        assertFalse(new WhitewaterException.Refused(400, null, "acknowledgement exists but mismatched").isAlreadyExists());
    }

    @Test
    void subscriptionsOpenWithTheDefaultPageSize() throws Exception {
        assertEquals(1000, Reader.DEFAULT_MAX_PAGE_SIZE);
        try (var sub = client.domain("orders").subscribe("orders.audit", "events", ReaderStart.beginning(), batch -> { })) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (riverbed.readerCapacity("orders.audit") < 0 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(Reader.DEFAULT_MAX_PAGE_SIZE, riverbed.readerCapacity("orders.audit"));
        }
    }
}
