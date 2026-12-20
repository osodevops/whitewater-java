package dev.whitewater.internal;

import dev.whitewater.WhitewaterException;
import dev.whitewater.model.Cursor;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.zip.CRC32;

import static org.junit.jupiter.api.Assertions.*;

/** Binary fetch pages decode every stored frame version and fail closed on corruption. */
class FramePageDecoderTest {

    // Produced by lz4_flex 0.13.1 (the server's compressor).
    private static final byte[] A_PLAIN = HexFormat.of().parseHex("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2021222324252627abababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababababab6465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b");
    private static final byte[] A_LZ4 = HexFormat.of().parseHex("ff1b000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2021222324252627abab0200c7f0196465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b");
    private static final byte[] B_PLAIN = HexFormat.of().parseHex("6f72646572732e6576656e74737c6f726465722d317c6f726465722d327c6f726465722d337c6f726465722d317c6f726465722d327c6f726465722d337c6f726465722d317c6f726465722d327c7461696c2d62797465732d68657265");
    private static final byte[] B_LZ4 = HexFormat.of().parseHex("e16f72646572732e6576656e74737c0e00232d31080013320800133308000f18000ff0007461696c2d62797465732d68657265");

    private static final UUID MESSAGE = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final UUID PRODUCER = UUID.fromString("66666666-7777-8888-9999-aaaaaaaaaaaa");

    @Test
    void lz4BlockDecompressionMatchesTheServerCompressor() {
        for (byte[][] pair : new byte[][][] {{A_PLAIN, A_LZ4}, {B_PLAIN, B_LZ4}}) {
            byte[] out = new byte[pair[0].length];
            assertEquals(pair[0].length, Wire.lz4BlockDecompress(pair[1], 0, pair[1].length, out));
            assertArrayEquals(pair[0], out);
        }
    }

    @Test
    void fsr2FrameDecodesEveryField() {
        byte[] page = page("next-1", "c-1", frame(fsr2Body("k".getBytes(), A_PLAIN, Map.of("tenant", "acme".getBytes()))));
        var decoded = Wire.decodeFramePage(page);
        assertEquals(new Cursor("next-1"), decoded.nextCursor());
        var r = decoded.records().get(0);
        assertEquals(new Cursor("c-1"), r.cursor());
        assertEquals(MESSAGE, r.messageId());
        assertEquals(1_700_000_000_000_000_001L, r.eventTimeNs());
        assertEquals(1_700_000_000_000_000_002L, r.ingestTimeNs());
        assertArrayEquals("k".getBytes(), r.key());
        assertArrayEquals(A_PLAIN, r.payload());
        assertArrayEquals("acme".getBytes(), r.metadata().get("tenant"));
    }

    @Test
    void lz4CompressedFsr3FrameDecodesToThePlainRecord() {
        byte[] plainBody = fsr2Body("k".getBytes(), A_PLAIN, Map.of());
        // Re-compress the whole FSR2 body is not available in Java; wrap a
        // body whose LZ4 block we know: FSR2 header + A_PLAIN as payload is
        // built by literal-only encoding (valid LZ4: one literal run).
        byte[] lz4 = literalOnlyLz4(plainBody);
        ByteBuffer body = ByteBuffer.allocate(8 + lz4.length).order(ByteOrder.BIG_ENDIAN);
        body.put("FSR3".getBytes(StandardCharsets.US_ASCII)).putInt(plainBody.length).put(lz4);
        var r = Wire.decodeFramePage(page("", "c-1", frame(body.array()))).records().get(0);
        assertArrayEquals(A_PLAIN, r.payload());
        assertEquals(MESSAGE, r.messageId());
    }

    @Test
    void legacyFsr1FrameScalesMillisecondsToNanoseconds() {
        ByteBuffer body = ByteBuffer.allocate(4 + 16 + 16 + 8 + 8 + 4 + 4 + 2 + 1 + 1).order(ByteOrder.BIG_ENDIAN);
        body.put("FSR1".getBytes(StandardCharsets.US_ASCII));
        body.putLong(MESSAGE.getMostSignificantBits()).putLong(MESSAGE.getLeastSignificantBits());
        body.putLong(PRODUCER.getMostSignificantBits()).putLong(PRODUCER.getLeastSignificantBits());
        body.putLong(7).putLong(1_700_000_000_000L).putInt(1).putInt(1).putShort((short) 0).put((byte) 'k').put((byte) 'v');
        var r = Wire.decodeFramePage(page("", "c", frame(body.array()))).records().get(0);
        assertEquals(1_700_000_000_000_000_000L, r.eventTimeNs());
        assertEquals(r.eventTimeNs(), r.ingestTimeNs());
    }

    @Test
    void checksumMismatchFailsClosed() {
        byte[] frame = frame(fsr2Body("k".getBytes(), "v".getBytes(), Map.of()));
        frame[10] ^= 0x01;
        var error = assertThrows(WhitewaterException.CorruptFrame.class,
                () -> Wire.decodeFramePage(page("", "c", frame)));
        assertEquals("frame.corrupt", error.code());
        assertTrue(error.getMessage().contains("checksum"));
    }

    @Test
    void truncatedTrailingAndUnknownMagicPagesFailClosed() {
        byte[] good = page("", "c", frame(fsr2Body("k".getBytes(), "v".getBytes(), Map.of())));
        byte[] truncated = java.util.Arrays.copyOf(good, good.length - 3);
        assertThrows(WhitewaterException.CorruptFrame.class, () -> Wire.decodeFramePage(truncated));
        byte[] trailing = java.util.Arrays.copyOf(good, good.length + 1);
        assertThrows(WhitewaterException.CorruptFrame.class, () -> Wire.decodeFramePage(trailing));
        byte[] unknown = fsr2Body("k".getBytes(), "v".getBytes(), Map.of());
        unknown[3] = '9';
        assertThrows(WhitewaterException.CorruptFrame.class,
                () -> Wire.decodeFramePage(page("", "c", frame(unknown))));
        byte[] badLz4 = {(byte) 0x10, 'a', 0x05, 0x00};
        assertThrows(WhitewaterException.CorruptFrame.class,
                () -> Wire.lz4BlockDecompress(badLz4, 0, badLz4.length, new byte[64]));
    }

    private static byte[] literalOnlyLz4(byte[] plain) {
        var out = new ByteArrayOutputStream();
        int n = plain.length;
        out.write((Math.min(n, 15)) << 4);
        if (n >= 15) {
            int rest = n - 15;
            while (rest >= 255) {
                out.write(255);
                rest -= 255;
            }
            out.write(rest);
        }
        out.write(plain, 0, n);
        return out.toByteArray();
    }

    private static byte[] fsr2Body(byte[] key, byte[] value, Map<String, byte[]> meta) {
        int metaBytes = 0;
        for (var e : meta.entrySet()) {
            metaBytes += 6 + e.getKey().length() + e.getValue().length;
        }
        ByteBuffer b = ByteBuffer.allocate(4 + 16 + 16 + 8 + 16 + 10 + key.length + value.length + metaBytes)
                .order(ByteOrder.BIG_ENDIAN);
        b.put("FSR2".getBytes(StandardCharsets.US_ASCII));
        b.putLong(MESSAGE.getMostSignificantBits()).putLong(MESSAGE.getLeastSignificantBits());
        b.putLong(PRODUCER.getMostSignificantBits()).putLong(PRODUCER.getLeastSignificantBits());
        b.putLong(1).putLong(1_700_000_000_000_000_001L).putLong(1_700_000_000_000_000_002L);
        b.putInt(key.length).putInt(value.length).putShort((short) meta.size());
        b.put(key).put(value);
        for (var e : meta.entrySet()) {
            byte[] name = e.getKey().getBytes(StandardCharsets.UTF_8);
            b.putShort((short) name.length).putInt(e.getValue().length).put(name).put(e.getValue());
        }
        return b.array();
    }

    private static byte[] frame(byte[] body) {
        CRC32 crc = new CRC32();
        crc.update(body);
        return ByteBuffer.allocate(body.length + 8).order(ByteOrder.BIG_ENDIAN)
                .putInt(body.length).put(body).putInt((int) crc.getValue()).array();
    }

    private static byte[] page(String next, String cursor, byte[] frame) {
        byte[] n = next.getBytes(StandardCharsets.UTF_8);
        byte[] c = cursor.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(4 + 4 + n.length + 4 + c.length + 4 + frame.length)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(1).putInt(n.length).put(n).putInt(c.length).put(c).putInt(frame.length).put(frame)
                .array();
    }
}
