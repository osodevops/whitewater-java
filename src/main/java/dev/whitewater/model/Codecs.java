package dev.whitewater.model;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import dev.whitewater.internal.Transport;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/**
 * Standard {@link Codec} factories. {@link #utf8()} for String keys and
 * text payloads, {@link #bytes()} for raw binary, {@link #json(Class)}
 * for Jackson-mapped objects, and {@link #of} for anything else
 * (protobuf, Kryo, application framing).
 */
public final class Codecs {

    private Codecs() {}

    private static final SimpleKeyCodec<byte[]> BYTES = new SimpleKeyCodec<>() {
        @Override
        public byte[] encode(byte[] value) {
            return value;
        }

        @Override
        public byte[] decode(byte[] bytes) {
            return bytes;
        }
    };

    private static final SimpleKeyCodec<String> UTF8 = new SimpleKeyCodec<>() {
        @Override
        public byte[] encode(String value) {
            return value.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decode(byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
    };

    private static final SimpleKeyCodec<Long> INT64 = new SimpleKeyCodec<>() {
        @Override public byte[] encode(Long v) { return ByteBuffer.allocate(Long.BYTES).putLong(Objects.requireNonNull(v, "value")).array(); }
        @Override public Long decode(byte[] b) {
            if (b.length != Long.BYTES) throw new IllegalArgumentException("int64 key must be 8 bytes, got " + b.length);
            return ByteBuffer.wrap(b).getLong();
        }
    };
    private static final SimpleKeyCodec<Integer> INT32 = new SimpleKeyCodec<>() {
        @Override public byte[] encode(Integer v) { return ByteBuffer.allocate(Integer.BYTES).putInt(Objects.requireNonNull(v, "value")).array(); }
        @Override public Integer decode(byte[] b) {
            if (b.length != Integer.BYTES) throw new IllegalArgumentException("int32 key must be 4 bytes, got " + b.length);
            return ByteBuffer.wrap(b).getInt();
        }
    };
    private static final SimpleKeyCodec<Short> INT16 = new SimpleKeyCodec<>() {
        @Override public byte[] encode(Short v) { return ByteBuffer.allocate(Short.BYTES).putShort(Objects.requireNonNull(v, "value")).array(); }
        @Override public Short decode(byte[] b) {
            if (b.length != Short.BYTES) throw new IllegalArgumentException("int16 key must be 2 bytes, got " + b.length);
            return ByteBuffer.wrap(b).getShort();
        }
    };
    private static final SimpleKeyCodec<Byte> INT8 = new SimpleKeyCodec<>() {
        @Override public byte[] encode(Byte v) { return new byte[] { Objects.requireNonNull(v, "value") }; }
        @Override public Byte decode(byte[] b) {
            if (b.length != 1) throw new IllegalArgumentException("int8 key must be 1 byte, got " + b.length);
            return b[0];
        }
    };
    private static final SimpleKeyCodec<Boolean> BOOL = new SimpleKeyCodec<>() {
        @Override public byte[] encode(Boolean v) { return new byte[] { (byte) (Objects.requireNonNull(v, "value") ? 1 : 0) }; }
        @Override public Boolean decode(byte[] b) {
            if (b.length != 1 || (b[0] != 0 && b[0] != 1)) throw new IllegalArgumentException("bool key must be 1 byte (0/1)");
            return b[0] == 1;
        }
    };
    private static final SimpleKeyCodec<UUID> UUID_CODEC = new SimpleKeyCodec<>() {
        @Override public byte[] encode(UUID v) { return Objects.requireNonNull(v, "value").toString().getBytes(StandardCharsets.UTF_8); }
        @Override public UUID decode(byte[] b) { return UUID.fromString(new String(b, StandardCharsets.UTF_8)); }
    };

    private static final Codec<JsonNode> JSON_TREE = new Codec<>() {
        @Override
        public byte[] encode(JsonNode value) {
            try {
                return Transport.json().writeValueAsBytes(value);
            } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
                throw new IllegalArgumentException("value is not JSON-serializable", e);
            }
        }

        @Override
        public JsonNode decode(byte[] bytes) {
            try {
                return Transport.json().readTree(bytes);
            } catch (java.io.IOException e) {
                throw new IllegalArgumentException("stored payload is not JSON", e);
            }
        }
    };

    /** Identity codec — raw bytes through to the wire. */
    public static SimpleKeyCodec<byte[]> bytes() {
        return BYTES;
    }

    /** UTF-8 text — the common case for keys and JSON/text payloads. */
    public static SimpleKeyCodec<String> utf8() {
        return UTF8;
    }

    public static SimpleKeyCodec<Long> int64() { return INT64; }
    public static SimpleKeyCodec<Integer> int32() { return INT32; }
    public static SimpleKeyCodec<Short> int16() { return INT16; }
    public static SimpleKeyCodec<Byte> int8() { return INT8; }
    public static SimpleKeyCodec<Boolean> bool() { return BOOL; }
    public static SimpleKeyCodec<UUID> uuid() { return UUID_CODEC; }

    public static boolean isSimpleKeyType(Class<?> type) {
        return type == String.class || type == byte[].class
                || type == Long.class || type == long.class
                || type == Integer.class || type == int.class
                || type == Short.class || type == short.class
                || type == Byte.class || type == byte.class
                || type == Boolean.class || type == boolean.class
                || type == UUID.class;
    }

    @SuppressWarnings("unchecked")
    public static <T> SimpleKeyCodec<T> forSimpleKeyClass(Class<T> type) {
        Objects.requireNonNull(type, "keyType");
        if (type == String.class) return (SimpleKeyCodec<T>) UTF8;
        if (type == byte[].class) return (SimpleKeyCodec<T>) BYTES;
        if (type == Long.class || type == long.class) return (SimpleKeyCodec<T>) INT64;
        if (type == Integer.class || type == int.class) return (SimpleKeyCodec<T>) INT32;
        if (type == Short.class || type == short.class) return (SimpleKeyCodec<T>) INT16;
        if (type == Byte.class || type == byte.class) return (SimpleKeyCodec<T>) INT8;
        if (type == Boolean.class || type == boolean.class) return (SimpleKeyCodec<T>) BOOL;
        if (type == UUID.class) return (SimpleKeyCodec<T>) UUID_CODEC;
        throw new IllegalArgumentException(
                "StateStore primary keys must be a simple type (String, byte[], Long, Integer, Short, Byte, Boolean, or UUID), not "
                        + type.getName() + "; class instances are supported on Feed keys, not StateStore keys");
    }

    public static <T> SimpleKeyCodec<T> requireSimpleKeyCodec(Codec<T> codec) {
        Objects.requireNonNull(codec, "keyCodec");
        if (codec instanceof SimpleKeyCodec<T> simple) return simple;
        throw new IllegalArgumentException(
                "StateStore primary keys must use a simple-key Codec (Codecs.utf8(), bytes(), int64(), int32(), int16(), int8(), bool(), or uuid()); "
                        + "class/object codecs are supported on Feed keys, not StateStore keys");
    }

    /** Jackson-mapped objects. */
    public static <T> Codec<T> json(Class<T> type) {
        return new Codec<>() {
            @Override
            public byte[] encode(T value) {
                try {
                    return Transport.json().writeValueAsBytes(value);
                } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
                    throw new IllegalArgumentException(
                            "value is not JSON-serializable as " + type.getName(), e);
                }
            }

            @Override
            public T decode(byte[] bytes) {
                try {
                    return Transport.json().readValue(bytes, type);
                } catch (java.io.IOException e) {
                    throw new IllegalArgumentException(
                            "stored payload is not " + type.getName() + " JSON", e);
                }
            }
        };
    }

    /** Jackson-mapped objects with generic signatures (List<…>, Map<…>). */
    public static <T> Codec<T> json(TypeReference<T> type) {
        return new Codec<>() {
            @Override
            public byte[] encode(T value) {
                try {
                    return Transport.json().writeValueAsBytes(value);
                } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
                    throw new IllegalArgumentException("value is not JSON-serializable", e);
                }
            }

            @Override
            public T decode(byte[] bytes) {
                try {
                    return Transport.json().readValue(bytes, type);
                } catch (java.io.IOException e) {
                    throw new IllegalArgumentException("stored payload is not JSON", e);
                }
            }
        };
    }

    /** Untyped JSON payloads — {@code row.payload().path("field")}. */
    public static Codec<JsonNode> jsonTree() {
        return JSON_TREE;
    }

    /**
     * Codec by class: {@code String} is UTF-8, {@code byte[]} is raw
     * identity, {@link JsonNode} is untyped JSON, and every other type
     * is Jackson-mapped — so {@code stateStore(name, Employee.class)}
     * just works without spelling {@code json(...)}.
     */
    @SuppressWarnings("unchecked")
    public static <T> Codec<T> forClass(Class<T> type) {
        java.util.Objects.requireNonNull(type, "type");
        if (type == String.class) {
            return (Codec<T>) UTF8;
        }
        if (type == byte[].class) {
            return (Codec<T>) BYTES;
        }
        if (type == JsonNode.class) {
            return (Codec<T>) JSON_TREE;
        }
        return json(type);
    }

    /** A codec from caller-supplied encoder/decoder functions. */
    public static <T> Codec<T> of(Function<T, byte[]> encoder, Function<byte[], T> decoder) {
        java.util.Objects.requireNonNull(encoder, "encoder");
        java.util.Objects.requireNonNull(decoder, "decoder");
        return new Codec<>() {
            @Override
            public byte[] encode(T value) {
                return encoder.apply(value);
            }

            @Override
            public T decode(byte[] bytes) {
                return decoder.apply(bytes);
            }
        };
    }
}
