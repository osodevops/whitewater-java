package dev.whitewater.model;

/**
 * Marker {@link Codec} for canonical simple scalar keys permitted as
 * StateStore primary keys ({@link Codecs#utf8()}, {@link Codecs#bytes()},
 * {@link Codecs#int64()}, {@link Codecs#int32()}, {@link Codecs#int16()},
 * {@link Codecs#int8()}, {@link Codecs#bool()}, and {@link Codecs#uuid()}).
 *
 * <p>StateStore primary keys match on exact wire bytes, so serialized class
 * instances / JSON objects are rejected on StateStores to prevent silent
 * key-identity mismatches from field ordering or schema evolution. Feed keys
 * remain unrestricted and accept any {@link Codec}.
 */
public interface SimpleKeyCodec<T> extends Codec<T> {
}
