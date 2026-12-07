package dev.whitewater.model;

import java.util.Map;

/**
 * One StateStore row. Key and payload arrive decoded through the bound
 * {@link Codec}s — a {@code StateStore<String, User>} yields
 * {@code StoreRow<String, User>} with {@code key()} a String and
 * {@code payload()} a {@code User}; the wire bytes never surface.
 * {@code appliedCursor} identifies the journal position the row
 * reflects, and {@code freshness} reports the serving replica's
 * applied/committed positions and whether it answered behind. Re-read
 * the key with {@code store.get(key)} when you need a newer answer.
 */
public record StoreRow<K, V>(
        K key,
        V payload,
        String appliedCursor,
        StoreFreshness freshness,
        Map<String, byte[]> metadata,
        long createdAtNs,
        long updatedAtNs,
        long updateCount) {

    public StoreRow(K key, V payload) {
        this(key, payload, null, null);
    }

    public StoreRow(K key, V payload, String appliedCursor, StoreFreshness freshness) {
        this(key, payload, appliedCursor, freshness, Map.of(), 0L, 0L, 0L);
    }

    public StoreRow(
            K key,
            V payload,
            String appliedCursor,
            StoreFreshness freshness,
            Map<String, byte[]> metadata,
            long updatedAtNs) {
        this(key, payload, appliedCursor, freshness, metadata, 0L, updatedAtNs, 0L);
    }
}
