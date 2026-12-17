package dev.whitewater.model;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.whitewater.internal.Transport;

/**
 * Retention and tiering policy bound to a Domain (inherited default) or Feed
 * (field-level override).
 */
public record HistoryPolicy(
        Long tierAfterNs,
        Long expireAfterNs,
        Long maxRetainedBytes) {

    public HistoryPolicy {
        if (tierAfterNs != null && tierAfterNs < 0) {
            throw new IllegalArgumentException("tierAfterNs must be non-negative");
        }
        if (expireAfterNs != null && expireAfterNs < 0) {
            throw new IllegalArgumentException("expireAfterNs must be non-negative");
        }
        if (maxRetainedBytes != null && maxRetainedBytes < 0) {
            throw new IllegalArgumentException("maxRetainedBytes must be non-negative");
        }
    }

    public static HistoryPolicy of(Long tierAfterNs, Long expireAfterNs, Long maxRetainedBytes) {
        return new HistoryPolicy(tierAfterNs, expireAfterNs, maxRetainedBytes);
    }

    public static HistoryPolicy expireAfterNs(long expireAfterNs) {
        return new HistoryPolicy(null, expireAfterNs, null);
    }

    public static HistoryPolicy maxRetainedBytes(long maxRetainedBytes) {
        return new HistoryPolicy(null, null, maxRetainedBytes);
    }

    public ObjectNode toWire() {
        ObjectNode out = Transport.json().createObjectNode();
        if (tierAfterNs != null) {
            out.put("tier_after_ns", tierAfterNs);
        }
        if (expireAfterNs != null) {
            out.put("expire_after_ns", expireAfterNs);
        }
        if (maxRetainedBytes != null) {
            out.put("max_retained_bytes", maxRetainedBytes);
        }
        return out;
    }
}
