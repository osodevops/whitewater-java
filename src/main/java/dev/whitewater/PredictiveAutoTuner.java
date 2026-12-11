package dev.whitewater;

import dev.whitewater.model.ServerFeedback;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Adaptive and time-of-day predictive client batch tuner driven by an
 * injectable {@link VirtualClock} ("time machine") and a {@code [0.0, 1.0]}
 * performance slider ({@code 0.0} latency-first to {@code 1.0} throughput-max).
 */
public final class PredictiveAutoTuner {

    public static final int SLOTS_PER_DAY = 96; // 15-minute slots

    /** Injectable virtual clock ("time machine") for deterministic 24h replay. */
    public static final class VirtualClock {
        private final AtomicLong nowNs;

        public VirtualClock() {
            this(0L);
        }

        public VirtualClock(long startNs) {
            this.nowNs = new AtomicLong(startNs);
        }

        public long nowNs() {
            return nowNs.get();
        }

        public void setNs(long ns) {
            nowNs.set(ns);
        }

        public void advance(Duration d) {
            nowNs.addAndGet(d.toNanos());
        }

        public int slotOfDay() {
            long dayNs = 86_400_000_000_000L;
            long slotNs = 900_000_000_000L;
            long rem = Math.floorMod(nowNs.get(), dayNs);
            return (int) Math.min(SLOTS_PER_DAY - 1, rem / slotNs);
        }
    }

    public record Plan(int batchCap, Duration linger) {}

    private final VirtualClock clock;
    private final double slider;
    private final int maxBatch;
    private final Duration maxLinger;
    private double recentRatePerSec;
    private final double[] slotRates = new double[SLOTS_PER_DAY];
    private Integer congestionClamp;

    public PredictiveAutoTuner(VirtualClock clock, double slider, int maxBatch, Duration maxLinger) {
        this.clock = clock;
        this.slider = Math.max(0.0, Math.min(1.0, slider));
        this.maxBatch = Math.max(1, maxBatch);
        this.maxLinger = maxLinger;
    }

    public synchronized void observe(int records, Duration window, ServerFeedback feedback) {
        double secs = Math.max(0.001, window.toNanos() / 1_000_000_000.0);
        double rate = records / secs;
        this.recentRatePerSec = this.recentRatePerSec * 0.7 + rate * 0.3;
        int slot = clock.slotOfDay();
        double prev = slotRates[slot];
        slotRates[slot] = prev == 0.0 ? rate : (prev * 0.6 + rate * 0.4);
        if (feedback != null
                && (feedback.hotKey()
                    || feedback.pressure() > 0.75
                    || feedback.queueDepth() > 64
                    || feedback.commitLatencyUs() > 100_000)) {
            this.congestionClamp = Math.max(1, feedback.recommendedBatchCount());
        } else {
            this.congestionClamp = null;
        }
    }

    public synchronized Plan evaluate(int inFlight) {
        double slotRate = slotRates[clock.slotOfDay()];
        double effectiveRate = Math.max(recentRatePerSec, slotRate);
        if (inFlight == 0 && effectiveRate < 50.0) {
            return new Plan(1, Duration.ZERO);
        }
        double intensity = Math.max(0.05, Math.min(1.0, effectiveRate / 10_000.0));
        int cap = (int) Math.round(maxBatch * intensity * (0.25 + 0.75 * slider));
        cap = Math.max(1, Math.min(maxBatch, cap));
        if (congestionClamp != null) {
            cap = Math.min(cap, congestionClamp);
        }
        long lingerNanos = (long) (maxLinger.toNanos() * intensity * slider);
        return new Plan(cap, Duration.ofNanos(lingerNanos));
    }
}
