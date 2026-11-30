package com.vnpt.einvoice.gamification.invoice;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Low-overhead sliding-window circuit breaker protecting REST ingress from stalled Kafka brokers.
 *
 * <p>Uses a single immutable {@link BreakerSnapshot} inside an {@link AtomicReference} with monotonic
 * epochs so {@code HALF_OPEN} probe windows cannot leak slots or be corrupted by stale completions,
 * paired with a bounded ring-buffer sliding window so interleaved successes cannot indefinitely mask
 * sustained failure ratios.
 */
public class PublishCircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    public record BreakerSnapshot(
            State state,
            long openedAtNanos,
            long epoch,
            int halfOpenInFlight,
            int halfOpenSuccesses
    ) {
    }

    public record Permit(boolean allowed, long epoch) {
    }

    private static final int DEFAULT_FAILURE_RATE_THRESHOLD_PCT = 50;

    private final boolean enabled;
    private final int failureThreshold;
    private final long openDurationNanos;
    private final int halfOpenMaxProbes;
    private final SlidingWindow window;
    private final AtomicReference<BreakerSnapshot> snapshot =
            new AtomicReference<>(new BreakerSnapshot(State.CLOSED, 0L, 0L, 0, 0));

    public PublishCircuitBreaker(
            boolean enabled,
            int failureThreshold,
            long openDurationMs,
            int halfOpenMaxProbes
    ) {
        this(
                enabled,
                failureThreshold,
                openDurationMs,
                halfOpenMaxProbes,
                Math.max(1, failureThreshold) * 2,
                DEFAULT_FAILURE_RATE_THRESHOLD_PCT
        );
    }

    public PublishCircuitBreaker(
            boolean enabled,
            int failureThreshold,
            long openDurationMs,
            int halfOpenMaxProbes,
            int slidingWindowSize,
            int failureRateThresholdPct
    ) {
        this.enabled = enabled;
        this.failureThreshold = Math.max(1, failureThreshold);
        this.openDurationNanos = Math.max(50L, openDurationMs) * 1_000_000L;
        this.halfOpenMaxProbes = Math.max(1, halfOpenMaxProbes);
        int effectiveWindowSize = Math.max(this.failureThreshold, slidingWindowSize);
        int effectiveRatePct = Math.max(1, Math.min(100, failureRateThresholdPct));
        this.window = new SlidingWindow(effectiveWindowSize, this.failureThreshold, effectiveRatePct);
    }

    public static PublishCircuitBreaker noop() {
        return new PublishCircuitBreaker(false, 20, 5_000L, 5);
    }

    public Permit acquirePermission() {
        if (!enabled) {
            return new Permit(true, 0L);
        }
        while (true) {
            BreakerSnapshot snap = snapshot.get();
            if (snap.state() == State.CLOSED) {
                return new Permit(true, snap.epoch());
            }
            if (snap.state() == State.OPEN) {
                if ((System.nanoTime() - snap.openedAtNanos()) < openDurationNanos) {
                    return new Permit(false, snap.epoch());
                }
                long nextEpoch = snap.epoch() + 1L;
                BreakerSnapshot next = new BreakerSnapshot(State.HALF_OPEN, snap.openedAtNanos(), nextEpoch, 1, 0);
                if (snapshot.compareAndSet(snap, next)) {
                    return new Permit(true, nextEpoch);
                }
                continue;
            }
            if (snap.state() == State.HALF_OPEN) {
                if (snap.halfOpenInFlight() + snap.halfOpenSuccesses() >= halfOpenMaxProbes) {
                    return new Permit(false, snap.epoch());
                }
                BreakerSnapshot next = new BreakerSnapshot(
                        State.HALF_OPEN,
                        snap.openedAtNanos(),
                        snap.epoch(),
                        snap.halfOpenInFlight() + 1,
                        snap.halfOpenSuccesses()
                );
                if (snapshot.compareAndSet(snap, next)) {
                    return new Permit(true, snap.epoch());
                }
            }
        }
    }

    public boolean allowRequest() {
        return acquirePermission().allowed();
    }

    public void releaseUnacquiredProbe(long epoch) {
        if (!enabled) {
            return;
        }
        while (true) {
            BreakerSnapshot snap = snapshot.get();
            if (snap.state() != State.HALF_OPEN || snap.epoch() != epoch) {
                return;
            }
            BreakerSnapshot next = new BreakerSnapshot(
                    State.HALF_OPEN,
                    snap.openedAtNanos(),
                    snap.epoch(),
                    Math.max(0, snap.halfOpenInFlight() - 1),
                    snap.halfOpenSuccesses()
            );
            if (snapshot.compareAndSet(snap, next)) {
                return;
            }
        }
    }

    public void recordSuccess() {
        recordSuccess(snapshot.get().epoch());
    }

    public void recordSuccess(long epoch) {
        if (!enabled) {
            return;
        }
        BreakerSnapshot current = snapshot.get();
        if (current.epoch() != epoch) {
            return;
        }
        if (current.state() == State.CLOSED) {
            window.recordSuccess(epoch);
            return;
        }
        while (true) {
            BreakerSnapshot snap = snapshot.get();
            if (snap.epoch() != epoch || snap.state() != State.HALF_OPEN) {
                return;
            }
            int nextInFlight = Math.max(0, snap.halfOpenInFlight() - 1);
            int nextSuccesses = snap.halfOpenSuccesses() + 1;
            if (nextSuccesses >= halfOpenMaxProbes) {
                BreakerSnapshot next = new BreakerSnapshot(State.CLOSED, 0L, snap.epoch() + 1L, 0, 0);
                if (snapshot.compareAndSet(snap, next)) {
                    return;
                }
            } else {
                BreakerSnapshot next = new BreakerSnapshot(
                        State.HALF_OPEN,
                        snap.openedAtNanos(),
                        snap.epoch(),
                        nextInFlight,
                        nextSuccesses
                );
                if (snapshot.compareAndSet(snap, next)) {
                    return;
                }
            }
        }
    }

    public void recordFailure() {
        recordFailure(snapshot.get().epoch());
    }

    public void recordFailure(long epoch) {
        if (!enabled) {
            return;
        }
        BreakerSnapshot current = snapshot.get();
        if (current.epoch() != epoch) {
            return;
        }
        boolean shouldTrip = false;
        if (current.state() == State.CLOSED) {
            shouldTrip = window.recordFailure(epoch);
            if (!shouldTrip) {
                return;
            }
        }
        while (true) {
            BreakerSnapshot snap = snapshot.get();
            if (snap.epoch() != epoch || snap.state() == State.OPEN) {
                return;
            }
            if (snap.state() == State.HALF_OPEN || (snap.state() == State.CLOSED && shouldTrip)) {
                BreakerSnapshot next = new BreakerSnapshot(State.OPEN, System.nanoTime(), snap.epoch() + 1L, 0, 0);
                if (snapshot.compareAndSet(snap, next)) {
                    return;
                }
            } else {
                return;
            }
        }
    }

    public State currentState() {
        return snapshot.get().state();
    }

    public BreakerSnapshot snapshot() {
        return snapshot.get();
    }

    private static final class SlidingWindow {
        private static final byte EMPTY = 0;
        private static final byte SUCCESS = 1;
        private static final byte FAILURE = 2;

        private final byte[] ring;
        private final int failureThreshold;
        private final int failureRateThresholdPct;
        private long windowEpoch;
        private int head;
        private int count;
        private int failures;

        SlidingWindow(int size, int failureThreshold, int failureRateThresholdPct) {
            this.ring = new byte[size];
            this.failureThreshold = failureThreshold;
            this.failureRateThresholdPct = failureRateThresholdPct;
        }

        synchronized void recordSuccess(long epoch) {
            if (epoch < this.windowEpoch) {
                return;
            }
            if (epoch > this.windowEpoch) {
                resetForEpoch(epoch);
            }
            append(SUCCESS);
        }

        synchronized boolean recordFailure(long epoch) {
            if (epoch < this.windowEpoch) {
                return false;
            }
            if (epoch > this.windowEpoch) {
                resetForEpoch(epoch);
            }
            append(FAILURE);
            return failures >= failureThreshold
                    && (failures * 100L) >= ((long) count * failureRateThresholdPct);
        }

        private void resetForEpoch(long epoch) {
            Arrays.fill(ring, EMPTY);
            head = 0;
            count = 0;
            failures = 0;
            this.windowEpoch = epoch;
        }

        private void append(byte outcome) {
            if (count == ring.length) {
                if (ring[head] == FAILURE) {
                    failures--;
                }
            } else {
                count++;
            }
            ring[head] = outcome;
            if (outcome == FAILURE) {
                failures++;
            }
            head = (head + 1) % ring.length;
        }
    }
}
