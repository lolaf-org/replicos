/*
 * Copyright © 2024-2026 Lolaf.org
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lolaf.replicos.leader;

import lombok.Getter;
import org.lolaf.replicos.LeaderSettings;
import org.lolaf.replicos.spi.ReplicationClock;
import org.lolaf.replicos.spi.StreamReplicationMode;

import java.time.Duration;
import java.util.BitSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongBinaryOperator;

/**
 * When to ask a follower to ack the {@code ASYNC} records it was sent: once per {@link LeaderSettings#getAsyncAckInterval()},
 * at once for a record a write waits for, and every {@link #MAX_UNCOVERED_BYTES}, or a slow follower still working
 * through a backlog would pass for a hung one. A record is covered once the follower acks it, unasked or asked to.
 * Sender thread, but for {@link #ackAwaited}; allocates nothing.
 */
final class AckRequests {

    static final int MAX_UNCOVERED_BYTES = 64 << 10;
    private static final long NONE = -1;
    // linked with the class: at its first use, it would hold up the first write to wait
    private static final LongBinaryOperator LATEST = Math::max;

    private final long intervalNanos;
    private final ReplicationClock clock;
    private final BitSet streamsAckedOnRequest;
    private final AtomicLong awaitedOffset;
    @Getter
    private long coveredOffset;
    private long lastRequestNanos;
    private boolean intervalElapsed;

    AckRequests(LeaderSettings settings, ReplicationClock clock) {
        this.intervalNanos = intervalNanos(settings);
        this.clock = clock;
        this.streamsAckedOnRequest = new BitSet();
        this.awaitedOffset = new AtomicLong(NONE);
        this.coveredOffset = NONE;
        this.lastRequestNanos = clock.nanoTime() - intervalNanos;
    }

    private static long intervalNanos(LeaderSettings settings) {
        Duration stallTimeout = settings.getFollowerStallTimeout();
        long interval = Math.min(settings.getAsyncAckInterval().toNanos(), settings.getHeartbeatInterval().toNanos());
        return stallTimeout.isZero() ? interval : Math.min(interval, stallTimeout.toNanos() / 2);
    }

    /**
     * The follower goes by the mode it was announced, which the stream's current one may be ahead of.
     */
    void onStreamAnnounced(int streamKey, StreamReplicationMode mode) {
        streamsAckedOnRequest.set(streamKey, mode == StreamReplicationMode.ASYNC);
    }

    void onFill() {
        intervalElapsed = clock.nanoTime() - lastRequestNanos >= intervalNanos;
    }

    /**
     * Whether the records of the current fill are acked without waiting for a later request, so can be timed.
     */
    boolean isFillAckedAtOnce() {
        return intervalElapsed || streamsAckedOnRequest.isEmpty();
    }

    void onRecordFilled(int streamKey, long recordOffset) {
        if (!streamsAckedOnRequest.get(streamKey)) {
            coveredOffset = recordOffset;
        }
    }

    boolean isDueWithinBatch(long lastRecordOffset) {
        return lastRecordOffset - coveredOffset >= MAX_UNCOVERED_BYTES;
    }

    /**
     * Leaves the request ending the batch due when it was.
     */
    void requestedWithinBatch(long lastRecordOffset) {
        coveredOffset = lastRecordOffset;
    }

    /**
     * @param lastRecordOffset the last record sent, or about to be in the batch being filled
     */
    boolean isDue(long lastRecordOffset) {
        return lastRecordOffset > coveredOffset
                && (intervalElapsed || awaitedOffset.get() > coveredOffset || isDueWithinBatch(lastRecordOffset));
    }

    void requested(long lastRecordOffset) {
        coveredOffset = lastRecordOffset;
        lastRequestNanos = clock.nanoTime();
        intervalElapsed = false;
    }

    /**
     * A write waits for the record's ack. Any thread.
     */
    void ackAwaited(long recordOffset) {
        awaitedOffset.accumulateAndGet(recordOffset, LATEST);
    }
}
