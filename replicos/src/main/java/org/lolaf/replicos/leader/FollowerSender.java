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
import org.jspecify.annotations.Nullable;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.replicos.CatchUp;
import org.lolaf.replicos.LeaderSettings;
import org.lolaf.replicos.log.ReplicationLog;
import org.lolaf.replicos.spi.RecordFlag;
import org.lolaf.replicos.spi.ReplicationClock;
import org.lolaf.replicos.spi.StreamReplicationMode;
import org.lolaf.replicos.wire.*;
import org.lolaf.ringos.idling.IdleStrategy;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The thread streaming the log to one follower's connection: it reads as many records as fit straight into a batch
 * behind room for their headers, sends it, then a {@link SnapshotSender snapshot} chunk if one is in progress. It
 * sends a heartbeat when it sent nothing for a heartbeat interval or {@link AckRequests asks for an ack}, and closes a
 * follower that owes an ack and stays silent for the stall timeout.
 */
final class FollowerSender {

    private static final long NOT_HOLDING = Long.MIN_VALUE;
    private static final int ACK_REQUEST_ROOM = FrameEncoder.fixedBytes(FrameType.HEARTBEAT) + WireFormat.TAG_BYTES;

    private final FollowerConnection connection;
    private final StreamRegistry streams;
    private final LongSupplier nodeEpoch;
    private final long asyncBatchDelayNanos;
    private final long heartbeatIntervalNanos;
    private final long stallTimeoutNanos;
    private final IdleStrategy idleStrategy;
    private final ReplicationClock clock;
    private final FollowerAcks acks;
    private final BatchBuffers batches;
    private final SnapshotSender snapshots;
    private final StreamAnnouncer announcer;
    private final AckRequests ackRequests;
    private final Consumer<Runnable> launcher;
    private @Nullable ReplicationLog replicationLog;
    private ReplicationLog.@Nullable Reader reader;
    @Getter
    private FrameCipher sealer;
    @Getter
    private volatile long sentOffset;
    @Getter
    private volatile boolean streamStarted;
    @Getter
    private volatile boolean running;
    private long lastSendNanos;
    @Getter
    private long lastSentRecordOffset;
    private long owedSinceNanos;
    private long filledRecordOffset;
    private long holdingSinceNanos;
    private volatile @Nullable Thread holdingThread;
    private volatile boolean recordAwaited;

    FollowerSender(FollowerConnection connection, IOSession ioSession, LeaderSettings settings, StreamRegistry streams,
                   StreamSyncs syncs, FollowerAcks acks, LongSupplier nodeEpoch, int maxRecordFrameBytes,
                   CatchUp catchUp, ReplicationStats stats, Consumer<Runnable> launcher, ReplicationClock clock) {
        this.sealer = FrameCipher.CLEAR;
        this.sentOffset = -1;
        this.lastSentRecordOffset = -1;
        this.filledRecordOffset = -1;
        this.holdingSinceNanos = NOT_HOLDING;
        this.connection = connection;
        this.streams = streams;
        this.nodeEpoch = nodeEpoch;
        this.asyncBatchDelayNanos = settings.getAsyncBatchDelay().toNanos();
        this.heartbeatIntervalNanos = settings.getHeartbeatInterval().toNanos();
        this.stallTimeoutNanos = settings.getFollowerStallTimeout().toNanos();
        this.idleStrategy = settings.getSenderIdleStrategy().get();
        this.clock = clock;
        this.acks = acks;
        this.launcher = launcher;
        this.batches = new BatchBuffers(ioSession, settings.getSendBuffers(),
                WireFormat.bufferBytes(maxRecordFrameBytes + WireFormat.TAG_BYTES + ACK_REQUEST_ROOM), stats);
        this.ackRequests = new AckRequests(settings, clock);
        this.snapshots = new SnapshotSender(connection, streams, syncs, batches, stats, nodeEpoch, clock,
                catchUp, maxRecordFrameBytes, settings.getSnapshotChunkBytes());
        this.announcer = new StreamAnnouncer(connection, streams, syncs, snapshots, ackRequests);
    }

    void start(ReplicationLog replicationLog, ReplicationLog.Reader reader, FrameCipher sealer) {
        this.replicationLog = replicationLog;
        this.reader = reader;
        this.sealer = sealer;
        launcher.accept(this::run);
    }

    void wakeup() {
        idleStrategy.wakeup();
        endHold();
    }

    /**
     * A record of the stream was appended. One a write waits for this follower on ends a hold; any other leaves it.
     * The appending thread's.
     */
    void wakeupForRecord(int streamKey) {
        if (asyncBatchDelayNanos > 0 && connection.isSyncFollower()
                && streams.get(streamKey).getReplicationMode() != StreamReplicationMode.ASYNC) {
            recordAwaited = true;
            endHold();
        }
        if (holdingThread == null) {
            idleStrategy.wakeup();
        }
    }

    /**
     * A write waits for the ack of an {@code ASYNC} record. Any thread.
     */
    void ackAwaited(long offset) {
        ackRequests.ackAwaited(offset);
        idleStrategy.wakeup();
    }

    /**
     * Sends the held records at once: a write waits for acks, or the connection closes, or the leader hands over.
     */
    void endHold() {
        Thread holding = holdingThread;
        if (holding != null) {
            LockSupport.unpark(holding);
        }
    }

    void onWriteWatermark(boolean reached) {
        batches.onWriteWatermark(reached);
    }

    void requestSnapshot() {
        snapshots.request();
    }

    /**
     * See {@link StreamAnnouncer#reannounce}.
     */
    void reannounce(int streamKey) {
        announcer.reannounce(streamKey);
    }

    /**
     * Fills {@code dst} from index 0, up to its limit, once streaming, with what the follower has not received: the
     * streams it does not know yet, then records until the next one does not fit, then a request for their ack if one
     * is due. A record of a stream registered after this fill began is left for the next one, behind that stream's
     * announcement.
     *
     * @return the bytes filled
     */
    int fillBatch(ByteBuffer dst) {
        filledRecordOffset = -1;
        if (connection.getState() != FollowerConnection.State.STREAMING) {
            return 0;
        }
        int limit = dst.limit();
        // every frame then fits with its tag after it
        dst.limit(limit - sealer.getTagBytes() - ACK_REQUEST_ROOM);
        try {
            int filled = fillBatchUpToLimit(dst);
            dst.limit(limit);
            if (ackRequests.isDue(filledRecordOffset)) {
                ackRequests.requested(filledRecordOffset);
                filled += heartbeatFrame(dst, filled);
            }
            if (filled > 0) {
                streamStarted = true;
            }
            return filled;
        } finally {
            dst.limit(limit);
        }
    }

    private int fillBatchUpToLimit(ByteBuffer dst) {
        ackRequests.onFill();
        if (ackRequests.isFillAckedAtOnce()) {
            acks.onFill(replicationLog.getTailOffset(), reader.getOffset(), reader.getRecordOffset());
        }
        long currentEpoch = nodeEpoch.getAsLong();
        int filled = announcer.announce(dst, currentEpoch, sealer);
        int announced = announcer.getNextToAnnounce();
        while (connection.getState() == FollowerConnection.State.STREAMING
                && dst.limit() - filled >= WireFormat.RECORD_BODY_OFFSET) {
            int bodyIndex = filled + WireFormat.RECORD_BODY_OFFSET;
            int body = reader.readInto(dst, bodyIndex);
            if (body < 0) {
                break;
            }
            int streamKey = FrameDecoder.recordStreamKey(dst, bodyIndex);
            if (streamKey >= announced) {
                reader.unread();
                break;
            }
            if (snapshots.isOf(streamKey)) {
                if (!RecordFlag.RESET.isSet(FrameDecoder.recordFlags(dst, bodyIndex))) {
                    continue;
                }
                // left for the stream, after the snapshot's end
                snapshots.resetAhead();
                reader.unread();
                break;
            }
            filledRecordOffset = reader.getRecordOffset();
            acks.onRecordRead(filledRecordOffset, reader.getOffset());
            ackRequests.onRecordFilled(streamKey, filledRecordOffset);
            int frameLength = FrameEncoder.recordHeader(dst, filled, currentEpoch, filledRecordOffset, body);
            filled += sealer.seal(dst, filled, frameLength);
            if (ackRequests.isDueWithinBatch(filledRecordOffset) && dst.limit() - filled >= ACK_REQUEST_ROOM) {
                ackRequests.requestedWithinBatch(filledRecordOffset);
                filled += heartbeatFrame(dst, filled);
            }
        }
        sentOffset = reader.getOffset();
        return filled;
    }

    /**
     * Fills {@code dst} from index 0 with a heartbeat, when nothing was sent for a heartbeat interval or the last
     * records sent are left unacked.
     *
     * @return the bytes filled, 0 when no heartbeat is due
     */
    int heartbeatIfDue(ByteBuffer dst, long nowNanos) {
        if (lastSentRecordOffset > acks.getAppliedOffset() && ackRequests.isDue(lastSentRecordOffset)) {
            ackRequests.requested(lastSentRecordOffset);
        } else if (nowNanos - lastSendNanos < heartbeatIntervalNanos) {
            return 0;
        }
        return heartbeatFrame(dst, 0);
    }

    private int heartbeatFrame(ByteBuffer dst, int index) {
        return sealer.seal(dst, index, FrameEncoder.heartbeat(dst, index, nodeEpoch.getAsLong(), replicationLog.getTailOffset()));
    }

    void startPendingSnapshot() {
        // before a source is asked whether it can be read: only an answer given once appends are closed is final
        boolean logSent = replicationLog.isAppendsClosed() && reader.getOffset() == replicationLog.getTailOffset();
        snapshots.startPending(reader.getOffset(), announcer.getNextToAnnounce(), logSent);
    }

    /**
     * Everything the follower can still get was sent, and a snapshot it needs never will be, its source stopped before
     * the hand over. Any thread.
     */
    boolean isLeftWithStoppedSources() {
        return snapshots.isLeftWithStoppedSources();
    }

    boolean isSnapshotInProgress() {
        return snapshots.isInProgress();
    }

    void sendSnapshotChunk() {
        snapshots.sendChunk(sealer);
    }

    private void run() {
        running = true;
        try {
            sendLoop();
        } finally {
            running = false;
            connection.senderStopped();
        }
    }

    private void sendLoop() {
        idleStrategy.reset();
        lastSendNanos = clock.nanoTime();
        owedSinceNanos = lastSendNanos;
        long startedNanos = lastSendNanos;
        while (true) {
            FollowerConnection.State state = connection.getState();
            if (state == FollowerConnection.State.CLOSED) {
                break;
            }
            if (state == FollowerConnection.State.DROPPED_AS_TOO_SLOW) {
                connection.closeDropped();
                break;
            }
            if (state == FollowerConnection.State.AWAITING_KEY_CONFIRMATION) {
                if (stallTimeoutNanos > 0 && clock.nanoTime() - startedNanos > stallTimeoutNanos) {
                    connection.close(CloseReason.PROTOCOL_ERROR, "no KEY_CONFIRMATION within "
                            + TimeUnit.NANOSECONDS.toMillis(stallTimeoutNanos) + " ms");
                    break;
                }
                idleStrategy.idle();
                continue;
            }
            if (isStalled(clock.nanoTime())) {
                connection.close(CloseReason.STALLED, "no ack for " + TimeUnit.NANOSECONDS.toMillis(stallTimeoutNanos)
                        + " ms with writes unapplied");
                break;
            }
            if (batches.hasNoRoom()) {
                if (isSnapshotInProgress() || reader.getOffset() != replicationLog.getTailOffset()) {
                    batches.countSendWait();
                }
                idleStrategy.idle();
                continue;
            }
            startPendingSnapshot();
            long holdNanos = holdNanos();
            if (holdNanos > 0) {
                hold(holdNanos);
                continue;
            }
            boolean sent = sendLiveBatch();
            if (isSnapshotInProgress() && connection.getState() == FollowerConnection.State.STREAMING) {
                sendSnapshotChunk();
                sent = true;
            }
            if (sent) {
                lastSendNanos = clock.nanoTime();
                idleStrategy.reset();
            } else {
                idleStrategy.idle();
            }
        }
    }

    /**
     * How long to hold what the log holds unsent, for more records to fill the batch; 0 to send it now.
     */
    private long holdNanos() {
        if (asyncBatchDelayNanos == 0 || isSnapshotInProgress() || takeAwaited() || replicationLog.isAppendsClosed()) {
            holdingSinceNanos = NOT_HOLDING;
            return 0;
        }
        long unsentBytes = replicationLog.getTailOffset() - reader.getOffset();
        if (unsentBytes == 0 || unsentBytes >= batches.getBatchBytes()) {
            holdingSinceNanos = NOT_HOLDING;
            return 0;
        }
        long nowNanos = clock.nanoTime();
        if (holdingSinceNanos == NOT_HOLDING) {
            holdingSinceNanos = nowNanos;
        }
        long left = holdingSinceNanos + asyncBatchDelayNanos - nowNanos;
        if (left <= 0) {
            holdingSinceNanos = NOT_HOLDING;
        }
        return left;
    }

    private boolean takeAwaited() {
        if (recordAwaited) {
            recordAwaited = false;
            return true;
        }
        return connection.isSyncFollower() && connection.isAckAwaited();
    }

    private void hold(long nanos) {
        holdingThread = Thread.currentThread();
        // set before the checks, so a wakeup after them finds the thread to unpark
        if (!recordAwaited && !connection.isAckAwaited() && !replicationLog.isAppendsClosed()
                && connection.getState() == FollowerConnection.State.STREAMING) {
            LockSupport.parkNanos(nanos);
        }
        holdingThread = null;
    }

    private boolean sendLiveBatch() {
        ByteBuffer batch = batches.take();
        long coveredBefore = ackRequests.getCoveredOffset();
        int filled = fillBatch(batch);
        if (filled == 0 && connection.getState() == FollowerConnection.State.STREAMING) {
            filled = heartbeatIfDue(batch, clock.nanoTime());
        }
        // sent even once closed: a sealed frame left out would fail the CLOSE's tag
        if (filled == 0) {
            batches.keep(batch);
            return false;
        }
        if (filledRecordOffset >= 0) {
            if (lastSentRecordOffset <= acks.getAppliedOffset()) {
                owedSinceNanos = clock.nanoTime();
            }
            lastSentRecordOffset = filledRecordOffset;
            if (ackRequests.getCoveredOffset() > coveredBefore) {
                acks.onSent(ackRequests.getCoveredOffset());
            }
        }
        batches.send(batch, filled);
        return true;
    }

    /**
     * Owing an ack and silent for the stall timeout: a slow follower still acks, a hung one does not.
     */
    private boolean isStalled(long nowNanos) {
        return stallTimeoutNanos > 0 && lastSentRecordOffset > acks.getAppliedOffset()
                && nowNanos - Math.max(owedSinceNanos, acks.getLastAckNanos()) > stallTimeoutNanos;
    }
}
