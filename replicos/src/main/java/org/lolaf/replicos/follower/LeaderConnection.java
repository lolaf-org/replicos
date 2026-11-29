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
package org.lolaf.replicos.follower;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.replicos.CatchUp;
import org.lolaf.replicos.EncryptionMode;
import org.lolaf.replicos.encryption.ConnectionEncryptionKeys;
import org.lolaf.replicos.encryption.KeyAgreement;
import org.lolaf.replicos.encryption.KeyExchange;
import org.lolaf.replicos.encryption.Negotiation;
import org.lolaf.replicos.spi.ReplicationClock;
import org.lolaf.replicos.spi.StreamAnswer;
import org.lolaf.replicos.spi.StreamReplicationMode;
import org.lolaf.replicos.spi.WireFormatException;
import org.lolaf.replicos.wire.*;
import org.lolaf.ringos.Deadline;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.ObjIntConsumer;

/**
 * One connection to the leader, for one of its replication lanes: the handshake, then the leader's frames for the
 * lane's streams applied to the {@link FollowerStreams}, all on the connection's IO thread. Every frame read is
 * acknowledged at the end of the read, so a {@code SYNC} send on the leader waits one round trip, not a timer.
 *
 * <p>A frame from another epoch than the leader's WELCOME closes the connection: the leader it came from is not the
 * one this stream follows.
 */
@Slf4j
public final class LeaderConnection implements FrameHandler {

    private static final Duration CLOSE_FLUSH = Duration.ofSeconds(1);

    private final IOSession ioSession;
    private final FollowerStreams followerStreams;
    private final LongSupplier nodeEpoch;
    private final String nodeId;
    @Getter
    private final int lane;
    private final LeaderLanes leaderLanes;
    private final AnswerSender answers;
    private final boolean receivedAckedByNetworkThread;
    private final long checkIntervalNanos;
    private final ReplicationClock clock;
    private final ObjIntConsumer<StreamAnswer> sendBoundAnswer;
    private final KeyExchange keyExchange;
    private final KeyAgreement keyAgreement;
    private final RecordDigest lastRecords;
    private final ByteBuffer proof;
    private FrameCipher frameOpener;
    @Getter
    private volatile State state;
    private volatile @Nullable FollowedLeader leader;
    @Getter
    private volatile boolean detached;
    private int streamLanes;
    private long streamResumeOffset;
    private boolean ackDue;
    private boolean applyFailed;
    private long rebindCheckedNanos;
    private long pendingWrites;
    private boolean pendingWritesRead;
    private long pendingWritesReadNanos;
    private boolean ackedInSync;
    private int streamFramesBeforeAnnounced;
    private boolean streamsAnnounced;
    private int recordsRead;

    /**
     * @param answers                      how this lane's answers to the leader reach the connection
     * @param receivedAckedByNetworkThread the network thread acknowledges records as received as it reads them, a sink
     *                                     writer thread writing them
     */
    public LeaderConnection(IOSession ioSession, FollowerStreams followerStreams, LongSupplier nodeEpoch, String nodeId,
                            int lane, LeaderLanes leaderLanes, long checkIntervalNanos, AnswerSender answers,
                            boolean receivedAckedByNetworkThread, ReplicationClock clock, KeyExchange keyExchange) {
        this.sendBoundAnswer = (answer, streamKey) -> sendStreamAnswer(streamKey, answer);
        this.lastRecords = new RecordDigest();
        this.proof = ByteBuffer.allocate(RecordDigest.PROOF_BYTES);
        this.frameOpener = FrameCipher.CLEAR;
        this.state = State.AWAITING_WELCOME;
        this.keyExchange = keyExchange;
        this.keyAgreement = KeyAgreement.ofFollower(keyExchange);
        this.answers = answers;
        this.receivedAckedByNetworkThread = receivedAckedByNetworkThread;
        this.checkIntervalNanos = checkIntervalNanos;
        this.clock = clock;
        this.ioSession = ioSession;
        this.followerStreams = followerStreams;
        this.nodeEpoch = nodeEpoch;
        this.nodeId = nodeId;
        this.lane = lane;
        this.leaderLanes = leaderLanes;
    }

    public void hello() {
        ByteBuffer frame = answers.claim(FrameEncoder.bytesWith(FrameType.HELLO, nodeId));
        int length = FrameEncoder.hello(frame, 0, nodeEpoch.getAsLong(), followerStreams.getClusterId(), nodeId,
                followerStreams.getLastAppliedEpoch(lane), followerStreams.getLastAppliedLeadership(lane),
                followerStreams.getLastAppliedOffset(lane), lane,
                keyExchange.getMode(), keyAgreement.getNonce());
        keyAgreement.hello(FrameDecoder.bytes(frame, 0, length));
        answers.send(frame, length);
    }

    /**
     * The id of the leader followed, null before its WELCOME was accepted.
     */
    public @Nullable String getLeaderId() {
        FollowedLeader followed = leader;
        return followed == null ? null : followed.getId();
    }

    @Nullable FollowedLeader getLeader() {
        return leader;
    }

    private FollowedLeader followed() {
        return Objects.requireNonNull(leader, "no WELCOME accepted");
    }

    /**
     * With a sink writer thread the network thread acknowledges a record as received as it reads it, but not on an
     * encrypted connection: the writer thread then does, once the record's tag verified.
     */
    boolean isReceivedAckedOnRead() {
        return receivedAckedByNetworkThread && keyAgreement.getKeys() == null;
    }

    /**
     * This connection's keys once both peers encrypt, null on a clear one.
     */
    @Nullable ConnectionEncryptionKeys getEncryptionKeys() {
        return keyAgreement.getKeys();
    }

    /**
     * Streaming encrypted, the leader having accepted the keys.
     */
    public boolean isEncrypted() {
        return state == State.STREAMING && keyAgreement.getKeys() != null;
    }

    /**
     * Whether a record of this epoch read now can be acknowledged as received: the stream it belongs to is the one
     * this lane follows.
     */
    boolean isStreamEpoch(long epoch) {
        State current = state;
        return (current == State.STREAMING || current == State.AWAITING_KEY_ACCEPTANCE)
                && epoch == followed().getEpoch();
    }

    /**
     * The leader's address this lane connected through, one of those the follower was given.
     */
    public InetSocketAddress getAddress() {
        return ioSession.getSocketAddress();
    }

    @Override
    public void onWelcome(long epoch, int version, int clusterId, String leaderId, long leadership,
                          long resumeOffset, int lanes, EncryptionMode leaderMode, byte[] leaderNonce) {
        if (state != State.AWAITING_WELCOME) {
            close(CloseReason.PROTOCOL_ERROR, "a second WELCOME");
            return;
        }
        if (version != WireFormat.VERSION) {
            close(CloseReason.VERSION_MISMATCH, "follower speaks version " + WireFormat.VERSION + ", leader " + version);
            return;
        }
        if (clusterId != followerStreams.getClusterId()) {
            close(CloseReason.CLUSTER_MISMATCH, "follower is of cluster "
                    + Integer.toHexString(followerStreams.getClusterId()) + ", leader " + Integer.toHexString(clusterId));
            return;
        }
        long currentEpoch = nodeEpoch.getAsLong();
        if (epoch < currentEpoch) {
            close(CloseReason.STALE_EPOCH, "leader is at epoch " + epoch + ", this follower at " + currentEpoch);
            return;
        }
        if (lane >= lanes) {
            close(CloseReason.PROTOCOL_ERROR, "a WELCOME on lane " + lane + " of " + lanes);
            return;
        }
        FollowedLeader welcomed = new FollowedLeader(leaderId, epoch, leadership);
        String refusal = leaderLanes.refuseLeader(lane, welcomed);
        if (refusal != null) {
            close(CloseReason.LEADER_MISMATCH, refusal);
            return;
        }
        this.leader = welcomed;
        Negotiation negotiation = keyExchange.negotiate(leaderMode);
        if (negotiation == Negotiation.REFUSED) {
            close(CloseReason.ENCRYPTION_REQUIRED, "this follower's encryption is " + keyExchange.getMode()
                    + ", the leader's " + leaderMode);
            return;
        }
        streamLanes = lanes;
        streamResumeOffset = resumeOffset;
        if (negotiation == Negotiation.ENCRYPTED) {
            confirmKeys(epoch, clusterId, leaderId, leadership, resumeOffset, lanes, leaderMode, leaderNonce);
            state = State.AWAITING_KEY_ACCEPTANCE;
            return;
        }
        if (negotiation == Negotiation.CLEAR_AGAINST_PREFERENCE) {
            log.error("Following leader {} in clear on lane {}: this follower prefers encryption, the leader has it "
                    + "disabled", leaderId, lane);
        }
        startStreaming();
    }

    private void startStreaming() {
        leaderLanes.lanesAnnounced(streamLanes);
        boolean resumed = streamResumeOffset != WireFormat.NO_RESUME;
        FollowedLeader followed = followed();
        followerStreams.streamStarted(lane, resumed, followed.getEpoch(), followed.getLeadership());
        state = State.STREAMING;
        ackDue = true;
        if (keyAgreement.getKeys() != null) {
            log.info("Following leader {} encrypted on lane {}, {}", followed.getId(), lane, keyExchange.describeCipher());
        }
        log.info("Following leader {} through {} at epoch {} on lane {} of {}, {}", followed.getId(), getAddress(),
                followed.getEpoch(), lane, streamLanes,
                resumed ? "resuming at offset " + streamResumeOffset : "from its log tail, needing a snapshot");
    }

    /**
     * Sent before anything else this connection answers, so the leader verifies it before it streams.
     */
    private void confirmKeys(long epoch, int clusterId, String leaderId, long leadership, long resumeOffset,
                             int lanes, EncryptionMode leaderMode, byte[] leaderNonce) {
        keyAgreement.agree(leaderNonce, FrameEncoder.welcomeBytes(epoch, clusterId, leaderId, leadership,
                resumeOffset, lanes, leaderMode, leaderNonce));
        byte[] confirmation = keyAgreement.confirmation();
        frameOpener = keyAgreement.newOpener();
        ByteBuffer frame = answers.claim(FrameEncoder.fixedBytes(FrameType.KEY_CONFIRMATION));
        answers.sendKeyConfirmation(frame, FrameEncoder.keyConfirmation(frame, 0, nodeEpoch.getAsLong(), confirmation),
                keyAgreement.newSealer());
    }

    @Override
    public void onStream(long epoch, int streamKey, StreamReplicationMode replicationMode, String streamName,
                         @Nullable String storageIdentity) {
        if (!acceptsFrame(epoch)) {
            return;
        }
        if (!followerStreams.carries(lane, streamKey)) {
            close(CloseReason.PROTOCOL_ERROR, "stream key " + streamKey + " on lane " + lane + " of "
                    + followerStreams.getLanes());
            return;
        }
        if (!streamsAnnounced) {
            streamFramesBeforeAnnounced++;
        }
        sendStreamAnswer(streamKey, followerStreams.bind(streamKey, streamName, replicationMode, storageIdentity));
    }

    @Override
    public void onStreamsAnnounced(long epoch, int announcedCount) {
        if (!acceptsFrame(epoch)) {
            return;
        }
        if (streamsAnnounced) {
            close(CloseReason.PROTOCOL_ERROR, "a second STREAMS_ANNOUNCED");
            return;
        }
        if (announcedCount != streamFramesBeforeAnnounced) {
            close(CloseReason.PROTOCOL_ERROR, "STREAMS_ANNOUNCED counts " + announcedCount + " streams, "
                    + streamFramesBeforeAnnounced + " were announced");
            return;
        }
        streamsAnnounced = true;
        followerStreams.streamsAnnounced(lane);
        ackDue = true;
    }

    private void sendStreamAnswer(int streamKey, StreamAnswer answer) {
        CatchUp catchUp = followerStreams.getCatchUp();
        long lastPosition = followerStreams.claim(lane, streamKey, answer, lastRecords);
        int proofLength = lastPosition < 0 ? 0 : lastRecords.writeProof(catchUp.getRecords(), proof, 0);
        ByteBuffer frame = answers.claim(FrameEncoder.fixedBytes(FrameType.STREAM_ANSWER) + proofLength);
        answers.send(frame, FrameEncoder.streamAnswer(frame, 0, followed().getEpoch(), streamKey, answer,
                catchUp.getCheck(), lastPosition, proof, 0, proofLength));
    }

    @Override
    public void onRecord(long epoch, long logOffset, int streamKey, byte contentType, byte flags, long position,
                         ByteBuffer buffer, int payloadIndex, int payloadLength) {
        if (!acceptsFrame(epoch)) {
            return;
        }
        if (!followerStreams.apply(lane, logOffset, streamKey, contentType, flags, position, buffer,
                payloadIndex, payloadLength)) {
            close(CloseReason.PROTOCOL_ERROR, "a RECORD for stream key " + streamKey
                    + " never announced on this lane, or a fragment out of its payload");
            return;
        }
        recordsRead++;
        ackDue = true;
    }

    @Override
    public void onHeartbeat(long epoch, long logTailOffset) {
        if (acceptsFrame(epoch)) {
            ackDue = true;
        }
    }

    @Override
    public void onClose(long epoch, CloseReason reason, String text) {
        boolean handedOver = reason == CloseReason.SHUTDOWN && state == State.STREAMING
                && epoch == followed().getEpoch();
        if (handedOver) {
            log.info("Leader {} stopped cleanly and handed over: {}", leaderName(), text);
            answerHandOver();
        } else if (reason == CloseReason.RETRY_LATER) {
            log.info("Leader {} holds this follower off: {}", leaderName(), text);
        } else if (reason.isConfigurationError()) {
            log.error("Leader {} refused the replication stream: {} {}", leaderName(), reason, text);
        } else {
            log.warn("Leader {} closed the replication stream: {} {}", leaderName(), reason, text);
        }
        if (state != State.CLOSED) {
            followerStreams.getStats().getCloses().closed(reason);
        }
        state = State.CLOSED;
        ioSession.stop(handedOver ? Deadline.of(CLOSE_FLUSH) : Deadline.immediate());
    }

    /**
     * Writes what the frames before the CLOSE applied, then answers the leader, which counts this follower handed over
     * only on an answer flagged so, holding every record sent. Flagged only for a lane in sync, whose every stream is
     * then handed over here.
     */
    private void answerHandOver() {
        followerStreams.writeApplied(lane);
        followerStreams.handedOver(lane);
        boolean inSync = followerStreams.isLaneInSync(lane);
        ByteBuffer frame = answers.claim(FrameEncoder.fixedBytes(FrameType.ACK));
        answers.send(frame, FrameEncoder.ack(frame, 0, followed().getEpoch(), followerStreams.getLastAppliedOffset(lane),
                inSync, inSync, pendingWrites(inSync)));
    }

    /**
     * Applies every whole frame of a read, then acknowledges it. A frame that cannot be decoded or applied closes the
     * stream: the frames after it in the read are dropped, and the follower reconnects to resume after the last record
     * it applied rather than carrying on past a gap.
     */
    public void read(ByteBuffer message, FrameDecoder decoder) {
        int end = apply(message, message.position(), message.limit(), decoder);
        if (applyFailed) {
            message.position(message.limit());
            return;
        }
        endRead();
        message.position(end);
    }

    /**
     * Applies the whole frames from {@code index} to {@code limit}, a part of a read; {@link #endRead()} then writes
     * and acknowledges them.
     *
     * @return where the last whole frame ends, {@code limit} once a frame failed
     */
    int apply(ByteBuffer frames, int index, int limit, FrameDecoder decoder) {
        if (applyFailed) {
            return limit;
        }
        int start = index;
        try {
            int consumed;
            while ((consumed = decoder.decode(frames, index, limit - index, this, openerOf(frames, index, limit))) > 0) {
                index += consumed;
            }
            countReceived(index - start);
            return index;
        } catch (WireFormatException e) {
            failed(CloseReason.PROTOCOL_ERROR, e.getMessage());
        } catch (RuntimeException e) {
            log.warn("Failed to apply what leader {} sent", leaderName(), e);
            failed(CloseReason.APPLY_FAILED, e.toString());
        }
        return limit;
    }

    private void countReceived(int bytes) {
        followerStreams.getStats().received(bytes, recordsRead);
        recordsRead = 0;
    }

    /**
     * Until the leader accepts the keys, it seals nothing: a refusal comes as a clear CLOSE.
     */
    private FrameCipher openerOf(ByteBuffer frames, int index, int limit) {
        boolean closeBeforeAcceptance = state == State.AWAITING_KEY_ACCEPTANCE && limit - index > WireFormat.OFFSET_TYPE
                && frames.get(index + WireFormat.OFFSET_TYPE) == FrameType.CLOSE.getCode();
        return closeBeforeAcceptance ? FrameCipher.CLEAR : frameOpener;
    }

    /**
     * Writes and acknowledges what the frames applied since the last call left pending, unless one failed: those
     * after it are dropped, and the follower reconnects to resume after the last record it applied.
     */
    void endRead() {
        if (applyFailed) {
            return;
        }
        try {
            writeAndAck();
        } catch (RuntimeException e) {
            log.warn("Failed to apply what leader {} sent", leaderName(), e);
            failed(CloseReason.APPLY_FAILED, e.toString());
        }
    }

    private void failed(CloseReason reason, String text) {
        applyFailed = true;
        close(reason, text);
    }

    private void writeAndAck() {
        long received = followerStreams.takeReceivedToAck(lane);
        if (state == State.STREAMING && received > followerStreams.getLastAppliedOffset(lane)) {
            if (!isReceivedAckedOnRead()) {
                ByteBuffer frame = answers.claim(FrameEncoder.fixedBytes(FrameType.RECEIVED));
                answers.send(frame, FrameEncoder.received(frame, 0, followed().getEpoch(), received));
            }
            long receivedSentNanos = clock.nanoTime();
            followerStreams.writeApplied(lane);
            followerStreams.getReceivedWriteLatency().record(clock.nanoTime() - receivedSentNanos);
        } else {
            followerStreams.writeApplied(lane);
        }
        if (state == State.STREAMING) {
            bindStreamsAgain();
        }
        if (!ackDue || state != State.STREAMING) {
            return;
        }
        ackDue = false;
        boolean inSync = followerStreams.isLaneInSync(lane);
        ByteBuffer frame = answers.claim(FrameEncoder.fixedBytes(FrameType.ACK));
        answers.send(frame, FrameEncoder.ack(frame, 0, followed().getEpoch(), followerStreams.getLastAppliedOffset(lane),
                inSync, false, pendingWrites(inSync)));
    }

    /**
     * At most once a check interval, as it asks every stream's sink, and at once on turning in sync, when the leader
     * starts to trust it.
     */
    private long pendingWrites(boolean inSync) {
        long now = clock.nanoTime();
        if (!pendingWritesRead || inSync != ackedInSync || now - pendingWritesReadNanos >= checkIntervalNanos) {
            pendingWritesRead = true;
            ackedInSync = inSync;
            pendingWritesReadNanos = now;
            pendingWrites = followerStreams.getPendingWrites(lane);
        }
        return pendingWrites;
    }

    /**
     * At most once a check interval: the sinks look each stream up, and a refusal is rare.
     */
    private void bindStreamsAgain() {
        long now = clock.nanoTime();
        if (now - rebindCheckedNanos < checkIntervalNanos || !followerStreams.hasStreamsToBindAgain(lane)) {
            return;
        }
        rebindCheckedNanos = now;
        followerStreams.bindAgain(lane, sendBoundAnswer);
    }

    /**
     * The leader's first frame after a KEY_CONFIRMATION starts the stream: it sends none before it verified it.
     */
    private boolean acceptsFrame(long epoch) {
        State current = state;
        if (current != State.STREAMING && current != State.AWAITING_KEY_ACCEPTANCE) {
            close(CloseReason.PROTOCOL_ERROR, "a frame before WELCOME");
            return false;
        }
        long streamEpoch = followed().getEpoch();
        if (epoch != streamEpoch) {
            close(CloseReason.STALE_EPOCH, "a frame of epoch " + epoch + " in a stream of epoch " + streamEpoch);
            return false;
        }
        if (current == State.AWAITING_KEY_ACCEPTANCE) {
            startStreaming();
        }
        return true;
    }

    @Override
    public void onSnapshotBegin(long epoch, int streamKey, long snapshotOffset, long fromPosition, ByteBuffer buffer,
                                int stateIndex, int stateLength) {
        if (acceptsFrame(epoch)
                && !followerStreams.snapshotBegin(lane, streamKey, fromPosition, buffer, stateIndex, stateLength)) {
            close(CloseReason.PROTOCOL_ERROR, "a snapshot of stream key " + streamKey + " from position "
                    + fromPosition + ", not replicated here or past what it holds");
        }
    }

    @Override
    public void onSnapshotRecord(long epoch, int streamKey, byte contentType, byte flags, long position,
                                 ByteBuffer buffer, int payloadIndex, int payloadLength) {
        if (acceptsFrame(epoch) && !followerStreams.snapshotRecord(lane, streamKey, contentType, flags, position,
                buffer, payloadIndex, payloadLength)) {
            close(CloseReason.PROTOCOL_ERROR, "a snapshot record of stream key " + streamKey
                    + " not replicated here, or a fragment out of its payload");
        }
    }

    /**
     * Tells the leader the stream is now in sync, which is when its {@code SYNC} writes start waiting for this
     * follower.
     */
    @Override
    public void onSnapshotEnd(long epoch, int streamKey, int recordCount, ByteBuffer buffer, int stateIndex,
                              int stateLength) {
        if (!acceptsFrame(epoch)) {
            return;
        }
        if (!followerStreams.snapshotEnd(lane, streamKey, recordCount, buffer, stateIndex, stateLength)) {
            close(CloseReason.PROTOCOL_ERROR, "a snapshot of stream key " + streamKey + " that does not end with "
                    + recordCount + " records received");
            return;
        }
        followerStreams.getStats().snapshotReceived(recordCount);
        sendStreamAnswer(streamKey, StreamAnswer.REPLICATING);
        ackDue = true;
    }

    /**
     * The leader's id, or its address before its WELCOME named it: a leader may close before sending one.
     */
    private String leaderName() {
        String id = getLeaderId();
        return id != null ? id : "at " + ioSession.getSocketAddress();
    }

    /**
     * Sends a CLOSE and disconnects, the connection flushing it first; the client connects again.
     */
    void close(CloseReason reason, String text) {
        if (state == State.CLOSED) {
            return;
        }
        followerStreams.getStats().getCloses().closed(reason);
        String shortText = FrameEncoder.closeText(text);
        if (reason.isConfigurationError()) {
            log.error("Closing the replication stream from leader {}: {} {}", leaderName(), reason, shortText);
        } else {
            log.warn("Closing the replication stream from leader {}: {} {}", leaderName(), reason, shortText);
        }
        state = State.CLOSED;
        ByteBuffer frame = answers.claim(FrameEncoder.bytesWith(FrameType.CLOSE, shortText));
        answers.send(frame, FrameEncoder.close(frame, 0, nodeEpoch.getAsLong(), reason, shortText));
        ioSession.stop(Deadline.of(CLOSE_FLUSH));
    }

    /**
     * From another lane's thread: this connection applies none of the frames it reads from now on, and disconnects.
     * {@link #isDetached()} then says when the frame it may be applying is done.
     */
    void fence() {
        if (state != State.CLOSED) {
            followerStreams.getStats().getCloses().closed(CloseReason.LEADER_MISMATCH);
        }
        state = State.CLOSED;
        ioSession.processTask(() -> ioSession.stop(Deadline.immediate()), (task, disconnected) -> {
        });
    }

    /**
     * On the thread applying the frames, after the last.
     */
    void disconnected() {
        if (state != State.CLOSED) {
            followerStreams.getStats().getCloses().disconnected();
        }
        state = State.CLOSED;
        detached = true;
    }

    public enum State {
        AWAITING_WELCOME,
        AWAITING_KEY_ACCEPTANCE,
        STREAMING,
        CLOSED
    }
}
