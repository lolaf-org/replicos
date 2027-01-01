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

import org.jspecify.annotations.Nullable;
import org.lolaf.replicos.spi.StreamAnswer;
import org.lolaf.replicos.wire.CatchUpCheck;
import org.lolaf.replicos.wire.FrameEncoder;
import org.lolaf.replicos.wire.RecordDigest;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * A lane's streams on one follower, by stream key: where each stands, and what the follower last answered for it,
 * which keeps a refusal's reason. Only the sender thread grows it, as it announces a stream; a stream is written from
 * then on by the connection's IO and sender threads, and read by any, without a lock: growing copies the streams, never
 * replaces one, so no write is lost to it. Only growing allocates.
 */
final class StreamSyncs {

    private static final int INITIAL_CAPACITY = 16;

    private volatile StreamSync[] streams;

    StreamSyncs() {
        this.streams = grown(new StreamSync[0], INITIAL_CAPACITY);
    }

    private static StreamSync[] grown(StreamSync[] from, int capacity) {
        StreamSync[] grown = Arrays.copyOf(from, capacity);
        for (int key = from.length; key < capacity; key++) {
            grown[key] = new StreamSync();
        }
        return grown;
    }

    /**
     * Null for a stream not announced to the follower.
     */
    @Nullable StreamSyncState get(int streamKey) {
        StreamSync[] current = streams;
        return streamKey < current.length ? current[streamKey].state : null;
    }

    /**
     * Null until the follower answered the stream's announcement.
     */
    @Nullable StreamAnswer getAnswer(int streamKey) {
        StreamSync[] current = streams;
        return streamKey < current.length ? current[streamKey].answer : null;
    }

    /**
     * Sender thread only.
     */
    void announced(int streamKey) {
        StreamSync[] current = streams;
        if (streamKey >= current.length) {
            current = grown(current, Math.max(streamKey + 1, current.length * 2));
            streams = current;
        }
        current[streamKey].state = StreamSyncState.ANNOUNCED;
    }

    /**
     * Only for an announced stream.
     */
    void set(int streamKey, StreamSyncState state) {
        streams[streamKey].state = state;
    }

    boolean compareAndSet(int streamKey, StreamSyncState expected, StreamSyncState state) {
        StreamSync[] current = streams;
        return streamKey < current.length && current[streamKey].compareAndSet(expected, state);
    }

    /**
     * Only for an announced stream.
     */
    void answered(int streamKey, StreamAnswer answer) {
        streams[streamKey].answer = answer;
    }

    /**
     * Keeps what the follower's last answer for the stream says it holds; a proof longer than any is kept as none.
     * Only for an announced stream.
     */
    void claimed(int streamKey, CatchUpCheck check, long lastPosition, ByteBuffer proof, int proofIndex,
                 int proofLength) {
        Claim claim = streams[streamKey].claim;
        synchronized (claim) {
            claim.check = check;
            claim.lastPosition = lastPosition;
            claim.proofLength = proofLength > RecordDigest.PROOF_BYTES ? 0 : proofLength;
            FrameEncoder.copy(proof, proofIndex, claim.proof, 0, claim.proofLength);
        }
    }

    /**
     * Only for an announced stream.
     */
    void copyClaim(int streamKey, Claim into) {
        Claim claim = streams[streamKey].claim;
        synchronized (claim) {
            into.check = claim.check;
            into.lastPosition = claim.lastPosition;
            into.proofLength = claim.proofLength;
            FrameEncoder.copy(claim.proof, 0, into.proof, 0, claim.proofLength);
        }
    }

    boolean isSnapshotInProgress(int streamCount) {
        return isAny(StreamSyncState.SNAPSHOT_PENDING, streamCount) || isAny(StreamSyncState.SNAPSHOT_SENT, streamCount);
    }

    boolean isAny(StreamSyncState state, int streamCount) {
        for (int key = 0; key < streamCount; key++) {
            if (get(key) == state) {
                return true;
            }
        }
        return false;
    }

    private static final class StreamSync {

        private static final AtomicReferenceFieldUpdater<StreamSync, StreamSyncState> STATE =
                AtomicReferenceFieldUpdater.newUpdater(StreamSync.class, StreamSyncState.class, "state");
        private final Claim claim;
        private volatile @Nullable StreamSyncState state;
        private volatile @Nullable StreamAnswer answer;

        private StreamSync() {
            this.claim = new Claim();
        }

        boolean compareAndSet(StreamSyncState expected, StreamSyncState changed) {
            return STATE.compareAndSet(this, expected, changed);
        }
    }

    /**
     * What a follower says it holds of a stream, as its STREAM_ANSWER carried it.
     */
    static final class Claim {

        final ByteBuffer proof;
        CatchUpCheck check;
        long lastPosition;
        int proofLength;

        Claim() {
            this.check = CatchUpCheck.FULL_COPY;
            this.lastPosition = -1;
            this.proof = ByteBuffer.allocate(RecordDigest.PROOF_BYTES);
        }
    }
}
