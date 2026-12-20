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
import org.lolaf.replicos.wire.FrameCipher;
import org.lolaf.replicos.wire.FrameEncoder;
import org.lolaf.replicos.wire.FrameType;

import java.nio.ByteBuffer;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Announces to one follower the streams of its lane ahead of their records: each once in key order, then
 * STREAMS_ANNOUNCED, then again any reannounced. Sender thread, but for {@link #reannounce}.
 */
final class StreamAnnouncer {

    private final FollowerConnection connection;
    private final StreamRegistry streams;
    private final StreamSyncs syncs;
    private final SnapshotSender snapshots;
    private final Queue<Integer> streamsToAnnounceAgain;
    private final AckRequests ackRequests;
    /**
     * The next stream key to announce, every key below it announced.
     */
    @Getter
    private int nextToAnnounce;
    private int firstPassAnnounced;
    private boolean streamsAnnounced;

    StreamAnnouncer(FollowerConnection connection, StreamRegistry streams, StreamSyncs syncs,
                    SnapshotSender snapshots, AckRequests ackRequests) {
        this.streamsToAnnounceAgain = new ConcurrentLinkedQueue<>();
        this.ackRequests = ackRequests;
        this.connection = connection;
        this.streams = streams;
        this.syncs = syncs;
        this.snapshots = snapshots;
    }

    /**
     * Fills {@code dst} from index 0, up to its limit, with what the follower has yet to be announced.
     *
     * @return the bytes filled
     */
    int announce(ByteBuffer dst, long currentEpoch, FrameCipher sealer) {
        int filled = 0;
        while (nextToAnnounce < streams.count()) {
            if (connection.carries(nextToAnnounce)) {
                int bytes = streamFrame(dst, filled, currentEpoch, streams.get(nextToAnnounce), sealer);
                if (bytes == 0) {
                    return filled;
                }
                filled += bytes;
                if (!streamsAnnounced) {
                    firstPassAnnounced++;
                }
            }
            nextToAnnounce++;
        }
        if (!streamsAnnounced) {
            if (dst.limit() - filled < FrameEncoder.fixedBytes(FrameType.STREAMS_ANNOUNCED)) {
                return filled;
            }
            filled += sealer.seal(dst, filled, FrameEncoder.streamsAnnounced(dst, filled, currentEpoch, firstPassAnnounced));
            streamsAnnounced = true;
        }
        Integer key;
        while ((key = streamsToAnnounceAgain.peek()) != null) {
            // a key not announced yet goes out with its current mode once it is
            if (key < nextToAnnounce && connection.carries(key)) {
                int bytes = streamFrame(dst, filled, currentEpoch, streams.get(key), sealer);
                if (bytes == 0) {
                    return filled;
                }
                filled += bytes;
                if (snapshots.isOf(key)) {
                    snapshots.cancel();
                }
            }
            streamsToAnnounceAgain.poll();
        }
        return filled;
    }

    /**
     * @return the bytes written, 0 when the frame does not fit
     */
    private int streamFrame(ByteBuffer dst, int index, long currentEpoch, StreamRegistration stream,
                            FrameCipher sealer) {
        String name = stream.getStreamName();
        StreamRegistration.Replication replication = stream.getReplication();
        if (dst.limit() - index < FrameEncoder.bytesWith(FrameType.STREAM, name, replication.getStorageIdentity())) {
            return 0;
        }
        syncs.announced(stream.getKey());
        connection.leftSync(stream.getKey());
        ackRequests.onStreamAnnounced(stream.getKey(), replication.getMode());
        return sealer.seal(dst, index, FrameEncoder.stream(dst, index, currentEpoch, stream.getKey(),
                replication.getMode(), name, replication.getStorageIdentity()));
    }

    /**
     * See {@link org.lolaf.replicos.RegisteredStream#reconfigure}. Any thread.
     */
    void reannounce(int streamKey) {
        streamsToAnnounceAgain.add(streamKey);
    }
}
