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

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.api.Server;
import org.lolaf.betty.api.ServerBuilder;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.settings.IOBufferPoolSettings;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.ss.SelectStrategy;
import org.lolaf.betty.api.stats.IOBufferPoolStats;
import org.lolaf.replicos.CatchUp;
import org.lolaf.replicos.LeaderSettings;
import org.lolaf.replicos.encryption.KeyExchange;
import org.lolaf.replicos.log.ReplicationLogs;
import org.lolaf.replicos.spi.ReplicationClock;
import org.lolaf.replicos.spi.WireFormatException;
import org.lolaf.replicos.wire.CloseReason;
import org.lolaf.replicos.wire.FrameDecoder;
import org.lolaf.replicos.wire.WireFormat;
import org.lolaf.ringos.Deadline;

import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * The leader's replication server: accepts its follower, and streams the log to it through a {@link FollowerConnection}.
 */
@Slf4j
@RequiredArgsConstructor
public final class ReplicationServer {

    /**
     * Frames from a follower are small: a HELLO is the largest, its node id at most 64 KiB.
     */
    private static final int MAX_INBOUND_FRAME_BYTES = 128 * 1024;

    private final LeaderSettings settings;
    private final StreamRegistry streams;
    private final ReplicationLogs logs;
    private final Followers followers;
    private final LongSupplier nodeEpoch;
    private final long leadership;
    private final String leaderId;
    private final CatchUp catchUp;
    private final SelectStrategy selectStrategy;
    private final ReplicationStats stats;
    private final ReplicationClock clock;
    private final KeyExchange keyExchange;
    private IOWorkersGroup ioWorkers;
    private Server server;
    private volatile boolean handedOver;

    private static void launchSender(Runnable loop) {
        Thread thread = new Thread(loop, "replication-sender");
        thread.setDaemon(true);
        thread.start();
    }

    public void start() {
        logs.openAppends();
        ioWorkers = IOWorkersGroupSettings.builder().id("replication-leader")
                .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder().selectStrategy(selectStrategy)
                        .ioThreadCount(logs.count()).build())
                .build().newInstance();
        server = ServerBuilder.builder()
                .id("replication-leader")
                .bindAddress(settings.getBindAddress())
                .ioWorkersGroup(ioWorkers)
                .ioSettings(IOSettings.builder()
                        .readBufferSize(WireFormat.READ_BUFFER_BYTES)
                        .maxReadBufferSize(Math.max(WireFormat.READ_BUFFER_BYTES, MAX_INBOUND_FRAME_BYTES))
                        .socketOptions(Map.of(StandardSocketOptions.TCP_NODELAY, true))
                        .writeIoBufferPoolSettings(IOBufferPoolSettings.builder()
                                .zone(IOBufferPoolSettings.IOBufferPoolZone.builder().bufferSize(256).poolSize(64).build())
                                .ioBufferPoolStatsProvider((session, pool) -> new PoolMisses())
                                .build())
                        .build())
                .ioEventsListener(new Listener())
                .build().newInstance();
        server.start();
        log.info("Replication leader listening on {}", settings.getBindAddress());
    }

    /**
     * Hands over to every follower together, for a leader stopping cleanly, so one slow to answer delays no other; see
     * {@link FollowerConnection#advanceHandOver}. Refuses appends first, until the next leadership
     * {@link #start() starts}, so the tail each follower is sent up to is the last. Once a lane of a follower was told,
     * the server refuses the followers connecting.
     *
     * @return the ids of the followers sent the whole log and the hand over on each of their lanes
     */
    public Set<String> handOver(Deadline deadline) {
        handedOver = true;
        long[] tails = logs.closeAppends();
        List<FollowerConnection> connections = List.copyOf(followers.connections());
        deadline.waitAsLongAs(() -> advanceHandOvers(connections, tails));
        Map<String, Set<Integer>> toldLanes = connections.stream()
                .filter(connection -> connection.finishHandOver() && connection.getFollowerId() != null)
                .collect(Collectors.groupingBy(FollowerConnection::getFollowerId,
                        Collectors.mapping(FollowerConnection::getLane, Collectors.toSet())));
        handedOver = !toldLanes.isEmpty();
        return toldLanes.entrySet().stream()
                .filter(follower -> follower.getValue().size() == logs.count())
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }

    private static boolean advanceHandOvers(List<FollowerConnection> connections, long[] tails) {
        boolean waiting = false;
        for (FollowerConnection connection : connections) {
            waiting |= connection.advanceHandOver(tails[connection.getLane()]);
        }
        return waiting;
    }

    public void stop(Deadline deadline) {
        followers.connections().forEach(FollowerConnection::leaderStopped);
        if (server != null) {
            server.stop(deadline);
        }
        if (ioWorkers != null) {
            ioWorkers.stop(deadline);
        }
    }

    /**
     * Counts the buffers betty allocated for want of a pooled one: for a WELCOME only, the connections owning their batches.
     */
    private final class PoolMisses implements IOBufferPoolStats {

        @Override
        public void onOversizeBufferMiss(IOSession ioSession, int missCount) {
            stats.sendBuffersAllocated(missCount);
        }

        @Override
        public void onStarvedPoolBufferMiss(IOSession ioSession, int bufferSizeZone, int missCount) {
            stats.sendBuffersAllocated(missCount);
        }
    }

    private final class Listener implements IOEventsListener {

        private final FrameDecoder decoder;

        private Listener() {
            this.decoder = new FrameDecoder(MAX_INBOUND_FRAME_BYTES);
        }

        @Override
        public void onConnected(IOSession session) {
            if (handedOver) {
                session.stop(Deadline.immediate());
                return;
            }
            FollowerConnection connection = new FollowerConnection(session, settings, streams, logs, nodeEpoch,
                    leadership, leaderId, catchUp, stats, ReplicationServer::launchSender, clock, keyExchange, followers);
            session.setAttachment(connection);
            followers.add(connection);
        }

        @Override
        public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
            FollowerConnection connection = session.getAttachment();
            int index = message.position();
            try {
                int consumed;
                while ((consumed = decoder.decode(message, index, message.limit() - index, connection, connection.getAnswerOpener())) > 0) {
                    index += consumed;
                }
            } catch (WireFormatException e) {
                connection.close(CloseReason.PROTOCOL_ERROR, e.getMessage());
                index = message.limit();
            }
            message.position(index);
            followers.wakeWaiters();
        }

        @Override
        public void onDisconnected(IOSession session) {
            if (session == null) {
                return;
            }
            FollowerConnection connection = session.getAttachment();
            if (connection != null) {
                connection.disconnected();
                followers.remove(connection);
            }
        }

        @Override
        public void onWatermarkEvent(IOSession session, boolean highWatermarkReached, long bytesLeftToWrite) {
            FollowerConnection connection = session.getAttachment();
            connection.onWriteWatermark(highWatermarkReached);
        }
    }
}
