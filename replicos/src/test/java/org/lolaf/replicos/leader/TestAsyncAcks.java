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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lolaf.replicos.EncryptionMode;
import org.lolaf.replicos.LeaderSettings;
import org.lolaf.replicos.journal.Journal;
import org.lolaf.replicos.journal.JournalStream;
import org.lolaf.replicos.spi.LatencyRecorder;
import org.lolaf.replicos.spi.ReplicationMetrics;
import org.lolaf.replicos.spi.StreamReplicationMode;
import org.lolaf.replicos.spi.TestingReplicationClock;
import org.lolaf.replicos.testkit.TestingKeyExchanges;
import org.lolaf.replicos.wire.WireFormat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * When the leader asks a follower, with a heartbeat, to ack the records of its {@code ASYNC} streams.
 */
class TestAsyncAcks extends FollowerConnectionHarness {

    private static final Duration INTERVAL = Duration.ofMillis(1);

    private JournalStream async;

    @BeforeEach
    void addStream() {
        async = journal.add("async", StreamReplicationMode.ASYNC);
    }

    @AfterEach
    void disconnect() {
        connection.disconnected();
    }

    @Test
    void aBatchEndsWithARequestOncePerInterval() {
        filledByHand(settings());

        async.append("");
        async.append("");
        fill();
        assertThat(recordsAndRequests()).containsExactly("RECORD", "RECORD", "HEARTBEAT");

        async.append("");
        fill();
        assertThat(recordsAndRequests()).as("within the interval").containsExactly("RECORD");

        senderClock.advance(INTERVAL);
        async.append("");
        fill();
        assertThat(recordsAndRequests()).containsExactly("RECORD", "HEARTBEAT");
    }

    @Test
    void aSyncStreamsRecordIsAckedUnasked() {
        JournalStream sync = stream("sync");
        filledByHand(settings());

        async.append("");
        sync.append("");
        fill();
        assertThat(recordsAndRequests()).as("its ack covers the records before it").containsExactly("RECORD", "RECORD");

        sync.append("");
        async.append("");
        fill();
        assertThat(recordsAndRequests()).containsExactly("RECORD", "RECORD", "HEARTBEAT");
    }

    @Test
    void aBacklogIsAskedForEvery64KiBWhateverTheInterval() {
        journal = Journal.ofCapacity(1 << 20);
        async = journal.add("async", StreamReplicationMode.ASYNC);
        filledByHand(settings());
        async.append("");
        fill();
        recordsAndRequests();

        for (int i = 0; i < 20; i++) {
            async.append("x".repeat(10_000));
        }
        fill();

        assertThat(String.join(" ", recordsAndRequests())).isEqualTo(
                "RECORD ".repeat(8) + "HEARTBEAT " + "RECORD ".repeat(7) + "HEARTBEAT " + "RECORD ".repeat(5).trim());
    }

    @Test
    void withoutAnIntervalEveryBatchEndsWithARequest() {
        filledByHand(settings().asyncAckInterval(Duration.ZERO));

        async.append("");
        fill();
        async.append("");
        fill();

        assertThat(recordsAndRequests()).containsExactly("RECORD", "HEARTBEAT", "RECORD", "HEARTBEAT");
    }

    @Test
    void theLastRecordsAreAskedForOnceTheIntervalIsOverAndOnlyOnce() {
        sending(settings());
        async.append("");
        await().until(() -> countOf("HEARTBEAT") == 1);
        async.append("");
        await().until(() -> countOf("RECORD") == 2);
        awaitSenderTurn();
        assertThat(countOf("HEARTBEAT")).as("within the interval").isEqualTo(1);

        senderClock.advance(INTERVAL);
        await().until(() -> countOf("HEARTBEAT") == 2);

        senderClock.advance(INTERVAL.multipliedBy(10));
        awaitSenderTurn();
        assertThat(countOf("HEARTBEAT")).as("a follower not answering is not asked again").isEqualTo(2);
    }

    @Test
    void aRecordAWriteWaitsForIsAskedForAtOnce() {
        sending(settings());
        async.append("");
        await().until(() -> countOf("HEARTBEAT") == 1);
        long offset = async.append("");
        await().until(() -> countOf("RECORD") == 2);

        connection.ackAwaited(0, offset);

        await().until(() -> countOf("HEARTBEAT") == 2);
    }

    @Test
    void aFollowerNoWriteWaitsForIsNotAskedAtOnce() {
        sending(settings().syncFollower("another-follower"));
        async.append("");
        await().until(() -> countOf("HEARTBEAT") == 1);
        long offset = async.append("");
        await().until(() -> countOf("RECORD") == 2);

        connection.ackAwaited(0, offset);
        awaitSenderTurn();

        assertThat(countOf("HEARTBEAT")).isEqualTo(1);
    }

    @Test
    void recordsAckedMeanwhileAreNotAskedFor() {
        sending(settings());
        async.append("");
        await().until(() -> countOf("HEARTBEAT") == 1);
        long offset = async.append("");
        await().until(() -> countOf("RECORD") == 2);
        connection.onAck(EPOCH, offset, true, 0);

        senderClock.advance(INTERVAL);
        awaitSenderTurn();

        assertThat(countOf("HEARTBEAT")).isEqualTo(1);
    }

    @Test
    void theLongestRecordLeavesRoomForTheRequest() {
        journal = Journal.ofCapacity(1 << 20);
        async = journal.add("async", StreamReplicationMode.ASYNC);
        sending(settings());

        async.append("x".repeat(journal.getLogs().get(0).getMaxPayloadLength()));

        await().until(() -> countOf("HEARTBEAT") >= 2);
        assertThat(recordsAndRequests()).as("its first fragments").startsWith("RECORD", "HEARTBEAT", "RECORD", "HEARTBEAT");
    }

    @Test
    void theLagAndTheAckLatencyAreThoseOfTheRecordsAskedFor() {
        List<Long> lags = new ArrayList<>();
        List<Long> ackLatencies = new ArrayList<>();
        stats = new ReplicationStats(new SlowFollowers(Duration.ZERO, new TestingReplicationClock()), new ReplicationMetrics() {
            @Override
            public LatencyRecorder followerLag(String followerId, int lane) {
                return lags::add;
            }

            @Override
            public LatencyRecorder followerAckLatency(String followerId, int lane) {
                return ackLatencies::add;
            }
        });
        sending(settings());
        Duration roundTrip = Duration.ofNanos(20_000);

        long asked = async.append("");
        await().until(() -> countOf("HEARTBEAT") == 1);
        senderClock.advance(roundTrip);
        connection.onAck(EPOCH, asked, true, 0);
        async.append("");
        await().until(() -> countOf("RECORD") == 2);
        assertThat(connection.getLagNanos()).as("not asked for, so not timed").isZero();
        senderClock.advance(INTERVAL);
        await().until(() -> countOf("HEARTBEAT") == 2);
        senderClock.advance(roundTrip);
        connection.onAck(EPOCH, async.append(""), true, 0);

        assertThat(lags).containsExactly(roundTrip.toNanos(), roundTrip.toNanos());
        assertThat(ackLatencies).as("the second request followed no record").containsExactly(roundTrip.toNanos());
    }

    private LeaderSettings.LeaderSettingsBuilder settings() {
        return journal.settings().asyncAckInterval(INTERVAL);
    }

    private void filledByHand(LeaderSettings.LeaderSettingsBuilder settings) {
        connection = connectionFilledByHand(settings);
        hello();
        fill();
    }

    private void sending(LeaderSettings.LeaderSettingsBuilder settings) {
        connection = connectionOnSenderClock(settings, new Thread[1]);
        hello();
        await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
    }

    private void hello() {
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0,
                EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
    }

    /**
     * The types of the records and heartbeats sent since the last call.
     */
    private List<String> recordsAndRequests() {
        List<String> types = sent.frames.stream().map(frame -> frame.substring(0, frame.indexOf(' ')))
                .filter(type -> type.equals("RECORD") || type.equals("HEARTBEAT")).collect(Collectors.toList());
        sent.frames.clear();
        return types;
    }

    private long countOf(String type) {
        return List.copyOf(sent.frames).stream().filter(frame -> frame.startsWith(type + " ")).count();
    }
}
