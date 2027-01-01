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

import com.github.valfirst.slf4jtest.LoggingEvent;
import com.github.valfirst.slf4jtest.TestLogger;
import com.github.valfirst.slf4jtest.TestLoggerFactory;
import org.junit.jupiter.api.Test;
import org.lolaf.replicos.CatchUp;
import org.lolaf.replicos.EncryptionMode;
import org.lolaf.replicos.journal.Journal;
import org.lolaf.replicos.journal.JournalStream;
import org.lolaf.replicos.log.ReplicationLogs;
import org.lolaf.replicos.spi.*;
import org.lolaf.replicos.testkit.TestingKeyExchanges;
import org.lolaf.replicos.wire.*;
import org.lolaf.ringos.Deadline;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.LONG;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class TestFollowerConnection extends FollowerConnectionHarness {

    @Test
    void theSenderWritesOnlyItsOwnBuffersWhichAConnectionStoppingCannotFree() throws InterruptedException {
        JournalStream main = stream("main");
        Thread[] sender = new Thread[1];
        connection = new FollowerConnection(ioSession, journal.settings().heartbeatInterval(Duration.ofHours(1)).build(),
                journal.getStreams(), journal.getLogs(), () -> EPOCH, LEADERSHIP, "leader-a", CatchUp.fullCopy(), stats, loop -> {
            sender[0] = new Thread(loop);
            sender[0].start();
        }, new TestingReplicationClock(), TestingKeyExchanges.CLEAR, new Followers(new TestingReplicationClock()));
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
        main.append("");
        await().until(() -> batchesSent.get() == 2);

        connection.disconnected();
        sender[0].join();

        verify(ioSession, times(1)).borrow(anyInt());
        verify(ioSession, never()).send(any(ByteBuffer.class), any(), any(), eq(true));
        verify(ioSession, never()).unborrow(any());
    }

    @Test
    void aFollowerOwingAnAckAndSilentForTheStallTimeoutIsDropped() throws InterruptedException {
        JournalStream main = stream("main");
        Thread[] sender = new Thread[1];
        connection = connectionStallingAfter(Duration.ofMillis(100), sender);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
        main.append("");
        await().until(() -> batchesSent.get() == 2);
        senderClock.advance(Duration.ofMillis(100));
        awaitSenderTurn();
        assertThat(connection.getState()).as("silent for the timeout, not past it").isEqualTo(FollowerConnection.State.STREAMING);

        senderClock.advance(Duration.ofNanos(1));

        sender[0].join(5_000);
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
        assertThat(sent.frames).last().asString().startsWith("CLOSE epoch=7 STALLED");
    }

    @Test
    void aSlowFollowerStillAckingEachReadIsKept() {
        JournalStream main = stream("main");
        Thread[] sender = new Thread[1];
        connection = connectionStallingAfter(Duration.ofMillis(100), sender);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        try {
            await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
            for (int appended = 1; appended <= 10; appended++) {
                main.append("");
                int sent = appended + 1;
                await().until(() -> batchesSent.get() == sent);
                senderClock.advance(Duration.ofMillis(60));
                awaitSenderTurn();
                connection.onAck(EPOCH, 0, true, 0);
            }

            assertThat(connection.getState()).as("behind all along, never silent").isEqualTo(FollowerConnection.State.STREAMING);
        } finally {
            connection.disconnected();
        }
    }

    @Test
    void aWriteAfterALongIdleIsNotTakenForAStall() {
        JournalStream main = stream("main");
        Thread[] sender = new Thread[1];
        connection = connectionStallingAfter(Duration.ofMillis(100), sender);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        try {
            await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
            senderClock.advance(Duration.ofMillis(300));
            awaitSenderTurn();

            long offset = journal.getLogs().get(0).getTailOffset();
            main.append("");
            await().until(() -> batchesSent.get() == 2);
            senderClock.advance(Duration.ofMillis(30));
            awaitSenderTurn();
            assertThat(connection.getState()).as("owing since the write only").isEqualTo(FollowerConnection.State.STREAMING);
            connection.onAck(EPOCH, offset, true, 0);
            senderClock.advance(Duration.ofMillis(150));
            awaitSenderTurn();

            assertThat(connection.getState()).isEqualTo(FollowerConnection.State.STREAMING);
        } finally {
            connection.disconnected();
        }
    }

    @Test
    void aSenderDroppedWhileAHeartbeatIsDueWritesNothingAfterItsClose() {
        journal = Journal.ofCapacity(1024);
        Runnable[] sender = new Runnable[1];
        connection = new FollowerConnection(ioSession, journal.settings().heartbeatInterval(Duration.ofNanos(1)).build(),
                journal.getStreams(), journal.getLogs(), () -> EPOCH, LEADERSHIP, "leader-a", CatchUp.fullCopy(), stats, loop -> sender[0] = loop, new TestingReplicationClock(),
                TestingKeyExchanges.CLEAR, new Followers(new TestingReplicationClock()));
        JournalStream stream = stream("main");
        stream.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        for (int appended = 2; appended < 200; appended++) {
            stream.append("");
        }

        sender[0].run();

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
        assertThat(sent.frames).last().asString().startsWith("CLOSE epoch=7 TOO_SLOW");
        assertThat(sent.frames).noneMatch(frame -> frame.startsWith("HEARTBEAT"));
    }

    @Test
    void theSenderWaitsWhileEverySendBufferIsInFlightAndResumesOnceOneIsWritten() {
        JournalStream main = stream("main");
        connection = senderRunningConnection();
        holdingWrites = true;
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        try {
            await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
            for (int appended = 1; appended <= 3; appended++) {
                main.append("");
                int sent = appended + 1;
                await().until(() -> batchesSent.get() == sent);
            }

            awaitSenderTurn();
            assertThat(stats.getSendWaits()).as("all four in flight, nothing to send").isZero();

            main.append("");

            awaitSenderTurn();
            assertThat(batchesSent.get()).isEqualTo(4);
            assertThat(stats.getSendWaits()).as("a write held back").isEqualTo(1);
            main.append("");
            awaitSenderTurn();
            assertThat(stats.getSendWaits()).as("the same wait").isEqualTo(1);
            unwrittenBatches.poll().run();
            awaitSenderTurn();
            assertThat(batchesSent.get()).as("the batch written last is kept").isEqualTo(4);
            unwrittenBatches.poll().run();
            await().until(() -> batchesSent.get() == 5);
        } finally {
            connection.disconnected();
        }
    }

    @Test
    void aWriteHeldBackByTheWriteWatermarkIsASendWaitButTheWatermarkAloneIsNot() {
        JournalStream main = stream("main");
        connection = senderRunningConnection();
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        try {
            await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);

            connection.onWriteWatermark(true);
            awaitSenderTurn();
            assertThat(stats.getSendWaits()).isZero();

            main.append("");
            await().until(() -> stats.getSendWaits() == 1);

            connection.onWriteWatermark(false);
            await().until(() -> batchesSent.get() == 2);
        } finally {
            connection.disconnected();
        }
    }

    @Test
    void aSnapshotHeldBackIsASendWait() {
        streamHolding("main", 1_000);
        connection = senderRunningConnection(4 << 10);
        holdingWrites = true;
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        try {
            await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);

            answer(connection, 0, StreamAnswer.SNAPSHOT_NEEDED);

            await().until(() -> stats.getSendWaits() == 1);
            assertThat(batchesSent.get()).as("all four in flight").isEqualTo(4);
        } finally {
            connection.disconnected();
        }
    }

    @Test
    void anAckTellsWhatTheFollowerHasYetToWrite() {
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        connection.onAck(EPOCH, 0, true, 7);

        assertThat(connection.getAcks().getPendingWrites()).isEqualTo(7);
    }

    @Test
    void aFreshFollowerIsStreamedFromTheLogTail() {
        stream("main").append("");

        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.STREAMING);
        assertThat(connection.getFollowerId()).isEqualTo("follower-b");
        assertThat(sent.frames).containsExactly(
                "WELCOME epoch=7 version=1 leader=leader-a leadership=41 resume=-1 lanes=1",
                "STREAM epoch=7 key=0 SYNC_APPLIED name=main identity=leader-storage",
                "STREAMS_ANNOUNCED epoch=7 count=1");
    }

    @Test
    void theFirstAnnouncementEndsWithTheCountOfStreamsItAnnouncedOverAsManyBatchesAsItTakes() {
        stream("main").append("");
        stream("other").append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        int ackRequestRoom = FrameEncoder.fixedBytes(FrameType.HEARTBEAT) + WireFormat.TAG_BYTES;
        fill(FrameEncoder.bytesWith(FrameType.STREAM, "main", "leader-storage") + ackRequestRoom);
        assertThat(sent.frames).last().asString().startsWith("STREAM epoch=7 key=0 ");
        fill();

        assertThat(sent.frames).filteredOn(frame -> frame.startsWith("STREAM")).containsExactly(
                "STREAM epoch=7 key=0 SYNC_APPLIED name=main identity=leader-storage",
                "STREAM epoch=7 key=1 SYNC_APPLIED name=other identity=leader-storage",
                "STREAMS_ANNOUNCED epoch=7 count=2");
    }

    @Test
    void aLaneCarryingNoStreamAnnouncesNone() {
        journal = new Journal(new ReplicationLogs(2, 1 << 16), Duration.ofMillis(50));
        connection = connection();
        stream("main").append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 1, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        fill();

        assertThat(sent.frames).containsExactly("WELCOME epoch=7 version=1 leader=leader-a leadership=41 resume=-1 lanes=2",
                "STREAMS_ANNOUNCED epoch=7 count=0");
    }

    @Test
    void aLaneAnnouncesAndSendsOnlyTheStreamsItCarries() {
        journal = new Journal(new ReplicationLogs(2, 1 << 16), Duration.ofMillis(50));
        connection = connection();
        JournalStream main = stream("main");
        JournalStream other = stream("other");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 1, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        main.append("");
        other.append("");

        fill();

        assertThat(journal.getLogs().get(0).getTailOffset()).as("main, key 0").isPositive();
        assertThat(sent.frames).hasSize(4);
        assertThat(sent.frames.get(0)).endsWith("lanes=2");
        assertThat(sent.frames.get(1)).startsWith("STREAM epoch=7 key=1 ");
        assertThat(sent.frames.get(2)).isEqualTo("STREAMS_ANNOUNCED epoch=7 count=1");
        assertThat(sent.frames.get(3)).contains("key=1 type=1 pos=1");
        assertThat(connection.carries(0)).isFalse();
        assertThat(connection.carries(1)).isTrue();
    }

    @Test
    void aLaneIsInSyncOnceTheStreamsItCarriesAre() {
        journal = new Journal(new ReplicationLogs(2, 1 << 16), Duration.ofMillis(50));
        connection = connection();
        stream("main");
        stream("other");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 1, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();

        answer(connection, 1, StreamAnswer.REPLICATING);

        assertThat(connection.isLaneInSync(2)).as("main is another lane's").isTrue();
    }

    @Test
    void aFollowerResumesAfterItsLastAppliedRecordStillInTheLog() {
        JournalStream stream = stream("main");
        stream.append("");
        // entries without a payload are all one length, so the second starts halfway to the third
        stream.append("");
        long third = journal.getLogs().get(0).getTailOffset();
        long second = third / 2;
        stream.append("");

        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.STREAMING);
        assertThat(sent.frames).containsExactly(
                "WELCOME epoch=7 version=1 leader=leader-a leadership=41 resume=" + second + " lanes=1",
                "STREAM epoch=7 key=0 SYNC_APPLIED name=main identity=leader-storage",
                "STREAMS_ANNOUNCED epoch=7 count=1",
                "RECORD epoch=7 offset=" + second + " key=0 type=1 pos=2 payload=",
                "RECORD epoch=7 offset=" + third + " key=0 type=1 pos=3 payload=");
    }

    @Test
    void aFollowerWhoseLastAppliedRecordWasOverwrittenWhileAwayStreamsFromTheTailForASnapshot() {
        journal = Journal.ofCapacity(1024);
        connection = connection();
        JournalStream stream = stream("main");
        for (int appended = 1; appended < 200; appended++) {
            stream.append("");
        }

        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.STREAMING);
        assertThat(sent.frames).first().asString().contains("resume=-1 ");
        assertThat(stats.getTooSlowDrops()).as("nobody gated the writes while it was away").isZero();
    }

    @Test
    void aFollowerDroppedAsTooSlowIsAcceptedOnceItsHoldOffHasPassed() {
        TestingReplicationClock clock = new TestingReplicationClock();
        clock.toAdvanceableTime(Instant.parse("2026-11-01T10:00:00Z"));
        stats = new ReplicationStats(new SlowFollowers(Duration.ofSeconds(1), clock), ReplicationMetrics.NONE);
        stats.droppedTooSlow("follower-b", 0);
        connection = connection();
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);

        clock.advance(Duration.ofSeconds(1));
        connection = connection();
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.STREAMING);
        assertThat(sent.frames).last().asString().startsWith("WELCOME");
    }

    @Test
    void aFollowerOfAnEarlierEpochIsNotResumed() {
        stream("main").append("");

        connection.onHello(EPOCH - 1, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH - 1, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(sent.frames).first().asString().contains("resume=-1 ");
    }

    @Test
    void aFollowerOfAnotherLeadershipIsNotResumedEvenAtTheSameEpoch() {
        stream("main").append("");

        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP + 1, 0, 0,
                EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(sent.frames).first().asString().contains("resume=-1 ");
        assertThat(connection.getStatus(1).getAppliedOffset()).as("an offset in another log").isEqualTo(-1);
    }

    @Test
    void aFollowerResumingShowsTheOffsetItLastApplied() {
        stream("main").append("");

        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0,
                EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(connection.getStatus(1).getAppliedOffset()).isZero();
    }

    @Test
    void aFollowerOpeningALanePastTheCountIsClosed() {
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 1, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(sent.frames).singleElement().asString().startsWith("CLOSE epoch=7 NO_SUCH_LANE");
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
    }

    @Test
    void aFollowerOfAnotherClusterIsClosed() {
        connection.onHello(EPOCH, WireFormat.VERSION, 0x41505031, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(sent.frames).singleElement().asString()
                .isEqualTo("CLOSE epoch=7 CLUSTER_MISMATCH leader is of cluster " + Integer.toHexString(Journal.CLUSTER_ID)
                        + ", follower 41505031");
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
    }

    @Test
    void aFollowerOfAnotherVersionIsClosed() {
        connection.onHello(EPOCH, WireFormat.VERSION + 1, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(sent.frames).singleElement().asString().startsWith("CLOSE epoch=7 VERSION_MISMATCH");
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
        verify(ioSession).stop(any(Deadline.class));
    }

    @Test
    void aLeaderBehindItsFollowersEpochClosesTheStreamAsStale() {
        connection.onHello(EPOCH + 1, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH + 1, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(sent.frames).singleElement().asString().startsWith("CLOSE epoch=7 STALE_EPOCH");
    }

    @Test
    void aFrameAFollowerNeverSendsIsAProtocolError() {
        assertThatThrownBy(() -> connection.onHeartbeat(EPOCH, 0)).isInstanceOf(WireFormatException.class)
                .hasMessage("Unexpected HEARTBEAT frame");
    }

    @Test
    void aFollowerAWriteWaitedTheLogFullTimeoutForIsDroppedAsTooSlowAndClosedByItsSender() {
        journal = Journal.ofCapacity(1024);
        Runnable[] sender = new Runnable[1];
        connection = new FollowerConnection(ioSession, journal.settings().heartbeatInterval(Duration.ofHours(1)).build(),
                journal.getStreams(), journal.getLogs(), () -> EPOCH, LEADERSHIP, "leader-a", CatchUp.fullCopy(), stats, loop -> sender[0] = loop, new TestingReplicationClock(),
                TestingKeyExchanges.CLEAR, new Followers(new TestingReplicationClock()));
        JournalStream stream = stream("main");
        stream.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        for (int appended = 2; appended < 200; appended++) {
            stream.append("");
        }
        assertThat(connection.getState()).as("the write only marks it").isEqualTo(FollowerConnection.State.DROPPED_AS_TOO_SLOW);
        assertThat(sent.frames).noneMatch(frame -> frame.startsWith("CLOSE"));
        verify(ioSession, never()).stop(any());

        sender[0].run();

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
        assertThat(sent.frames).noneMatch(frame -> frame.startsWith("RECORD"));
        assertThat(sent.frames).filteredOn(frame -> frame.startsWith("CLOSE")).singleElement().asString()
                .startsWith("CLOSE epoch=7 TOO_SLOW");
        assertThat(stats.getTooSlowDrops()).isEqualTo(1);
        assertThat(stats.getCloses().toMap()).isEqualTo(Map.of("TOO_SLOW", 1L));
        assertThat(journal.getWriterStats()).isNotNull().satisfies(writer -> assertThat(writer.getLogFullWaits())
                .as("the next appends found room").isEqualTo(1));
        assertThat(journal.getLogFullWaitNanos()).singleElement().asInstanceOf(LONG)
                .as("the log full timeout").isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(50));
    }

    @Test
    void aStreamingFollowerHoldsWritesBackUntilItReadsWhatTheyWouldOverwrite() throws InterruptedException {
        journal = new Journal(new ReplicationLogs(1, 1024), Duration.ofMinutes(1));
        connection = connection();
        JournalStream stream = stream("main");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        CountDownLatch written = new CountDownLatch(1);
        Thread writer = new Thread(() -> {
            for (int appended = 1; appended < 200; appended++) {
                stream.append("");
            }
            written.countDown();
        });
        writer.start();

        assertThat(written.await(100, TimeUnit.MILLISECONDS)).as("held back by the follower").isFalse();
        while (written.getCount() > 0) {
            fill();
        }
        writer.join();
        fill();

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.STREAMING);
        assertThat(sent.frames).filteredOn(frame -> frame.startsWith("RECORD")).hasSize(199);
    }

    @Test
    void aFollowerDroppedAsTooSlowIsRefusedWhileHeldOff() {
        stats = new ReplicationStats(new SlowFollowers(Duration.ofMinutes(1), new TestingReplicationClock()),
                ReplicationMetrics.NONE);
        stats.droppedTooSlow("follower-b", 0);
        connection = connection();

        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
        assertThat(sent.frames).singleElement().asString().startsWith("CLOSE epoch=7 RETRY_LATER");
    }

    @Test
    void aFollowerDroppedAsTooSlowIsAcceptedAtOnceWithoutAHoldOffAndClearedOnceInSync() {
        stats = new ReplicationStats(new SlowFollowers(Duration.ZERO, new TestingReplicationClock()), ReplicationMetrics.NONE);
        stats.droppedTooSlow("follower-b", 0);
        connection = connection();

        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        connection.onAck(EPOCH, -1, true, 0);

        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.STREAMING);
        assertThat(stats.getSlowFollowers().notBackInSync()).isEmpty();
    }

    @Test
    void aFollowerNotStreamingHoldsNoWriteBack() {
        journal = Journal.ofCapacity(1024);
        connection = connection();
        JournalStream stream = stream("main");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        connection.disconnected();

        for (int appended = 1; appended < 200; appended++) {
            stream.append("");
        }

        assertThat(stats.getTooSlowDrops()).isZero();
        assertThat(sent.frames).noneMatch(frame -> frame.startsWith("CLOSE"));
    }

    /**
     * Betty reports the disconnection only once the follower's side is closed: until then, a reader left open would
     * hold the writes back for the log full timeout.
     */
    @Test
    void aFollowerClosingTheStreamHoldsNoWriteBack() {
        journal = new Journal(new ReplicationLogs(1, 1024), Duration.ofSeconds(30));
        connection = connection();
        JournalStream stream = stream("main");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        connection.onClose(EPOCH, CloseReason.SHUTDOWN, "the follower stops");

        assertThat(CompletableFuture.runAsync(() -> {
            for (int appended = 1; appended < 200; appended++) {
                stream.append("");
            }
        })).succeedsWithin(Duration.ofSeconds(5));
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
    }

    @Test
    void aBatchTakesRecordsUntilTheNextDoesNotFitWhichStartsTheNextBatch() {
        JournalStream stream = stream("main");
        stream.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        sent.frames.clear();
        for (int appended = 2; appended <= 4; appended++) {
            stream.append("");
        }

        fill(3 * TestingFrameEncoder.recordBytes(0) - 1);

        assertThat(sent.frames).hasSize(2);
        assertThat(sent.frames.get(0)).contains("pos=2");
        assertThat(sent.frames.get(1)).contains("pos=3");

        sent.frames.clear();
        fill();

        assertThat(sent.frames).singleElement().asString().contains("pos=4");
    }

    @Test
    void aStreamAppearingLaterIsAnnouncedBeforeItsFirstRecord() {
        JournalStream main = stream("main");
        main.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        sent.frames.clear();

        stream("other").append("");
        fill();

        assertThat(sent.frames).hasSize(2);
        assertThat(sent.frames.get(0)).isEqualTo("STREAM epoch=7 key=1 SYNC_APPLIED name=other identity=leader-storage");
        assertThat(sent.frames.get(1)).contains("key=1 type=1 pos=1");
    }

    @Test
    void aHeartbeatCarriesTheLogTailOnceAnIntervalPassedWithoutSending() {
        stream("main").append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        sent.frames.clear();
        ByteBuffer batch = ByteBuffer.allocate(256);

        assertThat(connection.getSender().heartbeatIfDue(batch, 0)).isZero();
        int length = connection.getSender().heartbeatIfDue(batch, Duration.ofMillis(100).toNanos());

        decodeAll(batch.limit(length));
        assertThat(sent.frames).containsExactly("HEARTBEAT epoch=7 tail=" + journal.getLogs().get(0).getTailOffset());
    }

    @Test
    void aRecordNoWriteWaitsForIsHeldForTheBatchDelay() {
        JournalStream async = journal.add("async", StreamReplicationMode.ASYNC);
        connection = connectionOnSenderClock(journal.settings().asyncBatchDelay(Duration.ofMillis(50)), new Thread[1]);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        try {
            await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
            async.append("");

            await().during(Duration.ofMillis(100)).atMost(Duration.ofSeconds(1)).until(() -> sentRecords().isEmpty());
            senderClock.advance(Duration.ofMillis(50));
            await().until(() -> sentRecords().size() == 1);
        } finally {
            connection.disconnected();
        }
    }

    @Test
    void aRecordAWriteWaitsForSendsTheHeldRecordsAtOnce() {
        JournalStream async = journal.add("async", StreamReplicationMode.ASYNC);
        JournalStream applied = stream("applied");
        connection = connectionOnSenderClock(journal.settings().asyncBatchDelay(Duration.ofHours(1)), new Thread[1]);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        try {
            await().alias("the streams' announcement").until(() -> batchesSent.get() == 1);
            async.append("");
            await().during(Duration.ofMillis(100)).atMost(Duration.ofSeconds(1)).until(() -> sentRecords().isEmpty());

            applied.append("");
            connection.wakeSender(1);

            await().until(() -> sentRecords().size() == 2);
        } finally {
            connection.disconnected();
        }
    }

    private List<String> sentRecords() {
        return List.copyOf(sent.frames).stream().filter(frame -> frame.startsWith("RECORD")).collect(Collectors.toList());
    }

    @Test
    void aFollowerIsBehindFromAWriteUntilAnAckCoversItThenSampledAgainOnTheNextWriteItLacks() {
        LatencyRecorder lagTimer = mock(LatencyRecorder.class);
        stats = new ReplicationStats(new SlowFollowers(Duration.ZERO, new TestingReplicationClock()), new ReplicationMetrics() {
            @Override
            public LatencyRecorder followerLag(String followerId, int lane) {
                return lagTimer;
            }
        });
        connection = connection();
        JournalStream stream = stream("main");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        long first = journal.getLogs().get(0).getTailOffset();
        stream.append("");
        fill();
        assertThat(connection.getLagNanos()).as("written, not acked").isPositive();

        long second = journal.getLogs().get(0).getTailOffset();
        stream.append("");
        fill();
        connection.onAck(EPOCH, first, true, 0);
        verify(lagTimer).record(anyLong());
        assertThat(connection.getLagNanos()).as("the sample is covered").isZero();

        fill();
        assertThat(connection.getLagNanos()).as("sent, not acked yet").isPositive();
        connection.onAck(EPOCH, second, true, 0);
        verify(lagTimer, times(2)).record(anyLong());
        fill();
        assertThat(connection.getLagNanos()).as("caught up, nothing new written").isZero();
    }

    @Test
    void anAckRecordsWhatTheFollowerApplied() {
        connection.onAck(EPOCH, 4096, true, 0);

        assertThat(connection.getAcks().getAppliedOffset()).isEqualTo(4096);
        assertThat(List.copyOf(sent.frames)).isEmpty();
    }

    @Test
    void aCleanHandOverClosesWithShutdownOnceEveryRecordIsSent() {
        connection = connectionStallingAfter(Duration.ZERO, new Thread[1]);
        JournalStream stream = stream("main");
        stream.append("");
        long[] last = new long[1];
        followerAnswersCloseHavingApplied(() -> last[0]);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        last[0] = stream.append("");

        assertThat(handOver(Deadline.of(Duration.ofSeconds(1)))).isTrue();

        assertThat(sent.frames).last().asString().startsWith("CLOSE epoch=7 SHUTDOWN");
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
    }

    @Test
    void aHandOverWaitsForTheFollowerToApplyItsSnapshot() throws Exception {
        connection = connectionStallingAfter(Duration.ZERO, new Thread[1]);
        long last = stream("main").append("");
        followerAnswersCloseHavingApplied(() -> last);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
        answer(connection, 0, StreamAnswer.SNAPSHOT_NEEDED);
        await().until(() -> List.copyOf(sent.frames).stream().anyMatch(frame -> frame.startsWith("SNAPSHOT_END")));

        CompletableFuture<Boolean> handedOver = CompletableFuture.supplyAsync(() -> handOver(Deadline.of(Duration.ofSeconds(5))));
        await().during(Duration.ofMillis(200)).atMost(Duration.ofSeconds(1)).alias("not told before it applied the snapshot")
                .until(() -> List.copyOf(sent.frames).stream().noneMatch(frame -> frame.startsWith("CLOSE")));
        answer(connection, 0, StreamAnswer.REPLICATING);

        assertThat(handedOver.get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(sent.frames).last().asString().startsWith("CLOSE epoch=7 SHUTDOWN");
    }

    @Test
    void aHandOverDoesNotWaitForASnapshotWhoseSourceStopped() throws Exception {
        connection = senderRunningConnection();
        JournalStream main = stream("main");
        main.append("");
        main.setReadable(false);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        await().alias("the stream's announcement").until(() -> batchesSent.get() == 1);
        answer(connection, 0, StreamAnswer.SNAPSHOT_NEEDED);
        TestLogger log = TestLoggerFactory.getTestLogger(FollowerConnection.class);
        int loggedBefore = log.getAllLoggingEvents().size();

        CompletableFuture<Boolean> handedOver = CompletableFuture.supplyAsync(() -> handOver(Deadline.of(Duration.ofSeconds(30))));

        assertThat(handedOver.get(5, TimeUnit.SECONDS)).isFalse();
        List<LoggingEvent> logged = log.getAllLoggingEvents();
        assertThat(logged.subList(loggedBefore, logged.size())).extracting(LoggingEvent::getFormattedMessage)
                .anyMatch(message -> message.startsWith("Follower follower-b was still being caught up"));
    }

    @Test
    void aHandOverSendsTheOtherStreamsRecordsBeforeGivingUpOnASnapshotWhoseSourceStopped() {
        JournalStream main = stream("main");
        JournalStream stopped = stream("stopped");
        stopped.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        answer(connection, 0, StreamAnswer.REPLICATING);
        answer(connection, 1, StreamAnswer.SNAPSHOT_NEEDED);
        stopped.setReadable(false);
        main.append("last");
        long tail = journal.getLogs().get(0).closeAppends();

        connection.getSender().startPendingSnapshot();
        assertThat(connection.advanceHandOver(tail)).as("the last record is still to send").isTrue();
        fill();

        await().until(() -> {
            connection.getSender().startPendingSnapshot();
            return !connection.advanceHandOver(tail);
        });
        assertThat(sent.frames).last().asString().startsWith("RECORD").contains("key=0");
    }

    @Test
    void aHandOverWaitsForTheSnapshotsItCanStillSend() {
        JournalStream stopped = stream("stopped");
        JournalStream main = stream("main");
        stopped.append("");
        main.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        answer(connection, 0, StreamAnswer.SNAPSHOT_NEEDED);
        answer(connection, 1, StreamAnswer.SNAPSHOT_NEEDED);
        stopped.setReadable(false);
        long tail = journal.getLogs().get(0).closeAppends();

        snapshot();
        await().during(Duration.ofMillis(50)).until(() -> {
            snapshot();
            return connection.advanceHandOver(tail);
        });
        assertThat(connection.getSyncState(1)).isEqualTo(StreamSyncState.SNAPSHOT_SENT);
        answer(connection, 1, StreamAnswer.REPLICATING);

        await().until(() -> {
            snapshot();
            return !connection.advanceHandOver(tail);
        });
    }

    @Test
    void aSourceUnreadableOnlyBeforeTheHandOverStillHasItsSnapshotAwaited() {
        JournalStream main = stream("main");
        main.append("");
        main.setReadable(false);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", 0, LEADERSHIP, -1, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        answer(connection, 0, StreamAnswer.SNAPSHOT_NEEDED);
        connection.getSender().startPendingSnapshot();
        main.setReadable(true);

        long tail = journal.getLogs().get(0).closeAppends();

        assertThat(connection.advanceHandOver(tail)).isTrue();
        await().untilAsserted(() -> {
            snapshot();
            assertThat(connection.getSyncState(0)).isEqualTo(StreamSyncState.SNAPSHOT_SENT);
        });
    }

    @Test
    void aFollowerHangingUpWithoutAnsweringTheHandOverIsNotHandedOver() {
        JournalStream stream = stream("main");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        stream.append("");
        fill();
        followerHangsUpOnClose();

        assertThat(handOver(Deadline.of(Duration.ofSeconds(1))))
                .as("a lost connection hangs up too").isFalse();
    }

    @Test
    void aFollowerAnsweringTheHandOverShortOfTheLastRecordSentIsNotHandedOver() {
        connection = connectionStallingAfter(Duration.ZERO, new Thread[1]);
        JournalStream stream = stream("main");
        long[] first = new long[1];
        followerAnswersCloseHavingApplied(() -> first[0]);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        first[0] = stream.append("");
        stream.append("");

        assertThat(handOver(Deadline.of(Duration.ofSeconds(1)))).isFalse();
    }

    @Test
    void aHandOverTheFollowerDoesNotAnswerBeforeTheDeadlineFails() {
        JournalStream stream = stream("main");
        stream.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();

        assertThat(handOver(Deadline.of(Duration.ofMillis(50)))).isFalse();

        assertThat(sent.frames).last().asString().startsWith("CLOSE epoch=7 SHUTDOWN");
        verify(ioSession).stop(any(Deadline.class));
    }

    private boolean handOver(Deadline deadline) {
        long tail = journal.getLogs().get(0).closeAppends();
        deadline.waitAsLongAs(() -> connection.advanceHandOver(tail));
        return connection.finishHandOver();
    }

    private void followerAnswersCloseHavingApplied(LongSupplier appliedOffset) {
        onCloseSent(() -> {
            connection.onAck(EPOCH, appliedOffset.getAsLong(), true, 0);
            connection.onHandedOver(EPOCH, appliedOffset.getAsLong());
            connection.disconnected();
        });
    }

    private void followerHangsUpOnClose() {
        onCloseSent(() -> connection.disconnected());
    }

    private void onCloseSent(Runnable follower) {
        doAnswer(invocation -> {
            ByteBuffer frames = invocation.getArgument(0);
            decodeAll(frames.duplicate().flip());
            if (!sent.frames.isEmpty() && sent.frames.get(sent.frames.size() - 1).startsWith("CLOSE")) {
                follower.run();
            }
            return null;
        }).when(ioSession).send(any(ByteBuffer.class), anyBoolean());
    }

    @Test
    void aFollowerNotSentEveryRecordBeforeTheDeadlineIsDroppedWithoutShutdown() {
        JournalStream stream = stream("main");
        stream.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        stream.append("");

        assertThat(handOver(Deadline.of(Duration.ofMillis(50)))).isFalse();

        assertThat(sent.frames).noneMatch(frame -> frame.startsWith("CLOSE"));
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
        verify(ioSession).stop(any(Deadline.class));
    }

    @Test
    void aConnectionStillInItsHandshakeIsClosedWithoutShutdown() {
        stream("main").append("");

        assertThat(handOver(Deadline.of(Duration.ofMillis(50)))).isFalse();

        assertThat(sent.frames).noneMatch(frame -> frame.startsWith("CLOSE"));
        assertThat(connection.getState()).isEqualTo(FollowerConnection.State.CLOSED);
        verify(ioSession).stop(any(Deadline.class));
    }

    /**
     * The IO, sender, appending and role threads may all close a connection: the first close is the one the follower
     * and the logs are told.
     */
    @Test
    void aConnectionClosesOnceWhicheverThreadsCloseIt() {
        stream("main").append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();

        assertThat(connection.close(CloseReason.STALLED, "no ack")).isTrue();
        assertThat(connection.close(CloseReason.PROTOCOL_ERROR, "a bad frame")).isFalse();

        assertThat(sent.frames).filteredOn(frame -> frame.startsWith("CLOSE")).singleElement().asString()
                .startsWith("CLOSE epoch=7 STALLED");
        verify(ioSession).stop(any(Deadline.class));
    }

    @Test
    void aCloseTextTooLongForTheWireIsCut() {
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);

        String tooLong = "aCloseTextTooLongForTheWireIsCut é ".repeat(2_000);

        assertThat(connection.close(CloseReason.PROTOCOL_ERROR, tooLong)).isTrue();

        assertThat(sent.frames).filteredOn(frame -> frame.startsWith("CLOSE")).singleElement().asString()
                .isEqualTo("CLOSE epoch=7 PROTOCOL_ERROR " + tooLong.substring(0, 1024));
        verify(ioSession).stop(any(Deadline.class));
    }

    @Test
    void aFollowerClosedForAnotherReasonIsNotDroppedAsTooSlowToo() {
        stream("main").append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        connection.close(CloseReason.PROTOCOL_ERROR, "a bad frame");

        connection.droppedAsTooSlow();

        assertThat(stats.getTooSlowDrops()).isZero();
        assertThat(stats.getSlowFollowers().notBackInSync()).isEmpty();
    }

    /**
     * A handover tells the follower only on a connection still open: one gone meanwhile has its follower take over
     * with its positions moved ahead, and the switchover must not report a clean handover.
     */
    @Test
    void aShutdownOnAConnectionAlreadyGoneTellsNobody() {
        stream("main").append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        connection.disconnected();

        assertThat(connection.close(CloseReason.SHUTDOWN, "the leader stopped cleanly")).isFalse();

        assertThat(sent.frames).noneMatch(frame -> frame.startsWith("CLOSE"));
    }

    @Test
    void aStreamIsInSyncOnceTheFollowerSaysItReplicatesIt() {
        stream("main").append("");
        assertThat(connection.isStreamInSync(0)).as("before its hello").isFalse();
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        assertThat(connection.getSyncState(0)).isEqualTo(StreamSyncState.ANNOUNCED);
        assertThat(connection.isStreamInSync(0)).as("announced").isFalse();

        answer(connection, 0, StreamAnswer.REPLICATING);

        assertThat(connection.isStreamInSync(0)).isTrue();
        assertThat(connection.isStreamInSync(1)).as("another stream").isFalse();
    }

    @Test
    void aStreamTheFollowerDoesNotReplicateIsNeverInSync() {
        stream("main").append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();

        answer(connection, 0, StreamAnswer.UNKNOWN_STREAM);

        assertThat(connection.getSyncState(0)).isEqualTo(StreamSyncState.NOT_REPLICATED);
        assertThat(connection.isStreamInSync(0)).isFalse();
    }

    @Test
    void aStreamNoLongerReplicatedIsAnnouncedAgainAndLeftOutOfTheFollowersSync() {
        JournalStream main = stream("main");
        main.append("");
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        answer(connection, 0, StreamAnswer.REPLICATING);

        main.getRegistered().reconfigure(StreamReplicationMode.NONE, main.getRegistered().getStorageIdentity());
        connection.reannounce(0);
        fill();
        answer(connection, 0, StreamAnswer.NOT_REPLICATED);

        assertThat(sent.frames).endsWith("STREAM epoch=7 key=0 NONE name=main identity=leader-storage");
        assertThat(connection.getSyncState(0)).isEqualTo(StreamSyncState.NOT_REPLICATED);
        assertThat(connection.isLaneInSync(1)).as("a stream not replicated is not waited for").isTrue();
    }

    @Test
    void aStreamReconfiguredIsAnnouncedAgainOnceWithBothChangesAndOneUnchangedIsNot() {
        JournalStream main = stream("main");
        journal.getFollowers().add(connection);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0, EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        answer(connection, 0, StreamAnswer.REPLICATING);
        sent.frames.clear();

        main.getRegistered().reconfigure(StreamReplicationMode.SYNC_APPLIED, "leader-storage");
        fill();
        assertThat(sent.frames).as("nothing changed").noneMatch(frame -> frame.startsWith("STREAM"));

        main.getRegistered().reconfigure(StreamReplicationMode.ASYNC, "elsewhere");
        fill();

        assertThat(sent.frames).filteredOn(frame -> frame.startsWith("STREAM"))
                .containsExactly("STREAM epoch=7 key=0 ASYNC name=main identity=elsewhere");
        assertThat(main.getRegistered().getReplicationMode()).isEqualTo(StreamReplicationMode.ASYNC);
        assertThat(main.getRegistered().getStorageIdentity()).isEqualTo("elsewhere");
    }

    @Test
    void aStreamWhoseStorageCannotBeIdentifiedIsAnnouncedWithout() {
        JournalStream main = stream("main");
        journal.getFollowers().add(connection);
        connection.onHello(EPOCH, WireFormat.VERSION, Journal.CLUSTER_ID, "follower-b", EPOCH, LEADERSHIP, 0, 0,
                EncryptionMode.DISABLED, TestingKeyExchanges.NO_NONCE);
        fill();
        answer(connection, 0, StreamAnswer.REPLICATING);

        main.getRegistered().reconfigure(main.getRegistered().getReplicationMode(), null);
        fill();

        assertThat(sent.frames).endsWith("STREAM epoch=7 key=0 SYNC_APPLIED name=main identity=null");
        assertThat(main.getRegistered().getStorageIdentity()).isNull();
    }

    @Test
    void anAnswerForAStreamNeverAnnouncedClosesTheConnection() {
        answer(connection, 3, StreamAnswer.REPLICATING);

        assertThat(sent.frames).singleElement().asString().startsWith("CLOSE epoch=7 PROTOCOL_ERROR");
    }

    @Test
    void theAddressIsWrittenOutOnce() {
        when(ioSession.getSocketAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 40000));
        FollowerConnection follower = connection();

        String address = follower.getStatus(0).getAddress();

        assertThat(address).isEqualTo("/127.0.0.1:40000");
        assertThat(follower.getStatus(0).getAddress()).isSameAs(address);
    }
}
