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
package org.lolaf.replicos.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.lolaf.replicos.journal.Journal;
import org.lolaf.replicos.journal.JournalStream;
import org.lolaf.replicos.spi.RecordFlag;
import org.lolaf.replicos.spi.ReplicationClock;
import org.lolaf.replicos.testkit.AllocatedBytes;
import org.lolaf.replicos.testkit.RecordingHandler;
import org.lolaf.replicos.wire.FrameDecoder;
import org.lolaf.replicos.wire.FrameEncoder;
import org.lolaf.replicos.wire.WireFormat;
import org.lolaf.ringos.idling.RetryStrategy;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Isolated
class TestReplicationLog {

    private static final int CAPACITY = 1 << 16;
    private static final String MESSAGE = "an entry of the journal";

    private final ReplicationLog log;
    private final LogRecord record;
    private final LogFullWait wait;
    private final ByteBuffer frame;
    private final RecordingHandler handler;

    TestReplicationLog() {
        this.log = new ReplicationLog(CAPACITY);
        this.record = new LogRecord();
        this.wait = new LogFullWait(Duration.ofSeconds(1), ReplicationClock.SYSTEM);
        this.frame = ByteBuffer.allocateDirect(CAPACITY);
        this.handler = new RecordingHandler(Journal.CLUSTER_ID);
    }

    private static ByteBuffer message(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.US_ASCII));
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Reads the next record the way a sender does: the body after room for the header, then the header with the
     * record's offset, then decodes the whole frame.
     */
    private int readAsFrame(ReplicationLog.Reader reader) {
        int body = reader.readInto(frame, WireFormat.RECORD_BODY_OFFSET);
        if (body < 0) {
            return body;
        }
        int length = FrameEncoder.recordHeader(frame, 0, 7, reader.getRecordOffset(), body);
        assertThat(new FrameDecoder(CAPACITY).decode(frame, 0, length, handler)).isEqualTo(length);
        return length;
    }

    @Test
    void recordsAreReadInTheOrderAppendedAsWholeWireFrames() {
        ReplicationLog.Reader reader = log.newReader(true, () -> {
        });
        long first = log.append(TestingLogFragments.entry(record, 3, 42, message(MESSAGE)), wait);
        long second = log.append(TestingLogFragments.entry(record, 3, 19, null), wait);

        readAsFrame(reader);
        readAsFrame(reader);

        assertThat(handler.frames).containsExactly(
                "RECORD epoch=7 offset=" + first + " key=3 type=1 pos=42 payload=" + MESSAGE,
                "RECORD epoch=7 offset=" + second + " key=3 type=1 pos=19 payload=");
        assertThat(reader.readInto(frame, 0)).as("nothing more").isNegative();
        assertThat(reader.getOffset()).isEqualTo(log.getTailOffset());
    }

    @Test
    void offsetsGrowWithEveryRecordFromZero() {
        long first = log.append(TestingLogFragments.reset(record, 1), wait);
        long second = log.append(TestingLogFragments.entry(record, 1, 2, null), wait);

        assertThat(first).isZero();
        assertThat(second).isPositive();
        assertThat(log.getTailOffset()).isGreaterThan(second);
    }

    @Test
    void aMessageIsAppendedWithoutMovingItsBuffer() {
        ByteBuffer message = message(MESSAGE);
        message.position(2);

        log.append(TestingLogFragments.entry(record, 1, 1, message), wait);

        assertThat(message.position()).isEqualTo(2);
        assertThat(message.limit()).isEqualTo(MESSAGE.length());
    }

    @Test
    void aPayloadIsReadFromItsIndexWhateverItsBufferPosition() {
        ReplicationLog.Reader reader = log.newReader(true, () -> {
        });
        ByteBuffer buffer = message("--" + MESSAGE + "--");

        long offset = log.append(record.set(1, JournalStream.TEXT, RecordFlag.NONE, 1, buffer, 2, MESSAGE.length()),
                wait);
        readAsFrame(reader);

        assertThat(handler.frames).containsExactly("RECORD epoch=7 offset=" + offset + " key=1 type=1 pos=1 payload="
                + MESSAGE);
    }

    @Test
    void aPayloadLengthWithoutABufferIsRefused() {
        assertThatThrownBy(() -> record.set(1, JournalStream.TEXT, RecordFlag.NONE, 1, null, 0, 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("3 bytes");
    }

    @Test
    void aReaderResumesFromARecordStillInTheLog() {
        log.append(TestingLogFragments.entry(record, 1, 1, message("first")), wait);
        long second = log.append(TestingLogFragments.entry(record, 1, 2, message("second")), wait);
        ReplicationLog.Reader reader = log.newReader(true, () -> {
        });

        assertThat(reader.seek(second)).isTrue();

        readAsFrame(reader);
        assertThat(handler.frames).singleElement().asString().contains("pos=2 payload=second");
    }

    @Test
    void aReaderCannotResumeFromARecordOverwrittenSoTheFollowerNeedsASnapshot() {
        ReplicationLog small = new ReplicationLog(1024);
        long first = small.append(TestingLogFragments.entry(record, 1, 1, message(MESSAGE)), wait);
        for (int i = 2; i < 100; i++) {
            small.append(TestingLogFragments.entry(record, 1, i, message(MESSAGE)), wait);
        }
        ReplicationLog.Reader reader = small.newReader(true, () -> {
        });

        assertThat(reader.seek(first)).isFalse();
        assertThat(reader.getOffset()).as("left at the tail").isEqualTo(small.getTailOffset());
    }

    @Test
    void aMessageTooLongForTheLogIsRefusedAndNothingIsAppended() {
        ByteBuffer tooLong = ByteBuffer.allocate(log.getMaxPayloadLength() + 1);

        assertThatThrownBy(() -> log.append(TestingLogFragments.entry(record, 1, 1, tooLong), wait))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds the " + log.getMaxPayloadLength());
        assertThat(log.getTailOffset()).isZero();
        assertThat(log.append(TestingLogFragments.entry(record, 1, 1, ByteBuffer.allocate(log.getMaxPayloadLength())), wait))
                .as("the longest message is accepted, in fragments").isPositive();
    }

    @Test
    void aMessageLongerThanAFrameIsAppendedAsConsecutiveFragmentsTheLastOneEnding() {
        int fragment = log.getMaxFragmentLength();
        String x = "x".repeat(fragment);
        String y = "y".repeat(fragment);
        ByteBuffer message = ByteBuffer.wrap(("ab" + x + y + "zzz").getBytes(StandardCharsets.US_ASCII)).position(2);
        ReplicationLog.Reader reader = log.newReader(true, () -> {
        });

        long last = log.append(TestingLogFragments.entry(record, 3, 42, message), wait);

        readAsFrame(reader);
        long second = reader.getOffset();
        readAsFrame(reader);
        readAsFrame(reader);
        assertThat(handler.frames).containsExactly(
                "RECORD epoch=7 offset=0 key=3 type=1 pos=42 payload=" + x + " more",
                "RECORD epoch=7 offset=" + second + " key=3 type=1 pos=42 payload=" + y + " continued more",
                "RECORD epoch=7 offset=" + last + " key=3 type=1 pos=42 payload=zzz continued");
        assertThat(message.position()).as("left untouched").isEqualTo(2);
        assertThat(reader.readInto(frame, 0)).as("nothing more").isNegative();
    }

    @Test
    void aPayloadThatFitsAFrameIsOneRecordNotMarkedAsAFragment() {
        ReplicationLog.Reader reader = log.newReader(true, () -> {
        });

        log.append(TestingLogFragments.entry(record, 3, 42, ByteBuffer.wrap("x".repeat(log.getMaxFragmentLength())
                .getBytes(StandardCharsets.US_ASCII))), wait);

        readAsFrame(reader);
        assertThat(handler.frames).singleElement().asString().doesNotContain(" more", " continued");
        assertThat(reader.readInto(frame, 0)).as("nothing more").isNegative();
    }

    /**
     * Fewer bytes than records rather than zero: a one-off may land in the window while the JIT settles, whereas an
     * object per record would cost at least 16 bytes each.
     */
    @Test
    void appendingAllocatesNothingPerRecord() {
        ByteBuffer message = message(MESSAGE);
        for (int i = 0; i < 20_000; i++) {
            log.append(TestingLogFragments.entry(record, 1, i, message), wait);
        }

        long before = AllocatedBytes.ofCurrentThread();
        for (int i = 0; i < 200_000; i++) {
            log.append(TestingLogFragments.entry(record, 1, i, message), wait);
        }

        assertThat(AllocatedBytes.ofCurrentThread() - before).isLessThan(200_000);
    }

    /**
     * Streams appending from their own threads while a follower reads: each stream's records arrive whole and in
     * order, nothing lost.
     */
    @Test
    @Timeout(60)
    void streamsAppendingConcurrentlyReachTheReaderInEachStreamsOrder() throws InterruptedException {
        int streams = 4;
        int recordsPerStream = 20_000;
        ReplicationLog big = new ReplicationLog(1 << 24);
        ReplicationLog.Reader reader = big.newReader(true, () -> {
        });
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> writers = new ArrayList<>();
        for (int s = 0; s < streams; s++) {
            int streamKey = s;
            writers.add(new Thread(() -> {
                LogRecord own = new LogRecord();
                LogFullWait ownWait = new LogFullWait(Duration.ofSeconds(1), ReplicationClock.SYSTEM);
                awaitQuietly(start);
                for (int position = 0; position < recordsPerStream; position++) {
                    big.append(TestingLogFragments.entry(own, streamKey, position, message(streamKey + ":" + position)),
                            ownWait);
                }
            }));
        }
        writers.forEach(Thread::start);
        start.countDown();

        long[] next = new long[streams];
        AtomicReference<String> failure = new AtomicReference<>();
        int read = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
        while (read < streams * recordsPerStream && System.nanoTime() < deadline) {
            int body = reader.readInto(frame, 0);
            if (body < 0) {
                Thread.onSpinWait();
                continue;
            }
            int streamKey = frame.getInt(0);
            long position = frame.getLong(8);
            byte[] text = new byte[frame.getInt(16)];
            for (int i = 0; i < text.length; i++) {
                text[i] = frame.get(24 + i);
            }
            if (position != next[streamKey]
                    || !new String(text, StandardCharsets.US_ASCII).equals(streamKey + ":" + position)) {
                failure.compareAndSet(null, "stream " + streamKey + " position " + position + " after "
                        + (next[streamKey] - 1));
            }
            next[streamKey] = position + 1;
            read++;
        }
        for (Thread writer : writers) {
            writer.join();
        }

        assertThat(failure.get()).isNull();
        assertThat(read).isEqualTo(streams * recordsPerStream);
    }

    @Test
    void aClosedLogRefusesAppendsUntilOpenedAgainAndItsReadersSeeNothingRefused() {
        ReplicationLog.Reader reader = log.newReader(true, () -> {
        });
        log.append(TestingLogFragments.entry(record, 1, 1, message("kept")), wait);

        long tail = log.closeAppends();

        assertThat(tail).isEqualTo(log.getTailOffset());
        assertThatThrownBy(() -> log.append(TestingLogFragments.entry(record, 1, 2, message("refused")), wait))
                .isInstanceOf(IllegalStateException.class);
        readAsFrame(reader);
        assertThat(reader.readInto(frame, 0)).as("the refused append left nothing to read").isNegative();
        assertThat(reader.getOffset()).isGreaterThanOrEqualTo(tail);
        log.openAppends();
        log.append(TestingLogFragments.entry(record, 1, 2, message("again")), wait);
        readAsFrame(reader);
        assertThat(handler.frames).hasSize(2).allMatch(frame -> !frame.contains("refused"));
    }

    /**
     * Whichever side of the close an append lands, it is either before the tail the close returns or refused.
     */
    @Test
    @Timeout(60)
    void everyAppendRacingTheCloseIsBeforeItsTailOrRefused() throws InterruptedException {
        for (int round = 0; round < 200; round++) {
            ReplicationLog racing = new ReplicationLog(1 << 20);
            int streams = 4;
            AtomicLongArray lastAppended = new AtomicLongArray(streams);
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> writers = new ArrayList<>();
            for (int s = 0; s < streams; s++) {
                int streamKey = s;
                lastAppended.set(s, -1);
                writers.add(new Thread(() -> {
                    LogRecord own = new LogRecord();
                    LogFullWait ownWait = new LogFullWait(Duration.ofSeconds(1), ReplicationClock.SYSTEM);
                    awaitQuietly(start);
                    try {
                        for (int position = 0; ; position++) {
                            lastAppended.set(streamKey, racing.append(TestingLogFragments.entry(own, streamKey,
                                    position, message(MESSAGE)), ownWait));
                        }
                    } catch (IllegalStateException closed) {
                        assertThat(closed).hasMessageContaining("handed over");
                    }
                }));
            }
            writers.forEach(Thread::start);
            start.countDown();
            for (int s = 0; s < streams; s++) {
                while (lastAppended.get(s) < 0) {
                    Thread.onSpinWait();
                }
            }

            long tail = racing.closeAppends();
            for (Thread writer : writers) {
                writer.join();
            }

            for (int s = 0; s < streams; s++) {
                assertThat(lastAppended.get(s)).isLessThan(tail);
            }
            assertThat(racing.getTailOffset()).isGreaterThanOrEqualTo(tail);
        }
    }

    @Test
    void anAppendThatWaitedTooLongDropsOnlyTheSlowestGatingReaderAndTellsItsOwner() {
        ReplicationLog small = new ReplicationLog(1024);
        LogFullWait briefWait = new LogFullWait(Duration.ofMillis(10), ReplicationClock.SYSTEM);
        List<String> dropped = new ArrayList<>();
        ReplicationLog.Reader keepingUp = small.newReader(true, () -> dropped.add("keeping up"));
        ReplicationLog.Reader stuck = small.newReader(true, () -> dropped.add("stuck"));

        for (int i = 0; i < 100; i++) {
            small.append(TestingLogFragments.entry(record, 1, i, message(MESSAGE)), briefWait);
            assertThat(keepingUp.readInto(frame, 0)).isPositive();
        }

        assertThat(dropped).containsExactly("stuck");
        assertThat(stuck.readInto(frame, 0)).as("overwritten").isNegative();
    }

    @Test
    void aFullLogDropsASlowestReaderNotASyncFollowersWithoutWaiting() {
        ReplicationLog small = new ReplicationLog(1024);
        LogFullWait longWait = new LogFullWait(Duration.ofSeconds(10), ReplicationClock.SYSTEM);
        List<String> dropped = new ArrayList<>();
        ReplicationLog.Reader syncFollower = small.newReader(true, () -> dropped.add("sync follower"));
        small.newReader(false, () -> dropped.add("DR copy"));

        for (int i = 0; i < 100; i++) {
            small.append(TestingLogFragments.entry(record, 1, i, message(MESSAGE)), longWait);
            assertThat(syncFollower.readInto(frame, 0)).isPositive();
        }

        assertThat(dropped).containsExactly("DR copy");
        assertThat(longWait.takeWaitedNanos()).as("never waited").isEqualTo(-1);
    }

    @Test
    void aGatingReaderReadsAgainTheRecordItUnread() {
        ReplicationLog.Reader reader = log.newReader(true, () -> {
        });
        long first = log.append(TestingLogFragments.entry(record, 1, 7, null), wait);
        assertThat(reader.readInto(frame, 0)).isPositive();

        reader.unread();

        assertThat(reader.getOffset()).isEqualTo(first);
        assertThat(reader.readInto(frame, 0)).isPositive();
        assertThat(reader.getRecordOffset()).isEqualTo(first);
    }

    @Test
    void aClosedGatingReaderIsNeverDropped() {
        ReplicationLog small = new ReplicationLog(1024);
        AtomicBoolean dropped = new AtomicBoolean();
        ReplicationLog.Reader reader = small.newReader(true, () -> dropped.set(true));

        reader.close();

        for (int i = 0; i < 100; i++) {
            small.append(TestingLogFragments.entry(record, 1, i, message(MESSAGE)), wait);
        }
        assertThat(dropped).as("dropped once closed").isFalse();
    }

    @Test
    void writersThatGiveUpTogetherDropTheSlowestReaderOnlyNotOneEach() throws Exception {
        ReplicationLog small = new ReplicationLog(1024);
        List<String> dropped = new CopyOnWriteArrayList<>();
        small.newReader(true, () -> dropped.add("stuck"));
        ReplicationLog.Reader keepingUp = small.newReader(true, () -> dropped.add("keeping up"));
        LogRecord filler = new LogRecord();
        long first = small.append(TestingLogFragments.entry(filler, 1, 0, null), wait);
        long frameBytes = small.getTailOffset() - first;
        while (small.getTailOffset() + frameBytes <= 1024) {
            small.append(TestingLogFragments.entry(filler, 1, 1, null), wait);
        }
        while (keepingUp.readInto(frame, 0) >= 0) {
            assertThat(keepingUp.getOffset()).isLessThanOrEqualTo(small.getTailOffset());
        }
        CyclicBarrier bothGated = new CyclicBarrier(2);
        List<Long> written = new CopyOnWriteArrayList<>();
        List<Thread> writers = new ArrayList<>();
        for (int w = 0; w < 2; w++) {
            int writer = w;
            writers.add(new Thread(() -> {
                RetryStrategy giveUpTogether = new RetryStrategy() {
                    @Override
                    public void reset() {
                    }

                    @Override
                    public boolean awaitRetry() {
                        try {
                            bothGated.await(5, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                        return false;
                    }
                };
                written.add(small.append(TestingLogFragments.entry(new LogRecord(), 2 + writer, 1, null), giveUpTogether));
            }));
        }
        writers.forEach(Thread::start);
        for (Thread writer : writers) {
            writer.join(10_000);
        }

        assertThat(written).hasSize(2);
        assertThat(dropped).containsExactly("stuck");
    }
}
