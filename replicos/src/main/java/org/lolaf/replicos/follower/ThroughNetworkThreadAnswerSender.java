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

import org.lolaf.betty.api.io.IOSession;
import org.lolaf.replicos.wire.FrameCipher;
import org.lolaf.replicos.wire.FrameEncoder;
import org.lolaf.replicos.wire.WireFormat;
import org.lolaf.ringos.Deadline;
import org.lolaf.ringos.rb.ByteFrameHandler;
import org.lolaf.ringos.rb.ByteRingBuffer;
import org.lolaf.ringos.rb.ByteRingBufferFactory;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * From a sink writer thread: betty's pool is the network thread's alone, so the answers queue here and a task on that
 * thread sends them, scheduled at most once at a time.
 */
final class ThroughNetworkThreadAnswerSender implements AnswerSender, ByteFrameHandler, Runnable {

    private static final int CAPACITY = 64 << 10;
    private static final int ANSWER_TYPE = 0;
    private static final int KEY_CONFIRMATION_TYPE = 1;
    private static final int STOP_TYPE = 2;
    private static final ByteBuffer NO_BYTES = ByteBuffer.allocate(0);

    private final IOSession ioSession;
    private final ByteRingBuffer answers;
    private final ByteBuffer answer;
    private final AtomicBoolean sendScheduled;
    private FrameCipher sealer;
    private volatile FrameCipher nextSealer;
    private volatile Deadline stopFlush;

    ThroughNetworkThreadAnswerSender(IOSession ioSession) {
        this.answers = ByteRingBufferFactory.queue(CAPACITY);
        this.answer = ByteBuffer.allocate(answers.getMaxPayloadLength());
        this.sendScheduled = new AtomicBoolean();
        this.ioSession = ioSession;
        this.sealer = FrameCipher.CLEAR;
        this.nextSealer = FrameCipher.CLEAR;
        this.stopFlush = Deadline.immediate();
    }

    @Override
    public void sendKeyConfirmation(ByteBuffer frame, int length, FrameCipher sealer) {
        nextSealer = sealer;
        queue(KEY_CONFIRMATION_TYPE, frame, length);
    }

    @Override
    public ByteBuffer claim(int bytes) {
        if (bytes > answer.capacity()) {
            throw new IllegalArgumentException("An answer of " + bytes + " bytes is longer than the "
                    + answer.capacity() + " a sink writer thread can queue");
        }
        return answer.clear();
    }

    @Override
    public void send(ByteBuffer frame, int length) {
        queue(ANSWER_TYPE, frame, length);
    }

    @Override
    public void stopAfterAnswers(Deadline flush) {
        stopFlush = flush;
        queue(STOP_TYPE, NO_BYTES, 0);
    }

    private void queue(int type, ByteBuffer frame, int length) {
        while (!answers.write(type, frame, 0, length)) {
            scheduleSend();
            Thread.onSpinWait();
        }
        scheduleSend();
    }

    private void scheduleSend() {
        if (sendScheduled.compareAndSet(false, true)) {
            // refused only once the connection is gone, and its answers with it
            ioSession.processTask(this, (task, refusedOnceDisconnected) -> {
            });
        }
    }

    @Override
    public void run() {
        sendScheduled.set(false);
        answers.read(this, Integer.MAX_VALUE);
    }

    @Override
    public void onFrame(int type, ByteBuffer buffer, int index, int length) {
        if (type == STOP_TYPE) {
            ioSession.stop(stopFlush);
            return;
        }
        ByteBuffer frame = ioSession.borrow(length + WireFormat.TAG_BYTES);
        FrameEncoder.copy(buffer, index, frame, 0, length);
        ioSession.send(frame.position(sealer.seal(frame, 0, length)), true);
        if (type == KEY_CONFIRMATION_TYPE) {
            sealer = nextSealer;
        }
    }
}
