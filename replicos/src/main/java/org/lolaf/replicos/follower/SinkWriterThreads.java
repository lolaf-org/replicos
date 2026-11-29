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

import lombok.extern.slf4j.Slf4j;
import org.lolaf.ringos.Deadline;
import org.lolaf.ringos.idling.IdleStrategy;

import java.util.Arrays;
import java.util.function.Supplier;

/**
 * The threads writing what a follower's lanes read into its sinks, off their network threads, lane {@code i} on
 * thread {@code i % count}, so a lane's writes keep their order.
 */
final class SinkWriterThreads {

    private final SinkWriterThread[] threads;

    SinkWriterThreads(int count, Supplier<IdleStrategy> idleStrategy, String nodeId) {
        threads = new SinkWriterThread[count];
        for (int i = 0; i < count; i++) {
            threads[i] = new SinkWriterThread(idleStrategy.get(), "replication-writer-" + nodeId + "-" + i);
        }
    }

    SinkWriterThread forLane(int lane) {
        return threads[lane % threads.length];
    }

    /**
     * Once every lane was drained and removed. A thread stuck in a sink write is left to end once the write returns.
     */
    void stop(Deadline deadline) {
        for (SinkWriterThread thread : threads) {
            thread.stop(deadline);
        }
    }

    /**
     * A lane's frames, queued by its network thread for a sink writer thread.
     */
    interface WriteQueue {
        /**
         * @return how many queued frames it took, 0 for none
         */
        int writeQueued();
    }

    @Slf4j
    static final class SinkWriterThread implements Runnable {

        private static final WriteQueue[] NONE = new WriteQueue[0];

        private final IdleStrategy idle;
        private final Thread thread;
        private volatile WriteQueue[] writeQueues;
        private volatile boolean running;

        SinkWriterThread(IdleStrategy idle, String name) {
            this.idle = idle;
            this.writeQueues = NONE;
            this.running = true;
            this.thread = new Thread(this, name);
            thread.setDaemon(true);
            thread.start();
        }

        synchronized void add(WriteQueue writeQueue) {
            WriteQueue[] added = Arrays.copyOf(writeQueues, writeQueues.length + 1);
            added[writeQueues.length] = writeQueue;
            writeQueues = added;
        }

        synchronized void remove(WriteQueue writeQueue) {
            writeQueues = Arrays.stream(writeQueues).filter(other -> other != writeQueue).toArray(WriteQueue[]::new);
        }

        void wakeup() {
            idle.wakeup();
        }

        boolean isCurrentThread() {
            return Thread.currentThread() == thread;
        }

        @Override
        public void run() {
            idle.assignToThread(thread);
            idle.reset();
            while (running) {
                int framesTaken = 0;
                for (WriteQueue writeQueue : writeQueues) {
                    try {
                        framesTaken += writeQueue.writeQueued();
                    } catch (RuntimeException e) {
                        log.error("Replication sink writer thread {} failed on a lane", thread.getName(), e);
                    }
                }
                idle.idle(framesTaken);
            }
        }

        void stop(Deadline deadline) {
            running = false;
            idle.wakeup();
            if (!deadline.waitAsLongAs(thread::isAlive)) {
                log.warn("Replication sink writer thread {} is still in a sink write: it stops once the write returns",
                        thread.getName());
            }
        }
    }
}
