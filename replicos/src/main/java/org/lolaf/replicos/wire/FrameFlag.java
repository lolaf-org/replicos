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
package org.lolaf.replicos.wire;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * The library's bits in a frame's flags, each meaningful only in the frame types it names, so two flags of different
 * types may share a bit. The application's are {@link org.lolaf.replicos.spi.RecordFlag}.
 */
@Getter
@RequiredArgsConstructor
public enum FrameFlag {

    /**
     * A record's or snapshot record's, when more fragments of its payload follow. A payload longer than a frame is
     * sent as consecutive records of its stream: the first with this bit, the middle ones with both, the last with
     * {@link #CONTINUED_FRAGMENT} alone, so a last fragment never reads as a whole payload.
     */
    MORE_FRAGMENTS((byte) 0x01),
    /**
     * Set on every fragment but a payload's first, as {@link #MORE_FRAGMENTS}.
     */
    CONTINUED_FRAGMENT((byte) 0x02),
    /**
     * {@link FrameType#STREAM}: the leader's store has a storage identity.
     */
    STORAGE_IDENTITY((byte) 0x01),
    /**
     * {@link FrameType#ACK}: the follower has applied everything it needs to take over.
     */
    IN_SYNC((byte) 0x01),
    /**
     * {@link FrameType#ACK}: the follower read the hand over and applied everything before it, its last ACK.
     */
    HANDED_OVER((byte) 0x02);

    private final byte bits;

    public boolean isSet(int flags) {
        return (flags & bits) != 0;
    }

    /**
     * This flag's bits when {@code set}, else none, for building a frame's flags.
     */
    public int bitsIf(boolean set) {
        return set ? bits : 0;
    }
}
