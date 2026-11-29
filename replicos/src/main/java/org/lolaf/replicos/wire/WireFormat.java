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

import lombok.experimental.UtilityClass;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * The byte layout of the replication stream between a leader and its follower, over TCP.
 *
 * <pre>
 * offset  size  field
 *      0     4  frame length, header and tag included
 *      4     1  frame type
 *      5     1  flags, per frame type; unused bits sent zero, ignored on receive
 *      6     2  reserved, sent zero
 *      8     8  epoch of the sender's leadership view, fencing a deposed leader
 *     16     -  payload, per frame type
 * </pre>
 *
 * <p>On an encrypted connection, every frame after the handshake ends with a {@link #TAG_BYTES} tag over all of it,
 * its variable part encrypted; see {@link FrameCipher}. The follower's frames from the one after its KEY_CONFIRMATION;
 * the leader's from the first it sends once it verified it, a refusal before then going without, since the keys may
 * differ.
 *
 * <p>Big-endian throughout, {@link java.nio.ByteBuffer}'s default, so nothing calls {@code order()}. Strings are
 * UTF-8, preceded by their length in an unsigned short.
 */
@UtilityClass
public class WireFormat {

    public static final int OFFSET_LENGTH = 0;
    public static final int OFFSET_TYPE = 4;
    public static final int OFFSET_FLAGS = 5;
    public static final int OFFSET_RESERVED = 6;
    public static final int OFFSET_EPOCH = 8;
    public static final int HEADER_BYTES = 16;

    public static final int RECORD_BODY_OFFSET = HEADER_BYTES + Long.BYTES;

    public static final int RECORD_BODY_FLAGS = 5;

    public static final int OFFSET_RECORD_FLAGS = RECORD_BODY_OFFSET + RECORD_BODY_FLAGS;

    public static final int MAGIC = 0x5245504C;

    public static final short VERSION = 1;

    public static final long NO_RESUME = -1;

    public static final int MAX_STRING_BYTES = 0xFFFF;
    public static final int LEADERSHIP_BOUNDARY_BYTES = 16;
    public static final int NONCE_BYTES = 16;
    public static final int KEY_CONFIRMATION_BYTES = 32;
    public static final int TAG_BYTES = 16;
    public static final int READ_BUFFER_BYTES = 64 * 1024;

    /**
     * What HELLO and WELCOME carry of the cluster's name: the first 4 bytes, big-endian, of the SHA-256 of its UTF-8,
     * which another implementation computes alike.
     */
    public static int clusterId(String clusterName) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(clusterName.getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(digest).getInt();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java platform has SHA-256", e);
        }
    }

    /**
     * The size of a buffer holding frames up to {@code maxFrameBytes}, and many small ones at once. A multiple of 64,
     * the only buffer sizes betty pools.
     */
    public static int bufferBytes(int maxFrameBytes) {
        return (Math.max(64 * 1024, maxFrameBytes) + 63) & ~63;
    }
}
