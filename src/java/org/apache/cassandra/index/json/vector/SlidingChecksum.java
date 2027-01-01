/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.json.vector;

/**
 * The part that a window of {@link #BYTES} bytes has in a CRC32C, while it slides over other bytes: one byte enters and one
 * leaves, and the others are not read again. CRC32C is linear: the checksum of a start and a window is that of the
 * start and zeros, xor the part of the window.
 */
final class SlidingChecksum
{
    static final int BYTES = VectorLog.HEAD_CHECKED_BYTES;
    /** That of CRC32C, with the bits reversed. */
    private static final int POLYNOMIAL = 0x82F63B78;
    private static final int[] TABLE = new int[256];
    /** By byte, its part when {@link #BYTES} others follow it. */
    private static final int[] FOLLOWED = new int[256];

    static
    {
        for (int i = 0; i < 256; i++)
        {
            int value = i;
            for (int bit = 0; bit < 8; bit++)
                value = value >>> 1 ^ (value & 1) * POLYNOMIAL;
            TABLE[i] = value;
        }
        for (int i = 0; i < 256; i++)
        {
            int value = TABLE[i];
            for (int b = 0; b < BYTES; b++)
                value = value >>> 8 ^ TABLE[value & 0xFF];
            FOLLOWED[i] = value;
        }
    }

    private SlidingChecksum()
    {
    }

    /** @return the part of a byte before the window */
    static int before(int value)
    {
        return FOLLOWED[value & 0xFF];
    }

    /** @return the part of the window that begins at the offset */
    static int of(byte[] bytes, int offset)
    {
        int window = 0;
        for (int i = offset; i < offset + BYTES; i++)
            window = window >>> 8 ^ TABLE[(window ^ bytes[i]) & 0xFF];
        return window;
    }

    /** @return the part of the window at the offset, from that of the window one byte before it */
    static int slide(int window, byte[] bytes, int offset)
    {
        return window >>> 8 ^ TABLE[(window ^ bytes[offset + BYTES - 1]) & 0xFF] ^ before(bytes[offset - 1]);
    }
}
