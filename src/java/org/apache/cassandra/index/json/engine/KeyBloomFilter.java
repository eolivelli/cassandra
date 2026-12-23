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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.ByteBuffer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.utils.MurmurHash;
import org.apache.lucene.store.ByteBufferIndexInput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.BytesRef;

/**
 * The bloom filter of the terms of one field of a segment, part of the format of the files: a blocked filter, whose
 * bits of a term are all in one block of 512 bits, so that a probe reads one cache line, or one page of a file that is
 * not in memory. With 2 bytes per key, about 0.08% of the absent keys pass it.
 * <p>
 * A term is hashed with the 128-bit MurmurHash3 of Cassandra, whose result is frozen by the bloom filters of the
 * sstables (its tail bytes are sign-extended, unlike the reference algorithm). The high 32 bits of the first half
 * choose the block, by an unsigned multiplication and shift; the next bits, 9 for each from bit 0, give the positions
 * of the bits in the block: 3 from the low 27 bits of the first half, then up to 7 from the second half. Before its
 * blocks a filter has the number of hashes (a byte) and of blocks (a vlong), then zeros up to the next multiple of 64
 * bytes in the file; each block is 8 {@code long}s, in the byte order of Lucene's {@link DataOutput} (little-endian):
 * bit p of a block is bit p mod 8 of its byte p / 8.
 */
final class KeyBloomFilter
{
    static final int BITS_PER_KEY = 16;
    static final int HASH_COUNT = 10;
    /** The bits of the hash give no more positions. */
    static final int MAX_HASH_COUNT = 10;
    private static final int BLOCK_BITS = 512;
    static final int BLOCK_LONGS = BLOCK_BITS / Long.SIZE;
    static final int BLOCK_BYTES = BLOCK_BITS / Byte.SIZE;
    /** The choice of a block by 32 bits of the hash reaches no more. */
    static final long MAX_BLOCKS = 1L << 32;

    private KeyBloomFilter()
    {
    }

    /**
     * @return the number of blocks for so many keys: at least one
     */
    static long blocks(long keys)
    {
        return blocks(keys, BITS_PER_KEY);
    }

    private static long blocks(long keys, int bitsPerKey)
    {
        return Math.max(1, (keys * bitsPerKey + BLOCK_BITS - 1) / BLOCK_BITS);
    }

    private static void hash(BytesRef term, long[] hash)
    {
        MurmurHash.hash3_x64_128(ByteBuffer.wrap(term.bytes), term.offset, term.length, 0, hash);
    }

    private static long block(long[] hash, long blocks)
    {
        return ((hash[0] >>> 32) * blocks) >>> 32;
    }

    /**
     * @return the position of the bit of hash {@code i} in its block
     */
    private static int bit(long[] hash, int i)
    {
        long bits = i < 3 ? hash[0] >>> (9 * i) : hash[1] >>> (9 * (i - 3));
        return (int) bits & (BLOCK_BITS - 1);
    }

    /**
     * Builds the filter in native memory, 2 bytes per key, which {@link #close()} frees.
     */
    static final class Writer implements AutoCloseable
    {
        /** The bytes copied to the file at a time. */
        private static final int COPY_BYTES = 1 << 16;

        private final int hashCount;
        private final long blocks;
        private final long bytes;
        private final long[] hash = new long[2];
        private final Memory bits;

        /**
         * @param keys at least as many keys as will be added (an upper bound), for the rate of false positives
         */
        Writer(long keys)
        {
            this(keys, BITS_PER_KEY, HASH_COUNT);
        }

        /**
         * For the tests: a filter with other parameters, which the file holds, as a later release may write.
         */
        @VisibleForTesting
        Writer(long keys, int bitsPerKey, int hashCount)
        {
            Preconditions.checkArgument(hashCount > 0 && hashCount <= MAX_HASH_COUNT, "%s hashes", hashCount);
            Preconditions.checkArgument(bitsPerKey > 0, "%s bits per key", bitsPerKey);
            this.hashCount = hashCount;
            blocks = blocks(keys, bitsPerKey);
            if (blocks > MAX_BLOCKS)
                throw new IllegalArgumentException("Too many keys for a bloom filter: " + keys);
            bytes = blocks * BLOCK_BYTES;
            bits = Memory.allocate(bytes);
            bits.setMemory(0, bytes, (byte) 0);
        }

        void add(BytesRef term)
        {
            hash(term, hash);
            long first = block(hash, blocks) * BLOCK_BYTES;
            for (int i = 0; i < hashCount; i++)
            {
                int bit = bit(hash, i);
                long at = first + (bit >>> 3);
                bits.setByte(at, (byte) (bits.getByte(at) | (1 << (bit & 7))));
            }
        }

        void write(IndexOutput out) throws IOException
        {
            out.writeByte((byte) hashCount);
            out.writeVLong(blocks);
            out.alignFilePointer(BLOCK_BYTES);
            byte[] copy = new byte[(int) Math.min(COPY_BYTES, bytes)];
            for (long written = 0; written < bytes; written += copy.length)
            {
                int length = (int) Math.min(copy.length, bytes - written);
                bits.getBytes(written, copy, 0, length);
                out.writeBytes(copy, 0, length);
            }
        }

        @Override
        public void close()
        {
            bits.free();
        }
    }

    /**
     * Reads a filter from an input that the threads share, so its absolute reads must be stateless: those of a
     * memory-mapped file are, as long as no {@code long} crosses a chunk of the mapping, whose size is a power of two.
     * The blocks start at a multiple of 64 bytes in the file for that. Other inputs can move a shared position: their
     * filters are copied to the heap ({@link #isMapped}).
     */
    static final class Reader
    {
        private final RandomAccessInput bits;
        private final int hashCount;
        private final long blocks;

        Reader(RandomAccessInput bits, int hashCount, long blocks)
        {
            this.bits = bits;
            this.hashCount = hashCount;
            this.blocks = blocks;
        }

        /**
         * @param hash where the hash of the term is computed
         * @return false when the term is certainly not in the field
         */
        boolean mayContain(BytesRef term, long[] hash) throws IOException
        {
            hash(term, hash);
            long first = block(hash, blocks) * BLOCK_BYTES;
            for (int i = 0; i < hashCount; i++)
            {
                int bit = bit(hash, i);
                if ((bits.readLong(first + (bit >>> 6) * Long.BYTES) & (1L << bit)) == 0)
                    return false;
            }
            return true;
        }
    }

    /** The inputs of memory-mapped files on JDK 19 to 21, which only the multi-release part of Lucene's jar has. */
    private static final String MEMORY_SEGMENT_INPUT = ByteBufferIndexInput.class.getPackageName() +
                                                       ".MemorySegmentIndexInput";

    /**
     * @return whether the input is a slice of a memory-mapped file, on any JDK: its absolute reads are stateless
     */
    static boolean isMapped(RandomAccessInput input)
    {
        return input instanceof ByteBufferIndexInput || input.getClass().getName().startsWith(MEMORY_SEGMENT_INPUT);
    }
}
