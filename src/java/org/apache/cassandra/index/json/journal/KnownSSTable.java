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

package org.apache.cassandra.index.json.journal;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.zip.CRC32C;

import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;

/**
 * An sstable whose content the index holds or has pending: its identity and its first and last token. The identity is
 * the id, the length of the data file and a check value, which metadata rewritten in place does not change.
 */
public final class KnownSSTable extends JournalValue
{
    /**
     * Where the check value comes from. An sstable has at most one digest component, of the kind that the node was
     * configured with when it wrote it.
     */
    public enum CheckKind implements Coded
    {
        /** {@link #statisticsCheck}: the sstable has no digest component. */
        STATISTICS(0),
        /** The content of the component {@code Digest.crc32}. */
        DIGEST_CRC32(1),
        /** The content of the component {@code Digest.crc32c}. */
        DIGEST_CRC32C(2),
        /** The content of the component {@code Digest.crc64nvme}. */
        DIGEST_CRC64NVME(3);

        private final int code;

        CheckKind(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    /** The longest check value. */
    public static final int MAX_CHECK_BYTES = 64;

    private final SSTableId id;
    private final long dataLength;
    private final CodedValue<CheckKind> checkKind;
    private final String check;
    private final Token first;
    private final Token last;

    /**
     * @param check the bytes of the check value in lower-case hexadecimal, at most {@link #MAX_CHECK_BYTES} bytes
     */
    public KnownSSTable(SSTableId id, long dataLength, CodedValue<CheckKind> checkKind, String check, Token first,
                        Token last)
    {
        this.id = Objects.requireNonNull(id);
        this.dataLength = Ids.check(dataLength);
        this.checkKind = Objects.requireNonNull(checkKind);
        if (check.length() > 2 * MAX_CHECK_BYTES)
            throw new IllegalArgumentException("A check value of more than " + MAX_CHECK_BYTES + " bytes: " + check);
        this.check = Ids.hex(check, check.length() / 2);
        this.first = Objects.requireNonNull(first);
        this.last = Objects.requireNonNull(last);
    }

    /**
     * The check value of an sstable without a digest component: the CRC32C of the length of its first partition key
     * (4 bytes), that key, the length of its last key (4 bytes), that key, then its minimum timestamp, its maximum
     * timestamp and its number of rows (8 bytes each), as its statistics give them; all big-endian.
     *
     * @return the 4 bytes of the CRC32C, big-endian, in lower-case hexadecimal
     */
    public static String statisticsCheck(ByteBuffer firstKey, ByteBuffer lastKey, long minTimestamp, long maxTimestamp,
                                         long rows)
    {
        ByteBuffer bytes = ByteBuffer.allocate(4 + firstKey.remaining() + 4 + lastKey.remaining() + 24);
        bytes.putInt(firstKey.remaining()).put(firstKey.duplicate())
             .putInt(lastKey.remaining()).put(lastKey.duplicate())
             .putLong(minTimestamp).putLong(maxTimestamp).putLong(rows);
        bytes.flip();
        CRC32C crc = new CRC32C();
        crc.update(bytes);
        return String.format("%08x", crc.getValue());
    }

    public SSTableId id()
    {
        return id;
    }

    public long dataLength()
    {
        return dataLength;
    }

    public CodedValue<CheckKind> checkKind()
    {
        return checkKind;
    }

    public String check()
    {
        return check;
    }

    public Token first()
    {
        return first;
    }

    public Token last()
    {
        return last;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "id", id, "dataLength", dataLength, "checkKind", checkKind, "check", check,
                             "first", first, "last", last };
    }
}
