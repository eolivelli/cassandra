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

package org.apache.cassandra.index.json.model;

import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;

/**
 * The version of the row that a document was made from, which is stored with the document.
 * <p>
 * <b>Its bytes are part of the format of the index</b>: a change needs a new version of the format.
 */
public final class DocumentVersion
{
    private static final int LOCAL_DELETION_TIME = Long.BYTES;
    private static final int TTL = LOCAL_DELETION_TIME + Long.BYTES;
    private static final int PURGE_BASE = TTL + Integer.BYTES;
    private static final int VALUE_HASH = PURGE_BASE + Long.BYTES;
    static final int LENGTH = VALUE_HASH + Encodings.HASH_LENGTH;

    private final long timestamp;
    private final long localDeletionTime;
    private final int ttl;
    private final long purgeBase;
    private final byte[] valueHash;

    private DocumentVersion(long timestamp, long localDeletionTime, int ttl, long purgeBase, byte[] valueHash)
    {
        this.timestamp = timestamp;
        this.localDeletionTime = localDeletionTime;
        this.ttl = ttl;
        this.purgeBase = purgeBase;
        this.valueHash = valueHash;
    }

    /**
     * @param value the bytes of the cell value, {@code null} for a deletion; the position is not changed
     */
    public static DocumentVersion of(long timestamp,
                                     long localDeletionTime,
                                     int ttl,
                                     long purgeBase,
                                     @Nullable ByteBuffer value)
    {
        byte[] valueHash = value == null ? new byte[Encodings.HASH_LENGTH] : Sha256.start().put(value).finish();
        return new DocumentVersion(timestamp, localDeletionTime, ttl, purgeBase, valueHash);
    }

    public static DocumentVersion decode(byte[] bytes)
    {
        if (bytes.length != LENGTH)
            throw new IllegalArgumentException("A version has " + LENGTH + " bytes, but this one has " + bytes.length);
        return new DocumentVersion(Encodings.getLong(bytes, 0),
                                   Encodings.getLong(bytes, LOCAL_DELETION_TIME),
                                   Encodings.getInt(bytes, TTL),
                                   Encodings.getLong(bytes, PURGE_BASE),
                                   Arrays.copyOfRange(bytes, VALUE_HASH, LENGTH));
    }

    public byte[] encode()
    {
        byte[] bytes = new byte[LENGTH];
        Encodings.putLong(bytes, 0, timestamp);
        Encodings.putLong(bytes, LOCAL_DELETION_TIME, localDeletionTime);
        Encodings.putInt(bytes, TTL, ttl);
        Encodings.putLong(bytes, PURGE_BASE, purgeBase);
        System.arraycopy(valueHash, 0, bytes, VALUE_HASH, Encodings.HASH_LENGTH);
        return bytes;
    }

    public long timestamp()
    {
        return timestamp;
    }

    public long localDeletionTime()
    {
        return localDeletionTime;
    }

    public int ttl()
    {
        return ttl;
    }

    public long purgeBase()
    {
        return purgeBase;
    }

    /**
     * @return whether both were made from the same value, or both from none
     */
    public boolean hasSameValue(DocumentVersion other)
    {
        return Arrays.equals(valueHash, other.valueHash);
    }

    /**
     * @return whether it is the version of a deletion, which has no value
     */
    public boolean isDeletion()
    {
        for (byte b : valueHash)
        {
            if (b != 0)
                return false;
        }
        return true;
    }

    @Override
    public boolean equals(Object other)
    {
        if (!(other instanceof DocumentVersion))
            return false;
        DocumentVersion version = (DocumentVersion) other;
        return timestamp == version.timestamp && localDeletionTime == version.localDeletionTime &&
               ttl == version.ttl && purgeBase == version.purgeBase && Arrays.equals(valueHash, version.valueHash);
    }

    @Override
    public int hashCode()
    {
        return Long.hashCode(timestamp) * 31 + Arrays.hashCode(valueHash);
    }

    @Override
    public String toString()
    {
        return (isDeletion() ? "deletion@" : "value@") + timestamp + " ldt " + localDeletionTime + " ttl " + ttl;
    }
}
