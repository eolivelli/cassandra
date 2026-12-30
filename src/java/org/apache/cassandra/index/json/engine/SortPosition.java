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

import java.util.List;

import com.google.common.base.Preconditions;
import com.google.common.primitives.Ints;

/**
 * A place in a {@link SortOrder}: that of a document, or one from which a search continues, where there may be no
 * document.
 */
public final class SortPosition
{
    /** The objects of a position and its slots, beside its sort keys. */
    private static final long POSITION_BYTES = 120;
    /** The objects of a sort key or a key, beside its bytes. */
    private static final long KEY_BYTES = 40;

    private static final Bytes BEFORE_EVERY_KEY = Bytes.wrap();

    private final List<Bytes> sortKeys;
    private final long token;
    private final Bytes key;

    /**
     * @param sortKeys one value for each field of the order, exactly as a document with these values has it. A string
     * has to be cut where the documents of the index cut theirs: with a longer one the search leaves out documents that
     * are equal up to the cut, or returns them again
     * @param key the key bytes, as {@link DocumentKey#key}
     */
    public SortPosition(List<Bytes> sortKeys, long token, Bytes key)
    {
        this.sortKeys = List.copyOf(sortKeys);
        this.token = token;
        this.key = Preconditions.checkNotNull(key);
    }

    /**
     * @return the position before all the documents that have these sort keys and this token, whatever their key.
     * A search that continues after a document of which only a hash of the key is known starts here: it returns again
     * the documents up to that one, which take places among its entries
     */
    public static SortPosition beforeToken(List<Bytes> sortKeys, long token)
    {
        // the key of a document is never empty
        return new SortPosition(sortKeys, token, BEFORE_EVERY_KEY);
    }

    /**
     * @param score at least 0
     * @return the position of a document in the order {@link SortOrder#byScore}
     */
    public static SortPosition ofScore(float score, long token, Bytes key)
    {
        Preconditions.checkArgument(score >= 0 && score < Float.POSITIVE_INFINITY, "The score %s", score);
        // the bytes of two such numbers have their order
        return new SortPosition(List.of(Bytes.wrap(Ints.toByteArray(Float.floatToIntBits(score)))), token, key);
    }

    /**
     * @return the score of a position in the order {@link SortOrder#byScore}
     */
    public float score()
    {
        return Float.intBitsToFloat(Ints.fromByteArray(sortKeys.get(0).array()));
    }

    public List<Bytes> sortKeys()
    {
        return sortKeys;
    }

    public long token()
    {
        return token;
    }

    public Bytes key()
    {
        return key;
    }

    /**
     * @return about the memory it takes
     */
    public long bytes()
    {
        return POSITION_BYTES + KEY_BYTES + key.length() + sortKeyBytes();
    }

    /**
     * @return the part of {@link #bytes} for the sort keys
     */
    public long sortKeyBytes()
    {
        long bytes = 0;
        for (Bytes sortKey : sortKeys)
            bytes += KEY_BYTES + sortKey.length();
        return bytes;
    }

    @Override
    public boolean equals(Object other)
    {
        if (!(other instanceof SortPosition))
            return false;
        SortPosition position = (SortPosition) other;
        return token == position.token && key.equals(position.key) && sortKeys.equals(position.sortKeys);
    }

    @Override
    public int hashCode()
    {
        return 31 * (31 * sortKeys.hashCode() + Long.hashCode(token)) + key.hashCode();
    }

    /**
     * Without the sort keys and the key, which are user data.
     */
    @Override
    public String toString()
    {
        return "token " + token + " with " + sortKeys.size() + " sort keys";
    }
}
