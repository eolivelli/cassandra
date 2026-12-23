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

import com.google.common.base.Preconditions;

/**
 * The identity of a document: the partition key. Two keys are the same when the full keys are, whatever their terms.
 */
public final class DocumentKey
{
    private final Bytes term;
    private final Bytes key;
    private final long token;
    private final boolean termHashed;

    private DocumentKey(Bytes term, Bytes key, long token, boolean termHashed)
    {
        this.term = Preconditions.checkNotNull(term);
        this.key = Preconditions.checkNotNull(key);
        this.token = token;
        this.termHashed = termHashed;
    }

    /**
     * @param term the term under which the key is indexed, and no other key
     * @param key the full serialized partition key
     */
    public static DocumentKey of(Bytes term, Bytes key, long token)
    {
        return new DocumentKey(term, key, token, false);
    }

    /**
     * @param term the term under which the key is indexed: a hash, which other keys may have too
     * @param key the full serialized partition key
     */
    public static DocumentKey withHashedTerm(Bytes term, Bytes key, long token)
    {
        return new DocumentKey(term, key, token, true);
    }

    public Bytes term()
    {
        return term;
    }

    /**
     * @return true when the full key has to be compared to know that a document with the term is the one of this key
     */
    public boolean isTermHashed()
    {
        return termHashed;
    }

    public Bytes key()
    {
        return key;
    }

    public long token()
    {
        return token;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof DocumentKey && key.equals(((DocumentKey) other).key);
    }

    @Override
    public int hashCode()
    {
        return key.hashCode();
    }

    @Override
    public String toString()
    {
        return key + "@" + token;
    }
}
