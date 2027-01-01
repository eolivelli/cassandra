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

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.index.json.engine.Bytes;

/**
 * The vectors that a segment is written from, by ordinal: in ascending order of their ids as unsigned numbers. They can be
 * read in any order, as often as needed. For one thread.
 */
public interface VectorSource
{
    int size();

    long id(int ordinal);

    long token(int ordinal);

    Bytes key(int ordinal) throws IOException;

    /**
     * @return the bytes of the {@link StoredVectors stored vector}, from the position on, valid until the next call
     * @throws CorruptVectorFileException when they do not match their checksum
     */
    ByteBuffer stored(int ordinal) throws IOException;

    /** @return whether the length of every full vector was 1, but for rounding */
    boolean areUnitLength();

    /**
     * Called when everything is read, before what was made of it is used.
     *
     * @throws CorruptVectorFileException when what was read is damaged
     */
    default void finish() throws IOException
    {
    }
}
