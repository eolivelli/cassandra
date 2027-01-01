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

import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;

/**
 * The vectors that a segment is written from, by ordinal: in ascending order of their ids as unsigned numbers. For one
 * thread, and for the writer only: each step back to an earlier vector can read all of them again, so a graph, which is
 * built in random order, is not built from it.
 */
public interface VectorSource
{
    int size();

    long id(int ordinal);

    long token(int ordinal);

    Bytes key(int ordinal) throws IOException;

    /**
     * The vectors are read in ascending order, as often as needed, each time from the start; some can be left out.
     *
     * @return the vector, valid until the next call
     */
    VectorFloat<?> vector(int ordinal) throws IOException;

    /**
     * Called when everything is read, before what was made of it is used.
     *
     * @throws CorruptVectorFileException when what was read is damaged
     */
    default void finish() throws IOException
    {
    }
}
