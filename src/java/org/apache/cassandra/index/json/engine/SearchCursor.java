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

/**
 * The matches of a {@link SearchRequest}, by ascending token and, for one token, by the unsigned bytes of the full key.
 * As a {@link StoredDocument} it is the current match, from a call of {@link #next} that returned true to the following
 * call. It is used by one thread and closed by who asked for it, before the reader.
 */
public interface SearchCursor extends StoredDocument, AutoCloseable
{
    /**
     * Goes to the next match. A call may collect a whole window of tokens.
     *
     * @return false when there is none, or when the search ended at {@link SearchRequest#maxVisited}
     * @throws OperationStoppedException when {@link SearchRequest#stopped} answers true. The cursor can only be closed
     * then.
     */
    boolean next() throws IOException;

    /**
     * To be called after {@link #next} has returned false.
     *
     * @return true when all the intervals of the request have been searched, false when the search ended before
     */
    boolean isExhausted();

    /**
     * To be called after {@link #next} has returned false and when the search is not exhausted.
     *
     * @return the token up to which, inclusive, every match has been returned. A search of the intervals after it gives
     * the rest. It is at least the first token of a document of the intervals, so each search makes progress.
     */
    long stopToken();

    /**
     * @return the documents examined so far, whether they match or not. Work that a clause does for a whole segment is
     * not included.
     */
    long visited();

    /**
     * Closing twice has no effect. Every other method throws an {@link IllegalStateException} afterwards.
     */
    @Override
    void close();
}
