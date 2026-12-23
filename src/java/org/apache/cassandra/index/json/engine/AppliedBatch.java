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

/**
 * The result of {@link ShardEngine#apply}.
 */
public final class AppliedBatch
{
    /**
     * An update that was not applied because of its content. The key still has the document it had. It
     * takes no space: the engine looks for what the library that stores the index would refuse before it writes. Should
     * the library refuse one all the same, that one can take the space of a removed document until its segment is
     * merged, and counts in {@link ShardStatistics#heldDocuments} and {@link ShardStatistics#removedDocuments}.
     */
    public static final class Rejection
    {
        private final DocumentUpdate update;
        private final Exception cause;

        public Rejection(DocumentUpdate update, Exception cause)
        {
            this.update = update;
            this.cause = cause;
        }

        public DocumentUpdate update()
        {
            return update;
        }

        public Exception cause()
        {
            return cause;
        }
    }

    private final long sequence;
    private final List<Rejection> rejections;

    public AppliedBatch(long sequence, List<Rejection> rejections)
    {
        this.sequence = sequence;
        this.rejections = List.copyOf(rejections);
    }

    /**
     * @return a number not below that of any update of the batch: a commit whose sequence is at least this one
     * contains the batch
     */
    public long sequence()
    {
        return sequence;
    }

    /**
     * @return the updates that were not applied, in the order of the batch
     */
    public List<Rejection> rejections()
    {
        return rejections;
    }
}
