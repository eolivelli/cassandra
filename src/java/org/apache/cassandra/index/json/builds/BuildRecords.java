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

package org.apache.cassandra.index.json.builds;

import java.util.Set;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.concurrent.Refs;

/**
 * Keeps what the builds of a table have done, for the next start of the node.
 */
public interface BuildRecords
{
    /** For the builds of rows that the shards have already, which add nothing to what is indexed. */
    BuildRecords NONE = new BuildRecords()
    {
        @Override
        public Begin begin()
        {
            return new Begin(0, 0);
        }

        @Override
        public Refs<SSTableReader> referencePending()
        {
            return new Refs<>();
        }

        @Override
        public void built(Range<Token> slice, boolean isWhole, Set<SSTableId> read, Begin begun)
        {
        }
    };

    /** When a build began. */
    final class Begin
    {
        /** The first sequence of the journal that the build may not know of. */
        public final long sequence;
        /** The position among the builds that began and the sstables that the table was found to have. */
        public final long order;

        public Begin(long sequence, long order)
        {
            this.sequence = sequence;
            this.order = order;
        }
    }

    /**
     * A build begins, before it looks at the sstables of the table.
     *
     * @return to give to {@link #built}: what the shards come to lack from now on stays recorded as such
     */
    Begin begin();

    /**
     * @return references to the sstables that the shards lack and that the table may have no more: a compaction has
     * replaced them, and has perhaps purged deletions that only they hold
     */
    Refs<SSTableReader> referencePending();

    /**
     * The rows of sstables in the slice of a shard are in a durable commit of the shard. A crash before this is
     * recorded only costs building them again.
     *
     * @param isWhole whether these are all the sstables that the table had in the slice since the build began
     * @param begun given by {@link #begin} when the build began
     */
    void built(Range<Token> slice, boolean isWhole, Set<SSTableId> read, Begin begun);
}
