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

import java.util.List;
import java.util.Objects;

/**
 * An entry of the pending set as a checkpoint holds it: with the sequence of each of its token ranges.
 */
public final class CheckpointEntry extends JournalValue
{
    private final PendingEntry entry;
    private final List<Long> sequences;

    /**
     * @param sequences one for each range of the entry, in the same order
     */
    public CheckpointEntry(PendingEntry entry, List<Long> sequences)
    {
        if (sequences.size() != entry.ranges().size())
            throw new IllegalArgumentException(sequences.size() + " sequences for " + entry.ranges().size()
                                               + " ranges");
        for (long sequence : sequences)
            Ids.check(sequence);
        this.entry = Objects.requireNonNull(entry);
        this.sequences = Ids.list(sequences);
    }

    public PendingEntry entry()
    {
        return entry;
    }

    public List<Long> sequences()
    {
        return sequences;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "entry", entry, "sequences", sequences };
    }
}
