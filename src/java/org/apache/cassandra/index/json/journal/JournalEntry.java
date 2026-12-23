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

import java.util.Objects;

/**
 * A record with its frame: its sequence, the highest sequence known durable when it was written, and the wall clock.
 */
public final class JournalEntry extends JournalValue
{
    private final long sequence;
    private final long durableSequence;
    private final long wallClock;
    private final JournalRecord record;

    /**
     * @param sequence from 1
     * @param durableSequence below {@code sequence}, 0 when no record is known durable
     * @param wallClock in milliseconds since the epoch
     */
    public JournalEntry(long sequence, long durableSequence, long wallClock, JournalRecord record)
    {
        if (durableSequence < 0 || durableSequence >= sequence)
            throw new IllegalArgumentException("Durable sequence " + durableSequence + " for record " + sequence);
        this.sequence = sequence;
        this.durableSequence = durableSequence;
        this.wallClock = wallClock;
        this.record = Objects.requireNonNull(record);
    }

    public long sequence()
    {
        return sequence;
    }

    public long durableSequence()
    {
        return durableSequence;
    }

    public long wallClock()
    {
        return wallClock;
    }

    public JournalRecord record()
    {
        return record;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "sequence", sequence, "durableSequence", durableSequence, "wallClock", wallClock,
                             "record", record };
    }
}
