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
 * A transaction whose record is written and which has not ended: its commit has not returned, or its sstables are not
 * in the tracker yet.
 */
public final class OpenTransaction extends JournalValue
{
    private final long sequence;
    private final JournalRecord record;

    /**
     * @param sequence of the record, of its last part for a transaction written in parts
     * @param record a {@code flush}, {@code add}, {@code replace} or {@code drop}, or a record of a type unknown to
     * this release; a part of a transaction only in the items of a checkpoint that a reader merges
     */
    public OpenTransaction(long sequence, JournalRecord record)
    {
        JournalRecord.Type type = record.type();
        if (type != null && type != JournalRecord.Type.FLUSH && type != JournalRecord.Type.ADD
            && type != JournalRecord.Type.REPLACE && type != JournalRecord.Type.DROP)
            throw new IllegalArgumentException("Not the record of a transaction: " + record);
        this.sequence = Ids.check(sequence);
        this.record = Objects.requireNonNull(record);
    }

    public long sequence()
    {
        return sequence;
    }

    public JournalRecord record()
    {
        return record;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "sequence", sequence, "record", record };
    }
}
