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

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * An sstable of an {@code add} record, with the token ranges it makes pending and their report.
 */
public final class AddedSSTable extends JournalValue
{
    private final KnownSSTable sstable;
    private final List<Range<Token>> ranges;
    private final CodedValue<PendingEntry.Report> report;

    public AddedSSTable(KnownSSTable sstable, List<Range<Token>> ranges, CodedValue<PendingEntry.Report> report)
    {
        this.sstable = Objects.requireNonNull(sstable);
        this.ranges = Ids.list(ranges);
        this.report = Objects.requireNonNull(report);
    }

    public KnownSSTable sstable()
    {
        return sstable;
    }

    public List<Range<Token>> ranges()
    {
        return ranges;
    }

    public CodedValue<PendingEntry.Report> report()
    {
        return report;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "sstable", sstable, "ranges", ranges, "report", report };
    }
}
