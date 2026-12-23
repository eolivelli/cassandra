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
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;

/**
 * An entry of the pending set: the target lacks the rows of these token ranges, those of one sstable or, for a range
 * entry, everything the base table holds there. A record does not write the sequences of the ranges: each takes the
 * sequence of the record; a checkpoint writes them beside the entry ({@link CheckpointEntry}).
 */
public final class PendingEntry extends JournalValue
{
    /** How a range entry is built. */
    public enum Mode implements Coded
    {
        PLAIN(0), CHECKED(1);

        private final int code;

        Mode(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    public enum Cause implements Coded
    {
        FIRST_BUILD(0), BOOTSTRAP(1), OWNERSHIP_CHANGE(2), LOST_SHARD(3), GAP(4), REPAIR(5), IMPORT(6), TRUNCATE(7),
        RECONCILE(8);

        private final int code;

        Cause(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    public enum Report implements Coded
    {
        NOT_INDEXED(0), INCOMPLETE(1);

        private final int code;

        Report(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    private final Target target;
    private final List<Range<Token>> ranges;
    @Nullable
    private final SSTableId source;
    @Nullable
    private final CodedValue<Mode> mode;
    private final CodedValue<Cause> cause;
    private final CodedValue<Report> report;
    private final long since;

    /**
     * @param source the sstable of the entry, {@code null} for a range entry
     * @param mode of a range entry; {@code null} when there is a source
     * @param since the time of the record that added the entry, in milliseconds
     */
    public PendingEntry(Target target,
                        List<Range<Token>> ranges,
                        @Nullable SSTableId source,
                        @Nullable CodedValue<Mode> mode,
                        CodedValue<Cause> cause,
                        CodedValue<Report> report,
                        long since)
    {
        if ((source == null) == (mode == null))
            throw new IllegalArgumentException("A mode for a range entry, and only for it");
        this.target = Objects.requireNonNull(target);
        this.ranges = Ids.list(ranges);
        this.source = source;
        this.mode = mode;
        this.cause = Objects.requireNonNull(cause);
        this.report = Objects.requireNonNull(report);
        this.since = since;
    }

    public Target target()
    {
        return target;
    }

    public List<Range<Token>> ranges()
    {
        return ranges;
    }

    @Nullable
    public SSTableId source()
    {
        return source;
    }

    @Nullable
    public CodedValue<Mode> mode()
    {
        return mode;
    }

    public CodedValue<Cause> cause()
    {
        return cause;
    }

    public CodedValue<Report> report()
    {
        return report;
    }

    public long since()
    {
        return since;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "target", target, "ranges", ranges, "source", source, "mode", mode, "cause", cause,
                             "report", report, "since", since };
    }
}
