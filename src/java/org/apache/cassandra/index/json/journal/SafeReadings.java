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

import javax.annotation.Nullable;

import org.apache.cassandra.io.sstable.SSTableId;

/**
 * How the state reads a code that this release does not know, written by a later minor format: on the safe side, so
 * that it claims no rows as indexed and drops no work. The value classes keep the code as it was written; the state
 * reads it through these methods only.
 */
public final class SafeReadings
{
    private SafeReadings()
    {
    }

    /**
     * @return the state of the shard; an unknown one is failed, and {@link #isCorrupt} says its files are corrupt
     */
    public static Shard.State state(Shard shard)
    {
        Shard.State state = shard.state().known();
        return state == null ? Shard.State.FAILED : state;
    }

    /**
     * @return whether the files of the shard are to be taken as corrupt: also when its state is unknown, so that it is
     * replaced while it has attempts left, and stays failed and not indexed once they are exhausted
     */
    public static boolean isCorrupt(Shard shard)
    {
        return shard.isCorrupt() || shard.state().known() == null;
    }

    /**
     * @return the mode of a range entry, {@code null} for an entry with a source; an unknown mode is checked
     */
    @Nullable
    public static PendingEntry.Mode mode(PendingEntry entry)
    {
        if (entry.mode() == null)
            return null;
        PendingEntry.Mode mode = entry.mode().known();
        return mode == null ? PendingEntry.Mode.CHECKED : mode;
    }

    /**
     * @return the cause; an unknown one is reconcile, which does not count toward {@code max_unindexed_percent}
     */
    public static PendingEntry.Cause cause(CodedValue<PendingEntry.Cause> cause)
    {
        return cause.known() == null ? PendingEntry.Cause.RECONCILE : cause.known();
    }

    /**
     * @return the report; an unknown one is not indexed
     */
    public static PendingEntry.Report report(CodedValue<PendingEntry.Report> report)
    {
        return report.known() == null ? PendingEntry.Report.NOT_INDEXED : report.known();
    }

    /**
     * @return whether the identity of a live sstable is the one that is known: never for a kind of check value or of id
     * that this release does not know, so that the sstable is taken for one that changed
     */
    public static boolean isSame(KnownSSTable known, SSTableId id, long dataLength, KnownSSTable.CheckKind checkKind,
                                 String check)
    {
        return isNameable(known.id())
               && known.id().equals(id)
               && known.dataLength() == dataLength
               && known.checkKind().known() == checkKind
               && known.check().equals(check);
    }

    /**
     * @return whether the id can name a live sstable: not one of a kind that this release does not know
     */
    public static boolean isNameable(SSTableId id)
    {
        return !(id instanceof UnknownSSTableId);
    }

    /**
     * @return whether the record is applied: one of an unknown kind is ignored, and its ranges stay pending
     */
    public static boolean isApplied(JournalRecord.Built built)
    {
        return built.kind().known() != null;
    }

    /**
     * @return whether the record is applied: one of an unknown kind is ignored
     */
    public static boolean isApplied(JournalRecord.Retired retired)
    {
        return retired.kind().known() != null;
    }
}
