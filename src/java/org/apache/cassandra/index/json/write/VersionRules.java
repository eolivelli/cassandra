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

package org.apache.cassandra.index.json.write;

import java.nio.ByteBuffer;
import java.util.function.LongPredicate;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.index.json.model.DocumentVersion;

/**
 * Which of the version of a write entry and the stored document of its key the index keeps. The rules are those of the
 * base table, so the shard ends with the same documents whatever the order in which the entries arrive.
 */
final class VersionRules
{
    /** How the version of an entry compares with a stored one. */
    enum Comparison
    {
        /** The base table keeps the entry. */
        WINS,
        /** The base table keeps the stored version. */
        LOSES,
        /** The same write again. */
        SAME,
        /** Two values that only the base table can compare. */
        TIE
    }

    /** What the index does with a write entry. */
    enum Outcome
    {
        /** The document of the entry takes the place of the stored one. */
        WRITE,
        /** The document of the entry takes the place of the stored one, with the marks of the stored one. */
        WRITE_AGAIN,
        /** The document of the entry takes the place of the stored one, with its marks and its epoch. */
        REWRITE,
        /** Nothing changes. */
        SKIP,
        /** A placeholder without a version takes the place of the stored document, and the row is read again. */
        PLACEHOLDER,
        /**
         * The row is read again, and until then the stored document stays: a placeholder, or a value that every query
         * of its row leaves out if the table does not have it.
         */
        KEEP_AND_READ;

        /** @return whether the base row has to be read again */
        boolean needsRefresh()
        {
            return this == PLACEHOLDER || this == KEEP_AND_READ;
        }
    }

    private VersionRules()
    {
    }

    /**
     * @return the version of a write entry. That of a legacy cell with an invalid deletion time never expires: its
     * local deletion time and purge base are {@link Long#MAX_VALUE}; it keeps its TTL, which tells a legacy expiring
     * cell from a value
     */
    static DocumentVersion versionOf(QueueEntry entry)
    {
        return versionOf(entry.isDeletion(), entry.timestamp(), entry.localDeletionTime(), entry.ttl(),
                         entry.value());
    }

    /**
     * @return the version of a cell of the column, as {@link #versionOf(QueueEntry)} gives it for the entry of the
     * cell; the value is hashed where it is, without a copy
     */
    static DocumentVersion versionOf(Cell<?> cell)
    {
        if (cell.isTombstone())
            return versionOf(true, cell.timestamp(), cell.localDeletionTime(), 0, null);
        boolean expiring = cell.isExpiring();
        return versionOf(false, cell.timestamp(), expiring ? cell.localDeletionTime() : Cell.NO_DELETION_TIME,
                         expiring ? cell.ttl() : 0, cell.buffer());
    }

    /**
     * @return the version of a deletion of the partition or of a row, as {@link #versionOf(QueueEntry)} gives it for
     * the entry of the deletion
     */
    static DocumentVersion versionOf(DeletionTime deletion)
    {
        return versionOf(true, deletion.markedForDeleteAt(), deletion.localDeletionTime(), 0, null);
    }

    private static DocumentVersion versionOf(boolean deletion,
                                             long timestamp,
                                             long localDeletionTime,
                                             int ttl,
                                             @Nullable ByteBuffer value)
    {
        long seconds = Math.floorDiv(timestamp, 1_000_000L);
        if (localDeletionTime == CellData.INVALID_DELETION_TIME)
            return DocumentVersion.of(timestamp, Long.MAX_VALUE, deletion ? 0 : ttl, Long.MAX_VALUE,
                                      deletion ? null : value);
        if (deletion)
            return DocumentVersion.of(timestamp, localDeletionTime, 0, Math.max(localDeletionTime, seconds), null);
        if (ttl > 0)
            return DocumentVersion.of(timestamp, localDeletionTime, ttl, Math.max(localDeletionTime - ttl, seconds),
                                      value);
        return DocumentVersion.of(timestamp, Long.MAX_VALUE, 0, Long.MAX_VALUE, value);
    }

    /**
     * @return whether the entry is of a legacy cell, whose expiration is not known: every query has to look at its row
     */
    static boolean hasInvalidDeletionTime(QueueEntry entry)
    {
        return entry.localDeletionTime() == CellData.INVALID_DELETION_TIME;
    }

    /**
     * Compares as the base table reconciles two cells: the higher timestamp; at the same timestamp a deletion, then an
     * expiring value, then a value that does not expire; then the higher local deletion time; then the lower TTL. What
     * is still equal is the same write when the values are, and otherwise a tie that the values decide. A legacy
     * expiring cell against another expiring cell of the same timestamp is a tie too, unless it is the same write: the
     * base table reads it.
     */
    @VisibleForTesting
    static Comparison compare(DocumentVersion entry, DocumentVersion stored)
    {
        if (entry.timestamp() != stored.timestamp())
            return entry.timestamp() > stored.timestamp() ? Comparison.WINS : Comparison.LOSES;
        int rank = Integer.compare(rank(entry), rank(stored));
        if (rank != 0)
            return rank > 0 ? Comparison.WINS : Comparison.LOSES;
        if ((isLegacyExpiring(entry) || isLegacyExpiring(stored)) && !entry.equals(stored))
            return Comparison.TIE;
        if (entry.localDeletionTime() != stored.localDeletionTime())
            return entry.localDeletionTime() > stored.localDeletionTime() ? Comparison.WINS : Comparison.LOSES;
        if (entry.ttl() != stored.ttl())
            return entry.ttl() < stored.ttl() ? Comparison.WINS : Comparison.LOSES;
        return entry.hasSameValue(stored) ? Comparison.SAME : Comparison.TIE;
    }

    /**
     * @param gcBefore the time in seconds before which the table purges its deletions
     * @return whether the version is a deletion or an expired value that a compaction may have removed from the table:
     * an expired value becomes a deletion made when it was written
     */
    static boolean mayBePurged(DocumentVersion version, long nowInSeconds, long gcBefore)
    {
        return version.localDeletionTime() <= nowInSeconds && version.localDeletionTime() - version.ttl() < gcBefore;
    }

    private static boolean isLegacyExpiring(DocumentVersion version)
    {
        return version.ttl() > 0 && version.localDeletionTime() == Long.MAX_VALUE;
    }

    private static int rank(DocumentVersion version)
    {
        if (version.isDeletion())
            return 2;
        return version.ttl() > 0 ? 1 : 0;
    }

    /**
     * Decides what a write entry does to the stored document of its key.
     *
     * @param version of the entry
     * @param epoch of the entry
     * @param rewrites whether the entry replaces the stored document of its own version, whose fields may be older
     * @param stored the document of the key, null when it has none
     * @param hasEnded whether an epoch other than 0 has ended: an sstable holds its versions
     * @param mayBePurged see {@link #mayBePurged}
     */
    static Outcome decide(DocumentVersion version,
                          long epoch,
                          boolean rewrites,
                          @Nullable VersionMap.Entry stored,
                          LongPredicate hasEnded,
                          Predicate<DocumentVersion> mayBePurged)
    {
        if (stored == null)
            return Outcome.WRITE;
        DocumentVersion storedVersion = stored.version();
        if (stored.isPlaceholder())
        {
            // a placeholder that may stand for a write the index did not see keeps no version
            if (storedVersion == null)
                return Outcome.KEEP_AND_READ;
            Comparison comparison = compare(version, storedVersion);
            if (comparison == Comparison.WINS)
                return Outcome.WRITE;
            // the version that the placeholder keeps keeps its late mark
            return comparison == Comparison.SAME ? Outcome.WRITE_AGAIN : Outcome.KEEP_AND_READ;
        }
        switch (compare(version, storedVersion))
        {
            case WINS:
                // a build may read a deletion that the table has purged since, and then accepted the stored version
                return mayBePurged.test(version) && !mayBePurged.test(storedVersion) ? Outcome.KEEP_AND_READ
                                                                                      : Outcome.WRITE;
            case LOSES:
                // a table that has purged the stored version accepts the entry, and a deletion that stayed would hide
                // the row if it were never read
                return mayBePurged.test(storedVersion) ? Outcome.PLACEHOLDER : Outcome.SKIP;
            case TIE:
                return Outcome.PLACEHOLDER;
            case SAME:
                long storedEpoch = stored.epoch();
                // so the document never keeps an open epoch older than that of the entry
                if (storedEpoch == 0 || storedEpoch >= epoch || hasEnded.test(storedEpoch))
                    return rewrites ? Outcome.REWRITE : Outcome.SKIP;
                return Outcome.WRITE_AGAIN;
            default:
                throw new AssertionError();
        }
    }
}
