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

import java.util.function.LongPredicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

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
        /** Nothing changes. */
        SKIP,
        /** A placeholder without a version takes the place of the stored document, and the row is read again. */
        PLACEHOLDER,
        /** The stored placeholder stays, and the row is read again. */
        KEEP_PLACEHOLDER;

        /** @return whether the base row has to be read again */
        boolean needsRefresh()
        {
            return this == PLACEHOLDER || this == KEEP_PLACEHOLDER;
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
        long seconds = Math.floorDiv(entry.timestamp(), 1_000_000L);
        if (hasInvalidDeletionTime(entry))
            return DocumentVersion.of(entry.timestamp(), Long.MAX_VALUE, entry.isDeletion() ? 0 : entry.ttl(),
                                      Long.MAX_VALUE, entry.isDeletion() ? null : entry.value());
        if (entry.isDeletion())
            return DocumentVersion.of(entry.timestamp(), entry.localDeletionTime(), 0,
                                      Math.max(entry.localDeletionTime(), seconds), null);
        if (entry.ttl() > 0)
            return DocumentVersion.of(entry.timestamp(), entry.localDeletionTime(), entry.ttl(),
                                      Math.max(entry.localDeletionTime() - entry.ttl(), seconds), entry.value());
        return DocumentVersion.of(entry.timestamp(), Long.MAX_VALUE, 0, Long.MAX_VALUE, entry.value());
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
     * @param stored the document of the key, null when it has none
     * @param hasEnded whether an epoch other than 0 has ended: an sstable holds its versions
     */
    static Outcome decide(DocumentVersion version,
                          long epoch,
                          @Nullable VersionMap.Entry stored,
                          LongPredicate hasEnded)
    {
        if (stored == null)
            return Outcome.WRITE;
        DocumentVersion storedVersion = stored.version();
        if (stored.isPlaceholder())
        {
            // a placeholder that may stand for a write the index did not see keeps no version
            if (storedVersion == null)
                return Outcome.KEEP_PLACEHOLDER;
            Comparison comparison = compare(version, storedVersion);
            if (comparison == Comparison.WINS)
                return Outcome.WRITE;
            // the version that the placeholder keeps keeps its late mark
            return comparison == Comparison.SAME ? Outcome.WRITE_AGAIN : Outcome.KEEP_PLACEHOLDER;
        }
        switch (compare(version, storedVersion))
        {
            case WINS:
                return Outcome.WRITE;
            case LOSES:
                return Outcome.SKIP;
            case TIE:
                return Outcome.PLACEHOLDER;
            case SAME:
                long storedEpoch = stored.epoch();
                // so the document never keeps an open epoch older than that of the entry
                if (storedEpoch == 0 || storedEpoch >= epoch || hasEnded.test(storedEpoch))
                    return Outcome.SKIP;
                return Outcome.WRITE_AGAIN;
            default:
                throw new AssertionError();
        }
    }
}
