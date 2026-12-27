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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.TABLE;
import static org.apache.cassandra.index.json.write.VersionRules.Comparison.LOSES;
import static org.apache.cassandra.index.json.write.VersionRules.Comparison.SAME;
import static org.apache.cassandra.index.json.write.VersionRules.Comparison.TIE;
import static org.apache.cassandra.index.json.write.VersionRules.Comparison.WINS;
import static org.apache.cassandra.index.json.write.VersionRules.Outcome.KEEP_AND_READ;
import static org.apache.cassandra.index.json.write.VersionRules.Outcome.PLACEHOLDER;
import static org.apache.cassandra.index.json.write.VersionRules.Outcome.REWRITE;
import static org.apache.cassandra.index.json.write.VersionRules.Outcome.SKIP;
import static org.apache.cassandra.index.json.write.VersionRules.Outcome.WRITE;
import static org.apache.cassandra.index.json.write.VersionRules.Outcome.WRITE_AGAIN;
import static org.assertj.core.api.Assertions.assertThat;

public class VersionRulesTest
{
    private static final long NEVER = Long.MAX_VALUE;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static DocumentVersion value(long timestamp, String value)
    {
        return DocumentVersion.of(timestamp, NEVER, 0, NEVER, ByteBufferUtil.bytes(value));
    }

    private static DocumentVersion expiring(long timestamp, long localDeletionTime, int ttl, String value)
    {
        return DocumentVersion.of(timestamp, localDeletionTime, ttl, localDeletionTime - ttl,
                                  ByteBufferUtil.bytes(value));
    }

    private static DocumentVersion legacy(long timestamp, int ttl, String value)
    {
        return DocumentVersion.of(timestamp, NEVER, ttl, NEVER, ByteBufferUtil.bytes(value));
    }

    private static DocumentVersion deletion(long timestamp, long localDeletionTime)
    {
        return DocumentVersion.of(timestamp, localDeletionTime, 0, localDeletionTime, null);
    }

    private static QueueEntry entryOf(Cell<?> cell)
    {
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(TABLE, QueueFixture.decorated(1),
                                                                 BTreeRow.singleCellRow(Clustering.EMPTY, cell));
        return QueueEntry.of(update, COLUMN);
    }

    /**
     * The version of a legacy cell with an invalid deletion time never expires and keeps its TTL; that of a legacy
     * deletion has none. Every query rechecks the row of such a value.
     */
    @Test
    public void testLegacyCellNeverExpires()
    {
        ByteBuffer json = ByteBufferUtil.bytes("{}");
        QueueEntry legacy = entryOf(new BufferCell(COLUMN, 2_000_000, 100, CellData.INVALID_DELETION_TIME, json,
                                                   null));
        DocumentVersion version = VersionRules.versionOf(legacy);
        assertThat(VersionRules.hasInvalidDeletionTime(legacy)).isTrue();
        assertThat(version.localDeletionTime()).isEqualTo(NEVER);
        assertThat(version.purgeBase()).isEqualTo(NEVER);
        assertThat(version.ttl()).isEqualTo(100);
        assertThat(version.isDeletion()).isFalse();
        assertThat(version).isEqualTo(legacy(2_000_000, 100, "{}"));

        QueueEntry legacyDeletion = entryOf(new BufferCell(COLUMN, 2_000_000, Cell.NO_TTL,
                                                           CellData.INVALID_DELETION_TIME,
                                                           ByteBufferUtil.EMPTY_BYTE_BUFFER, null));
        DocumentVersion deletion = VersionRules.versionOf(legacyDeletion);
        assertThat(legacyDeletion.isDeletion()).isTrue();
        assertThat(deletion.isDeletion()).isTrue();
        assertThat(deletion.localDeletionTime()).isEqualTo(NEVER);
        assertThat(deletion.purgeBase()).isEqualTo(NEVER);
        assertThat(deletion.ttl()).isZero();

        QueueEntry expiring = entryOf(BufferCell.expiring(COLUMN, 2_000_000, 100, 1000, json));
        assertThat(VersionRules.hasInvalidDeletionTime(expiring)).isFalse();
        assertThat(VersionRules.versionOf(expiring)).isEqualTo(expiring(2_000_000, 1100, 100, "{}"));
        // a timestamp in the future keeps the purge base at it
        QueueEntry future = entryOf(BufferCell.tombstone(COLUMN, 5_000_000_000L, 1000));
        assertThat(VersionRules.versionOf(future).purgeBase()).isEqualTo(5000);
    }

    @Test
    public void testComparisonFollowsTheBaseTable()
    {
        // the higher timestamp
        assertThat(VersionRules.compare(value(2, "a"), deletion(1, 100))).isEqualTo(WINS);
        assertThat(VersionRules.compare(deletion(1, 100), value(2, "a"))).isEqualTo(LOSES);
        // a deletion, then an expiring value, then a value
        assertThat(VersionRules.compare(deletion(1, 100), expiring(1, 200, 10, "a"))).isEqualTo(WINS);
        assertThat(VersionRules.compare(expiring(1, 200, 10, "a"), deletion(1, 100))).isEqualTo(LOSES);
        assertThat(VersionRules.compare(expiring(1, 200, 10, "a"), value(1, "a"))).isEqualTo(WINS);
        assertThat(VersionRules.compare(value(1, "a"), expiring(1, 200, 10, "a"))).isEqualTo(LOSES);
        assertThat(VersionRules.compare(deletion(1, 100), value(1, "a"))).isEqualTo(WINS);
        // the higher local deletion time
        assertThat(VersionRules.compare(deletion(1, 101), deletion(1, 100))).isEqualTo(WINS);
        assertThat(VersionRules.compare(expiring(1, 200, 10, "a"), expiring(1, 201, 10, "a"))).isEqualTo(LOSES);
        // the lower TTL
        assertThat(VersionRules.compare(expiring(1, 200, 10, "a"), expiring(1, 200, 20, "b"))).isEqualTo(WINS);
        assertThat(VersionRules.compare(expiring(1, 200, 20, "a"), expiring(1, 200, 10, "b"))).isEqualTo(LOSES);
        // then the value
        assertThat(VersionRules.compare(deletion(1, 100), deletion(1, 100))).isEqualTo(SAME);
        assertThat(VersionRules.compare(value(1, "a"), value(1, "a"))).isEqualTo(SAME);
        assertThat(VersionRules.compare(expiring(1, 200, 10, "a"), expiring(1, 200, 10, "a"))).isEqualTo(SAME);
        assertThat(VersionRules.compare(value(1, "a"), value(1, "b"))).isEqualTo(TIE);
        assertThat(VersionRules.compare(expiring(1, 200, 10, "a"), expiring(1, 200, 10, "b"))).isEqualTo(TIE);
        // an empty value is not a deletion
        assertThat(VersionRules.compare(deletion(1, 100), value(1, ""))).isEqualTo(WINS);
        // a legacy expiring cell: expiring against a value and a deletion, a tie against another expiring cell
        assertThat(VersionRules.compare(legacy(1, 10, "a"), value(1, "a"))).isEqualTo(WINS);
        assertThat(VersionRules.compare(value(1, "b"), legacy(1, 10, "a"))).isEqualTo(LOSES);
        assertThat(VersionRules.compare(deletion(1, 100), legacy(1, 10, "a"))).isEqualTo(WINS);
        assertThat(VersionRules.compare(legacy(1, 10, "a"), expiring(1, 200, 10, "b"))).isEqualTo(TIE);
        assertThat(VersionRules.compare(expiring(1, 200, 50, "b"), legacy(1, 10, "a"))).isEqualTo(TIE);
        assertThat(VersionRules.compare(legacy(1, 10, "a"), legacy(1, 20, "a"))).isEqualTo(TIE);
        assertThat(VersionRules.compare(legacy(1, 10, "a"), legacy(1, 10, "a"))).isEqualTo(SAME);
    }

    /** The decision on a table that has purged nothing. */
    private static VersionRules.Outcome decide(DocumentVersion version,
                                               long epoch,
                                               VersionMap.Entry stored,
                                               LongPredicate hasEnded)
    {
        return VersionRules.decide(version, epoch, false, stored, hasEnded, purged -> false);
    }

    @Test
    public void testDecisionOnAVersionThatTheTableMayHavePurged()
    {
        VersionMap.Entry stored = new VersionMap.Entry(deletion(10, 100), 0, false, false, null);
        assertThat(VersionRules.decide(value(9, "a"), 0, false, stored, epoch -> false, version -> true))
        .isEqualTo(PLACEHOLDER);
        assertThat(VersionRules.decide(value(9, "a"), 0, false, stored, epoch -> false, version -> false))
        .isEqualTo(SKIP);
        assertThat(VersionRules.decide(value(11, "a"), 0, false, stored, epoch -> false, version -> true))
        .isEqualTo(WRITE);

        // the entry is the deletion that may be purged
        VersionMap.Entry live = new VersionMap.Entry(value(9, "a"), 0, false, false, null);
        assertThat(VersionRules.decide(deletion(10, 100), 0, false, live, epoch -> false, DocumentVersion::isDeletion))
        .isEqualTo(KEEP_AND_READ);
        assertThat(VersionRules.decide(deletion(10, 100), 0, false, live, epoch -> false, version -> false))
        .isEqualTo(WRITE);
        assertThat(VersionRules.decide(deletion(11, 100), 0, false, stored, epoch -> false, version -> true))
        .isEqualTo(WRITE);
    }

    @Test
    public void testMayBePurged()
    {
        assertThat(VersionRules.mayBePurged(deletion(1, 99), 200, 100)).isTrue();
        assertThat(VersionRules.mayBePurged(deletion(1, 100), 200, 100)).isFalse();
        assertThat(VersionRules.mayBePurged(value(1, "a"), 200, 100)).isFalse();
        assertThat(VersionRules.mayBePurged(legacy(1, 10, "a"), 200, 100)).isFalse();
        // written at 99 and expired at 200: purged from then on, not when the grace period after its end passes
        assertThat(VersionRules.mayBePurged(expiring(1, 200, 101, "a"), 200, 100)).isTrue();
        assertThat(VersionRules.mayBePurged(expiring(1, 200, 101, "a"), 199, 100)).isFalse();
        assertThat(VersionRules.mayBePurged(expiring(1, 200, 100, "a"), 200, 100)).isFalse();
    }

    @Test
    public void testDecisionOnADocument()
    {
        VersionMap.Entry stored = new VersionMap.Entry(value(10, "a"), 5, false, true, null);
        assertThat(decide(value(10, "a"), 6, null, epoch -> false)).isEqualTo(WRITE);
        assertThat(decide(value(11, "a"), 6, stored, epoch -> false)).isEqualTo(WRITE);
        assertThat(decide(value(9, "a"), 6, stored, epoch -> false)).isEqualTo(SKIP);
        assertThat(decide(value(10, "b"), 6, stored, epoch -> false)).isEqualTo(PLACEHOLDER);
        assertThat(PLACEHOLDER.needsRefresh()).isTrue();

        // the same write again: written again only to replace an open epoch older than its own
        assertThat(decide(value(10, "a"), 6, stored, epoch -> false)).isEqualTo(WRITE_AGAIN);
        assertThat(decide(value(10, "a"), 6, stored, epoch -> epoch == 5)).isEqualTo(SKIP);
        assertThat(decide(value(10, "a"), 5, stored, epoch -> false)).isEqualTo(SKIP);
        assertThat(decide(value(10, "a"), 4, stored, epoch -> false)).isEqualTo(SKIP);
        assertThat(decide(value(10, "a"), 0, stored, epoch -> false)).isEqualTo(SKIP);
        VersionMap.Entry fromAnSSTable = new VersionMap.Entry(value(10, "a"), 0, false, false, null);
        assertThat(decide(value(10, "a"), 6, fromAnSSTable, epoch -> false)).isEqualTo(SKIP);
        assertThat(WRITE_AGAIN.needsRefresh()).isFalse();

        // a build for a new sort path makes the same document again, and no other
        LongPredicate open = epoch -> false;
        Predicate<DocumentVersion> kept = version -> false;
        assertThat(VersionRules.decide(value(10, "a"), 0, true, stored, open, kept)).isEqualTo(REWRITE);
        assertThat(VersionRules.decide(value(10, "a"), 0, true, fromAnSSTable, open, kept)).isEqualTo(REWRITE);
        assertThat(VersionRules.decide(value(9, "a"), 0, true, stored, open, kept)).isEqualTo(SKIP);
        assertThat(VersionRules.decide(value(11, "a"), 0, true, stored, open, kept)).isEqualTo(WRITE);
        assertThat(VersionRules.decide(value(10, "b"), 0, true, stored, open, kept)).isEqualTo(PLACEHOLDER);
        assertThat(REWRITE.needsRefresh()).isFalse();
    }

    @Test
    public void testDecisionOnAPlaceholder()
    {
        VersionMap.Entry withoutVersion = new VersionMap.Entry(null, 0, true, false, null);
        assertThat(decide(value(100, "a"), 6, withoutVersion, epoch -> false))
        .isEqualTo(KEEP_AND_READ);
        assertThat(KEEP_AND_READ.needsRefresh()).isTrue();

        VersionMap.Entry withVersion = new VersionMap.Entry(value(10, "a"), 0, true, false, null);
        // the same version keeps the marks of the placeholder
        assertThat(decide(value(10, "a"), 6, withVersion, epoch -> false)).isEqualTo(WRITE_AGAIN);
        assertThat(decide(value(11, "a"), 6, withVersion, epoch -> false)).isEqualTo(WRITE);
        assertThat(decide(value(9, "a"), 6, withVersion, epoch -> false)).isEqualTo(KEEP_AND_READ);
        assertThat(decide(value(10, "b"), 6, withVersion, epoch -> false)).isEqualTo(KEEP_AND_READ);
    }
}
