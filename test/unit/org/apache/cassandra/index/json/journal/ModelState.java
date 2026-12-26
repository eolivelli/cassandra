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

import java.io.IOException;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The journal state as {@link JournalModel} drives it. {@link ReferenceState} implements it; the state of the index
 * takes its place to be checked by the same runs.
 * <p>
 * The node reads the state only through {@link #checkpoint()} and {@link #gaps(long)}, and changes it by records and by
 * what it learns without a record: that a transaction has ended, that a record is durable or a switch undone, the gaps
 * of the writes that a shard drops, and the sequence of a checkpoint of its own.
 */
interface ModelState
{
    interface Factory
    {
        /**
         * @param sequence that of the checkpoint: the next record has a higher one
         */
        ModelState create(Checkpoint checkpoint, long sequence);
    }

    /**
     * Applies a record with a sequence above that of the last one. A transaction written in parts arrives merged, as
     * the reader gives it, with the sequence of its last part.
     */
    void apply(JournalEntry entry);

    /**
     * The tracker has committed or aborted an open transaction. No record says so, except an {@code abort}.
     *
     * @param live the sstables live at that moment
     */
    void endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live);

    /**
     * Resolves every open transaction as a startup does, by the sstables that are live.
     */
    void resolve(Set<SSTableId> live);

    /**
     * A shard has dropped a write of the epoch: marks a gap over the ranges for the target of the shard, and also for
     * its target before the {@code shards} record that waits to be durable, if one does.
     */
    void markGap(long epoch, long shard, List<Range<Token>> ranges);

    /**
     * Every record up to the sequence is durable: the switches up to it no longer wait.
     */
    void durable(long sequence);

    /**
     * @return what writes the records of the state to files, or {@code null} when the model stands for the files
     */
    default Writer writer()
    {
        return null;
    }

    /** The files of a state that writes them. */
    interface Writer
    {
        /**
         * Every write of the records that are not durable fails, and so do the new files when the journal becomes
         * unavailable. The switches that wait are undone.
         */
        void fail(boolean isUnavailable);

        /**
         * New files start with a checkpoint of the state.
         *
         * @return the records written after the checkpoint, which the state has
         */
        List<JournalEntry> newFile();

        /**
         * The node crashes, while the records not durable are written, or once they all are.
         *
         * @return what a startup reads
         */
        JournalFiles.Read crash(Random random, boolean isEverythingKept) throws IOException;
    }

    /**
     * @return the sequences of the switches that wait, oldest first
     */
    List<Long> waitingSwitches();

    /**
     * @return the open transactions that had an {@code abort} record, oldest first
     */
    List<TimeUUID> abortedTransactions();

    /**
     * The switch at this sequence cannot be made durable: the state becomes what the other records alone give, the
     * later ones applied again without it, the later switches waiting again, and the marks are those of the view
     * before it. Of a {@code settings} switch a disable, a {@code pause} and its {@code resume} stay.
     */
    void undo(long switchSequence);

    /**
     * The checkpoint of a new file takes a sequence of its own, above that of the last record: at a startup, and after
     * an undone switch. The next record has a higher one.
     */
    void checkpointSequence(long sequence);

    /**
     * @return the gaps of the epoch as its {@code flush} record carries them: one per target, the union of its marks,
     * of both views while a {@code shards} record waits
     */
    List<Gap> gaps(long epoch);

    /**
     * @return the state as a checkpoint holds it
     */
    Checkpoint checkpoint();

    long lastSequence();
}
