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

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

/**
 * The whole state that a checkpoint holds, open transactions included, as one value: what a writer turns into the
 * records of a checkpoint ({@link #begin()}, {@link #items()}), and what {@link Assembler} builds from them. The boot
 * counter of the state is that of the header of the file.
 */
public final class Checkpoint extends JournalValue
{
    /** Below the size of an item, for what the ids of truncated sstables do not count. */
    private static final int ITEM_MARGIN_BYTES = 64;

    private final long time;
    private final long nextGenerationId;
    private final long nextShardId;
    private final List<Generation> generations;
    private final List<Shard> shards;
    private final long lowWaterMark;
    private final List<Long> endedEpochs;
    private final List<KnownSSTable> known;
    private final List<CheckpointEntry> pending;
    @Nullable
    private final TruncateMarker truncate;
    private final Settings settings;
    private final List<OpenTransaction> openTransactions;
    private final List<JournalRecord.CheckpointItem> unknownItems;

    /**
     * @param time the newest wall clock of any record, in milliseconds
     * @param lowWaterMark every epoch up to it has ended
     * @param endedEpochs the epochs above the low-water mark that have ended
     * @param truncate {@code null} when no truncate is under way
     * @param settings the switches, the overrides and the format written
     * @param unknownItems the items of kinds that this release does not know, kept to be written again
     */
    public Checkpoint(long time,
                      long nextGenerationId,
                      long nextShardId,
                      List<Generation> generations,
                      List<Shard> shards,
                      long lowWaterMark,
                      List<Long> endedEpochs,
                      List<KnownSSTable> known,
                      List<CheckpointEntry> pending,
                      @Nullable TruncateMarker truncate,
                      Settings settings,
                      List<OpenTransaction> openTransactions,
                      List<JournalRecord.CheckpointItem> unknownItems)
    {
        this(time, nextGenerationId, nextShardId, generations, shards, lowWaterMark, endedEpochs, known, pending,
             truncate, settings, openTransactions, unknownItems, true);
    }

    /**
     * @param isChecked false only to write checkpoints that a reader takes for damage
     */
    @VisibleForTesting
    Checkpoint(long time,
               long nextGenerationId,
               long nextShardId,
               List<Generation> generations,
               List<Shard> shards,
               long lowWaterMark,
               List<Long> endedEpochs,
               List<KnownSSTable> known,
               List<CheckpointEntry> pending,
               @Nullable TruncateMarker truncate,
               Settings settings,
               List<OpenTransaction> openTransactions,
               List<JournalRecord.CheckpointItem> unknownItems,
               boolean isChecked)
    {
        if (isChecked)
        {
            for (OpenTransaction transaction : openTransactions)
            {
                if (transaction.record() instanceof JournalRecord.TransactionRecord
                    && !((JournalRecord.TransactionRecord) transaction.record()).isWhole())
                    throw new IllegalArgumentException("A part of a transaction, not a whole one: " + transaction);
            }
        }
        for (long epoch : endedEpochs)
            Ids.check(epoch);
        for (JournalRecord.CheckpointItem item : unknownItems)
        {
            if (item.kind().known() != null)
                throw new IllegalArgumentException("Not an unknown item: " + item);
        }
        this.time = time;
        this.nextGenerationId = Ids.check(nextGenerationId);
        this.nextShardId = Ids.check(nextShardId);
        this.generations = Ids.list(generations);
        this.shards = Ids.list(shards);
        this.lowWaterMark = Ids.check(lowWaterMark);
        this.endedEpochs = Ids.list(endedEpochs);
        this.known = Ids.list(known);
        this.pending = Ids.list(pending);
        this.truncate = truncate;
        this.settings = Objects.requireNonNull(settings);
        this.openTransactions = Ids.list(openTransactions);
        this.unknownItems = Ids.list(unknownItems);
    }

    /**
     * @return the first record of the checkpoint
     */
    public JournalRecord.CheckpointBegin begin()
    {
        TruncateMarker head = truncate == null
                              ? null
                              : new TruncateMarker(truncate.step(), truncate.truncatedAt(), List.of());
        return new JournalRecord.CheckpointBegin(time, nextGenerationId, nextShardId, lowWaterMark, head, settings);
    }

    /**
     * @return the items of the checkpoint, in the order in which they are written: an open transaction as its parts
     */
    public List<JournalRecord.CheckpointItem> items()
    {
        List<JournalRecord.CheckpointItem> items = new ArrayList<>();
        for (Generation generation : generations)
            items.add(JournalRecord.CheckpointItem.of(generation));
        for (Shard shard : shards)
            items.add(JournalRecord.CheckpointItem.of(shard));
        for (long epoch : endedEpochs)
            items.add(JournalRecord.CheckpointItem.endedEpoch(epoch));
        for (KnownSSTable sstable : known)
            items.add(JournalRecord.CheckpointItem.of(sstable));
        for (CheckpointEntry entry : pending)
            items.add(JournalRecord.CheckpointItem.of(entry));
        if (truncate != null)
        {
            // the ids of a directory may take several items, which the reader joins again
            for (TruncatedSSTables sstables : truncate.sstables())
            {
                for (TruncatedSSTables piece : sstables.split(JournalFormat.MAX_ITEM_BYTES - ITEM_MARGIN_BYTES))
                    items.add(JournalRecord.CheckpointItem.of(piece));
            }
        }
        for (OpenTransaction transaction : openTransactions)
        {
            if (transaction.record() instanceof JournalRecord.TransactionRecord
                && ((JournalRecord.TransactionRecord) transaction.record()).isWhole())
            {
                // one item per part, with the sequence of the transaction
                for (JournalRecord.TransactionRecord part
                     : TransactionParts.split((JournalRecord.TransactionRecord) transaction.record()))
                    items.add(JournalRecord.CheckpointItem.of(new OpenTransaction(transaction.sequence(), part)));
            }
            else
            {
                items.add(JournalRecord.CheckpointItem.of(transaction));
            }
        }
        items.addAll(unknownItems);
        return items;
    }

    public long time()
    {
        return time;
    }

    public long nextGenerationId()
    {
        return nextGenerationId;
    }

    public long nextShardId()
    {
        return nextShardId;
    }

    public List<Generation> generations()
    {
        return generations;
    }

    public List<Shard> shards()
    {
        return shards;
    }

    public long lowWaterMark()
    {
        return lowWaterMark;
    }

    public List<Long> endedEpochs()
    {
        return endedEpochs;
    }

    public List<KnownSSTable> known()
    {
        return known;
    }

    public List<CheckpointEntry> pending()
    {
        return pending;
    }

    @Nullable
    public TruncateMarker truncate()
    {
        return truncate;
    }

    public Settings settings()
    {
        return settings;
    }

    public List<OpenTransaction> openTransactions()
    {
        return openTransactions;
    }

    public List<JournalRecord.CheckpointItem> unknownItems()
    {
        return unknownItems;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "time", time, "nextGenerationId", nextGenerationId, "nextShardId", nextShardId,
                             "generations", generations, "shards", shards, "lowWaterMark", lowWaterMark,
                             "endedEpochs", endedEpochs, "known", known, "pending", pending, "truncate", truncate,
                             "settings", settings, "openTransactions", openTransactions, "unknownItems", unknownItems };
    }

    /**
     * Builds a checkpoint from its records, in the order a reader passes them on.
     */
    public static final class Assembler
    {
        private JournalRecord.CheckpointBegin begin;
        private final List<Generation> generations = new ArrayList<>();
        private final List<Shard> shards = new ArrayList<>();
        private final List<Long> endedEpochs = new ArrayList<>();
        private final List<KnownSSTable> known = new ArrayList<>();
        private final List<CheckpointEntry> pending = new ArrayList<>();
        private final List<TruncatedSSTables> truncated = new ArrayList<>();
        private final List<OpenTransaction> openTransactions = new ArrayList<>();
        private final List<JournalRecord.CheckpointItem> unknownItems = new ArrayList<>();
        private Checkpoint checkpoint;

        /**
         * @return whether the record belongs to the checkpoint
         */
        public boolean add(JournalRecord record)
        {
            if (record instanceof JournalRecord.CheckpointBegin)
            {
                begin = (JournalRecord.CheckpointBegin) record;
                return true;
            }
            if (record instanceof JournalRecord.CheckpointEnd)
            {
                TruncateMarker head = begin.truncate();
                TruncateMarker truncate = head == null
                                          ? null
                                          : new TruncateMarker(head.step(), head.truncatedAt(), truncated);
                checkpoint = new Checkpoint(begin.time(), begin.nextGenerationId(), begin.nextShardId(), generations,
                                            shards, begin.lowWaterMark(), endedEpochs, known, pending, truncate,
                                            begin.settings(), openTransactions, unknownItems);
                return true;
            }
            if (!(record instanceof JournalRecord.CheckpointItem))
                return false;
            JournalRecord.CheckpointItem item = (JournalRecord.CheckpointItem) record;
            JournalRecord.CheckpointItem.Kind kind = item.kind().known();
            if (kind == null)
            {
                unknownItems.add(item);
                return true;
            }
            switch (kind)
            {
                case GENERATION:
                    generations.add((Generation) item.value());
                    break;
                case SHARD:
                    shards.add((Shard) item.value());
                    break;
                case ENDED_EPOCH:
                    endedEpochs.add((Long) item.value());
                    break;
                case KNOWN:
                    known.add((KnownSSTable) item.value());
                    break;
                case PENDING:
                    pending.add((CheckpointEntry) item.value());
                    break;
                case TRUNCATED:
                    TruncatedSSTables sstables = (TruncatedSSTables) item.value();
                    int last = truncated.size() - 1;
                    if (last >= 0 && truncated.get(last).dataDirectory().equals(sstables.dataDirectory()))
                        truncated.set(last, truncated.get(last).join(sstables));
                    else
                        truncated.add(sstables);
                    break;
                case OPEN_TRANSACTION:
                    openTransactions.add((OpenTransaction) item.value());
                    break;
                default:
                    throw new AssertionError(kind);
            }
            return true;
        }

        /**
         * @return the checkpoint once its end was added, else {@code null}
         */
        @Nullable
        public Checkpoint checkpoint()
        {
            return checkpoint;
        }
    }
}
