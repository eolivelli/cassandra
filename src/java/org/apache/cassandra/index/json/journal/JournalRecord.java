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

import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;

/**
 * A record of the journal: the change of the state that it describes, without its frame ({@link JournalEntry}). Each
 * type has a code in the frame, which never changes; a later minor format adds types with new codes.
 * <p>
 * A checkpoint is written as several frames: its first record ({@link CheckpointBegin}), frames of data that carry
 * its items, and its last record ({@link CheckpointEnd}). A reader passes on the begin, each item as a
 * {@link CheckpointItem}, and the end; the checkpoint holds only once its end is passed on.
 */
public abstract class JournalRecord extends JournalValue
{
    public enum Type implements Coded
    {
        CHECKPOINT(1), CHECKPOINT_DATA(2), CHECKPOINT_END(3), GENERATION(4), SHARDS(5), SHARD_FAILED(6),
        SHARD_REOPENED(7), FLUSH(8), ADD(9), REPLACE(10), DROP(11), ABORT(12), BUILT(13), PENDING(14), CONFIRMED(15),
        RETIRED(16), TRUNCATE(17), SETTINGS(18);

        private static final Type[] BY_CODE = new Type[19];

        static
        {
            for (Type type : values())
                BY_CODE[type.code] = type;
        }

        private final int code;

        Type(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }

        /**
         * @return {@code null} for a code of a type unknown to this release
         */
        @Nullable
        static Type of(int code)
        {
            return code >= 0 && code < BY_CODE.length ? BY_CODE[code] : null;
        }
    }

    /** What a {@code built} record ends. */
    public enum BuiltKind implements Coded
    {
        SOURCE_SCAN(0), RANGE_BUILD(1);

        private final int code;

        BuiltKind(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    /** What a {@code retired} record retires. */
    public enum RetiredKind implements Coded
    {
        EPOCH(0), BOOTS(1);

        private final int code;

        RetiredKind(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    private JournalRecord()
    {
    }

    /**
     * @return {@code null} for a record of a type unknown to this release
     */
    @Nullable
    public abstract Type type();

    /**
     * @return the code of the type of the record in its frame
     */
    public int code()
    {
        return type().code();
    }

    /**
     * The first record of a checkpoint and of every file: the parts of the state that are not lists. The sequence of
     * its frame is that of the last record that the checkpoint includes, or a sequence of its own. The boot counter of
     * the state is that of the header.
     */
    public static final class CheckpointBegin extends JournalRecord
    {
        private final long time;
        private final long nextGenerationId;
        private final long nextShardId;
        private final long lowWaterMark;
        @Nullable
        private final TruncateMarker truncate;
        private final Settings settings;

        /**
         * @param time the newest wall clock of any record, in milliseconds
         * @param lowWaterMark every epoch up to it has ended
         * @param truncate {@code null} when no truncate is under way; its sstables are in items, not here
         * @param settings the switches, the overrides and the format written
         */
        public CheckpointBegin(long time,
                               long nextGenerationId,
                               long nextShardId,
                               long lowWaterMark,
                               @Nullable TruncateMarker truncate,
                               Settings settings)
        {
            if (truncate != null && !truncate.sstables().isEmpty())
                throw new IllegalArgumentException("The sstables of a truncate are items of the checkpoint");
            this.time = time;
            this.nextGenerationId = Ids.check(nextGenerationId);
            this.nextShardId = Ids.check(nextShardId);
            this.lowWaterMark = Ids.check(lowWaterMark);
            this.truncate = truncate;
            this.settings = Objects.requireNonNull(settings);
        }

        @Override
        public Type type()
        {
            return Type.CHECKPOINT;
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

        public long lowWaterMark()
        {
            return lowWaterMark;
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

        @Override
        Object[] fields()
        {
            return new Object[]{ "time", time, "nextGenerationId", nextGenerationId, "nextShardId", nextShardId,
                                 "lowWaterMark", lowWaterMark, "truncate", truncate, "settings", settings };
        }
    }

    /**
     * An item of the lists of a checkpoint. Its frames are those of the data of the checkpoint, which carry the items
     * one after the other, an item possibly over several frames.
     */
    public static final class CheckpointItem extends JournalRecord
    {
        /** The lists of the state; a later minor format adds kinds. */
        public enum Kind implements Coded
        {
            GENERATION(1), SHARD(2), ENDED_EPOCH(3), KNOWN(4), PENDING(5), TRUNCATED(6), OPEN_TRANSACTION(7);

            private final int code;

            Kind(int code)
            {
                this.code = code;
            }

            @Override
            public int code()
            {
                return code;
            }
        }

        private final CodedValue<Kind> kind;
        @Nullable
        private final Object value;
        @Nullable
        private final byte[] unknown;

        private CheckpointItem(CodedValue<Kind> kind, @Nullable Object value, @Nullable byte[] unknown)
        {
            this.kind = kind;
            this.value = value;
            this.unknown = unknown;
        }

        public static CheckpointItem of(Generation generation)
        {
            return new CheckpointItem(CodedValue.of(Kind.GENERATION), generation, null);
        }

        public static CheckpointItem of(Shard shard)
        {
            return new CheckpointItem(CodedValue.of(Kind.SHARD), shard, null);
        }

        public static CheckpointItem endedEpoch(long epoch)
        {
            return new CheckpointItem(CodedValue.of(Kind.ENDED_EPOCH), Ids.check(epoch), null);
        }

        public static CheckpointItem of(KnownSSTable known)
        {
            return new CheckpointItem(CodedValue.of(Kind.KNOWN), known, null);
        }

        public static CheckpointItem of(CheckpointEntry entry)
        {
            return new CheckpointItem(CodedValue.of(Kind.PENDING), entry, null);
        }

        public static CheckpointItem of(TruncatedSSTables truncated)
        {
            return new CheckpointItem(CodedValue.of(Kind.TRUNCATED), truncated, null);
        }

        public static CheckpointItem of(OpenTransaction transaction)
        {
            return new CheckpointItem(CodedValue.of(Kind.OPEN_TRANSACTION), transaction, null);
        }

        /**
         * @param kind a code that this release does not know
         * @param bytes copied
         */
        public static CheckpointItem unknown(int kind, ByteBuffer bytes)
        {
            CodedValue<Kind> coded = CodedValue.of(Kind.class, kind);
            if (coded.known() != null)
                throw new IllegalArgumentException("A kind of item that this release knows: " + kind);
            return new CheckpointItem(coded, null, ByteBufferUtil.getArray(bytes));
        }

        @Override
        public Type type()
        {
            return Type.CHECKPOINT_DATA;
        }

        public CodedValue<Kind> kind()
        {
            return kind;
        }

        /**
         * @return a {@link Generation}, a {@link Shard}, a {@link Long} ended epoch, a {@link KnownSSTable}, a
         * {@link CheckpointEntry}, {@link TruncatedSSTables} or an {@link OpenTransaction} by kind; {@code null} for a
         * kind that this release does not know
         */
        @Nullable
        public Object value()
        {
            return value;
        }

        /**
         * @return the bytes of an item of a kind that this release does not know, else {@code null}
         */
        @Nullable
        public ByteBuffer unknownBytes()
        {
            return unknown == null ? null : ByteBuffer.wrap(unknown).asReadOnlyBuffer();
        }

        @Nullable
        byte[] unknownArray()
        {
            return unknown;
        }

        @Override
        Object[] fields()
        {
            String bytes = unknown == null ? null : ByteBufferUtil.bytesToHex(ByteBuffer.wrap(unknown));
            return new Object[]{ "kind", kind, "value", value, "unknown", bytes };
        }
    }

    /**
     * The last record of a checkpoint: what its data holds, which the reader checks.
     */
    public static final class CheckpointEnd extends JournalRecord
    {
        private final long items;
        private final long bytes;
        private final int checksum;

        /**
         * @param items the number of items
         * @param bytes the number of bytes of the data
         * @param checksum the CRC32C of the data
         */
        public CheckpointEnd(long items, long bytes, int checksum)
        {
            this.items = Ids.check(items);
            this.bytes = Ids.check(bytes);
            this.checksum = checksum;
        }

        @Override
        public Type type()
        {
            return Type.CHECKPOINT_END;
        }

        public long items()
        {
            return items;
        }

        public long bytes()
        {
            return bytes;
        }

        public int checksum()
        {
            return checksum;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "items", items, "bytes", bytes, "checksum", checksum };
        }
    }

    /**
     * A generation created or switched, with all that the state holds of it, or removed.
     */
    public static final class GenerationChange extends JournalRecord
    {
        private final long id;
        @Nullable
        private final Generation generation;

        /**
         * @param generation {@code null} when the generation is removed
         */
        public GenerationChange(long id, @Nullable Generation generation)
        {
            if (generation != null && generation.id() != id)
                throw new IllegalArgumentException("Generation " + generation.id() + " in the change of " + id);
            this.id = Ids.check(id);
            this.generation = generation;
        }

        @Override
        public Type type()
        {
            return Type.GENERATION;
        }

        public long id()
        {
            return id;
        }

        @Nullable
        public Generation generation()
        {
            return generation;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "id", id, "generation", generation };
        }
    }

    /**
     * Shards created, split, merged, relocated or switched at the end of a rebuild.
     */
    public static final class Shards extends JournalRecord
    {
        private final List<Long> removed;
        private final List<Shard> added;
        @Nullable
        private final Long generationSwitched;
        private final List<PendingEntry> entries;
        @Nullable
        private final Target moved;

        /**
         * @param added all that the state holds of each shard added, its attempts included
         * @param generationSwitched the generation that serves from this record on, {@code null} for none
         * @param entries the pending entries added
         * @param moved at the end of a rebuild, the target whose entries move to the generation; else {@code null}
         */
        public Shards(List<Long> removed,
                      List<Shard> added,
                      @Nullable Long generationSwitched,
                      List<PendingEntry> entries,
                      @Nullable Target moved)
        {
            this.removed = checkIds(removed);
            this.added = Ids.list(added);
            this.generationSwitched = generationSwitched == null ? null : Ids.check(generationSwitched);
            this.entries = Ids.list(entries);
            this.moved = moved;
        }

        @Override
        public Type type()
        {
            return Type.SHARDS;
        }

        public List<Long> removed()
        {
            return removed;
        }

        public List<Shard> added()
        {
            return added;
        }

        @Nullable
        public Long generationSwitched()
        {
            return generationSwitched;
        }

        public List<PendingEntry> entries()
        {
            return entries;
        }

        @Nullable
        public Target moved()
        {
            return moved;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "removed", removed, "added", added, "generationSwitched", generationSwitched,
                                 "entries", entries, "moved", moved };
        }
    }

    /**
     * A shard failed.
     */
    public static final class ShardFailed extends JournalRecord
    {
        private final long shard;
        private final String reason;
        private final boolean isCorrupt;
        private final int attempts;

        /**
         * @param reason cut to {@link Ids#MAX_REASON_BYTES} in UTF-8
         * @param isCorrupt whether the files of the shard are corrupt
         * @param attempts the count after this failure
         */
        public ShardFailed(long shard,
                           String reason,
                           boolean isCorrupt,
                           int attempts)
        {
            this.shard = Ids.check(shard);
            this.reason = Ids.reason(reason);
            this.isCorrupt = isCorrupt;
            this.attempts = Ids.check(attempts);
        }

        @Override
        public Type type()
        {
            return Type.SHARD_FAILED;
        }

        public long shard()
        {
            return shard;
        }

        public String reason()
        {
            return reason;
        }

        public boolean isCorrupt()
        {
            return isCorrupt;
        }

        public int attempts()
        {
            return attempts;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "shard", shard, "reason", reason, "isCorrupt", isCorrupt, "attempts", attempts };
        }
    }

    /**
     * A failed shard serves again from its last commit; it keeps its attempts.
     */
    public static final class ShardReopened extends JournalRecord
    {
        private final long shard;

        public ShardReopened(long shard)
        {
            this.shard = Ids.check(shard);
        }

        @Override
        public Type type()
        {
            return Type.SHARD_REOPENED;
        }

        public long shard()
        {
            return shard;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "shard", shard };
        }
    }

    /**
     * The record of a transaction: a {@code flush}, an {@code add}, a {@code replace} or a {@code drop}. One whose
     * payload would pass {@link JournalFormat#MAX_PART_BYTES} is written as several parts ({@link TransactionParts}),
     * records of the same type and transaction one after the other, numbered from 0, each with a part of its lists;
     * every part but the last says that more follow. A transaction of one record is its part 0, with no more to follow.
     * A reader passes on the whole transaction once it has read its last part.
     */
    public abstract static class TransactionRecord extends JournalRecord
    {
        /** The highest part number, which keeps the field that holds it below 2^31. */
        static final int MAX_PART = (1 << 30) - 1;

        private final TimeUUID transaction;
        private final int part;
        private final boolean hasMore;

        private TransactionRecord(TimeUUID transaction, int part, boolean hasMore)
        {
            if (part < 0 || part > MAX_PART)
                throw new IllegalArgumentException("A part number out of range: " + part);
            this.transaction = Objects.requireNonNull(transaction);
            this.part = part;
            this.hasMore = hasMore;
        }

        public TimeUUID transaction()
        {
            return transaction;
        }

        /**
         * @return the number of this part, 0 for the first one and for a transaction of one record
         */
        public int part()
        {
            return part;
        }

        /**
         * @return whether more parts of the transaction follow this one
         */
        public boolean hasMore()
        {
            return hasMore;
        }

        /**
         * @return whether this record is the whole transaction, not a part of it
         */
        public boolean isWhole()
        {
            return part == 0 && !hasMore;
        }

        /**
         * @return whether this part holds no element of the lists of the transaction
         */
        abstract boolean isEmpty();
    }

    /**
     * The flush of an epoch, before its transaction commits.
     */
    public static final class Flush extends TransactionRecord
    {
        private final long epoch;
        private final List<KnownSSTable> sstables;
        private final List<Gap> gaps;

        /**
         * @param sstables possibly none
         * @param gaps the token ranges with a gap for the epoch, target by target
         */
        public Flush(TimeUUID transaction,
                     long epoch,
                     List<KnownSSTable> sstables,
                     List<Gap> gaps)
        {
            this(transaction, 0, false, epoch, sstables, gaps);
        }

        /**
         * @param part the number of the part, from 0
         * @param hasMore whether more parts of the transaction follow this one
         */
        Flush(TimeUUID transaction,
              int part,
              boolean hasMore,
              long epoch,
              List<KnownSSTable> sstables,
              List<Gap> gaps)
        {
            super(transaction, part, hasMore);
            this.epoch = Ids.check(epoch);
            this.sstables = Ids.list(sstables);
            this.gaps = Ids.list(gaps);
            Set<Target> targets = new HashSet<>();
            for (Gap gap : this.gaps)
            {
                if (!targets.add(gap.target()))
                    throw new IllegalArgumentException("Two gaps of " + gap.target());
            }
        }

        @Override
        boolean isEmpty()
        {
            return sstables.isEmpty() && gaps.isEmpty();
        }

        @Override
        public Type type()
        {
            return Type.FLUSH;
        }

        public long epoch()
        {
            return epoch;
        }

        public List<KnownSSTable> sstables()
        {
            return sstables;
        }

        public List<Gap> gaps()
        {
            return gaps;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "transaction", transaction(), "part", part(), "hasMore", hasMore(), "epoch", epoch,
                                 "sstables", sstables, "gaps", gaps };
        }
    }

    /**
     * Sstables of a stream or an import, before they become live.
     */
    public static final class Add extends TransactionRecord
    {
        private final CodedValue<PendingEntry.Cause> cause;
        private final List<AddedSSTable> sstables;
        private final List<Range<Token>> notIndexed;

        /**
         * @param transaction a new one for an import, which has no transaction
         * @param notIndexed the ranges where all that is pending for the cause, these sstables included, becomes
         * reported as not indexed
         */
        public Add(TimeUUID transaction,
                   CodedValue<PendingEntry.Cause> cause,
                   List<AddedSSTable> sstables,
                   List<Range<Token>> notIndexed)
        {
            this(transaction, 0, false, cause, sstables, notIndexed);
        }

        /**
         * @param part the number of the part, from 0
         * @param hasMore whether more parts of the transaction follow this one
         */
        Add(TimeUUID transaction,
            int part,
            boolean hasMore,
            CodedValue<PendingEntry.Cause> cause,
            List<AddedSSTable> sstables,
            List<Range<Token>> notIndexed)
        {
            super(transaction, part, hasMore);
            this.cause = Objects.requireNonNull(cause);
            this.sstables = Ids.list(sstables);
            this.notIndexed = Ids.list(notIndexed);
            Set<SSTableId> ids = new HashSet<>();
            for (AddedSSTable added : this.sstables)
            {
                if (!ids.add(added.sstable().id()))
                    throw new IllegalArgumentException("Two added sstables of id " + added.sstable().id());
            }
        }

        @Override
        boolean isEmpty()
        {
            return sstables.isEmpty() && notIndexed.isEmpty();
        }

        @Override
        public Type type()
        {
            return Type.ADD;
        }

        public CodedValue<PendingEntry.Cause> cause()
        {
            return cause;
        }

        public List<AddedSSTable> sstables()
        {
            return sstables;
        }

        public List<Range<Token>> notIndexed()
        {
            return notIndexed;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "transaction", transaction(), "part", part(), "hasMore", hasMore(), "cause", cause,
                                 "sstables", sstables, "notIndexed", notIndexed };
        }
    }

    /**
     * A compaction or another rewrite, before its transaction commits.
     */
    public static final class Replace extends TransactionRecord
    {
        private final List<SSTableId> inputs;
        private final List<KnownSSTable> outputs;

        /**
         * @param outputs possibly none
         */
        public Replace(TimeUUID transaction,
                       List<SSTableId> inputs,
                       List<KnownSSTable> outputs)
        {
            this(transaction, 0, false, inputs, outputs);
        }

        /**
         * @param part the number of the part, from 0
         * @param hasMore whether more parts of the transaction follow this one
         */
        Replace(TimeUUID transaction,
                int part,
                boolean hasMore,
                List<SSTableId> inputs,
                List<KnownSSTable> outputs)
        {
            super(transaction, part, hasMore);
            this.inputs = Ids.list(inputs);
            this.outputs = Ids.list(outputs);
        }

        @Override
        boolean isEmpty()
        {
            return inputs.isEmpty() && outputs.isEmpty();
        }

        @Override
        public Type type()
        {
            return Type.REPLACE;
        }

        public List<SSTableId> inputs()
        {
            return inputs;
        }

        public List<KnownSSTable> outputs()
        {
            return outputs;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "transaction", transaction(), "part", part(), "hasMore", hasMore(), "inputs", inputs,
                                 "outputs", outputs };
        }
    }

    /**
     * Sstables dropped without a rewrite.
     */
    public static final class Drop extends TransactionRecord
    {
        private final List<SSTableId> ids;
        private final List<PendingEntry> entries;

        /**
         * @param entries the pending entries added
         */
        public Drop(TimeUUID transaction,
                    List<SSTableId> ids,
                    List<PendingEntry> entries)
        {
            this(transaction, 0, false, ids, entries);
        }

        /**
         * @param part the number of the part, from 0
         * @param hasMore whether more parts of the transaction follow this one
         */
        Drop(TimeUUID transaction,
             int part,
             boolean hasMore,
             List<SSTableId> ids,
             List<PendingEntry> entries)
        {
            super(transaction, part, hasMore);
            this.ids = Ids.list(ids);
            this.entries = Ids.list(entries);
        }

        @Override
        boolean isEmpty()
        {
            return ids.isEmpty() && entries.isEmpty();
        }

        @Override
        public Type type()
        {
            return Type.DROP;
        }

        public List<SSTableId> ids()
        {
            return ids;
        }

        public List<PendingEntry> entries()
        {
            return entries;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "transaction", transaction(), "part", part(), "hasMore", hasMore(), "ids", ids,
                                 "entries", entries };
        }
    }

    /**
     * A transaction failed after its record.
     */
    public static final class Abort extends JournalRecord
    {
        private final TimeUUID transaction;

        public Abort(TimeUUID transaction)
        {
            this.transaction = Objects.requireNonNull(transaction);
        }

        @Override
        public Type type()
        {
            return Type.ABORT;
        }

        public TimeUUID transaction()
        {
            return transaction;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "transaction", transaction };
        }
    }

    /**
     * A window has ended and its shards have committed.
     */
    public static final class Built extends JournalRecord
    {
        private final CodedValue<BuiltKind> kind;
        private final Target target;
        private final List<Range<Token>> ranges;
        private final List<SSTableId> read;
        private final long startSequence;

        /**
         * @param ranges the token ranges built, without the slices that failed
         * @param read the ids of the sstables read that have an entry for the target
         * @param startSequence the start sequence of the window
         */
        public Built(CodedValue<BuiltKind> kind,
                     Target target,
                     List<Range<Token>> ranges,
                     List<SSTableId> read,
                     long startSequence)
        {
            this.kind = Objects.requireNonNull(kind);
            this.target = Objects.requireNonNull(target);
            this.ranges = Ids.list(ranges);
            this.read = Ids.list(read);
            this.startSequence = Ids.check(startSequence);
        }

        @Override
        public Type type()
        {
            return Type.BUILT;
        }

        public CodedValue<BuiltKind> kind()
        {
            return kind;
        }

        public Target target()
        {
            return target;
        }

        public List<Range<Token>> ranges()
        {
            return ranges;
        }

        public List<SSTableId> read()
        {
            return read;
        }

        public long startSequence()
        {
            return startSequence;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "kind", kind, "target", target, "ranges", ranges, "read", read,
                                 "startSequence", startSequence };
        }
    }

    /**
     * Entries added, each with the sources it replaces; or, for a cleanup, the token ranges that are kept.
     */
    public static final class Pending extends JournalRecord
    {
        private final List<ReplacingEntry> entries;
        @Nullable
        private final List<Range<Token>> kept;

        /**
         * @param kept for a cleanup, the token ranges kept; else {@code null}
         */
        public Pending(List<ReplacingEntry> entries, @Nullable List<Range<Token>> kept)
        {
            this.entries = Ids.list(entries);
            this.kept = kept == null ? null : Ids.list(kept);
        }

        @Override
        public Type type()
        {
            return Type.PENDING;
        }

        public List<ReplacingEntry> entries()
        {
            return entries;
        }

        @Nullable
        public List<Range<Token>> kept()
        {
            return kept;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "entries", entries, "kept", kept };
        }
    }

    /**
     * The flush transaction of the epoch has committed and its sstables are live.
     */
    public static final class Confirmed extends JournalRecord
    {
        private final long epoch;

        public Confirmed(long epoch)
        {
            this.epoch = Ids.check(epoch);
        }

        @Override
        public Type type()
        {
            return Type.CONFIRMED;
        }

        public long epoch()
        {
            return epoch;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "epoch", epoch };
        }
    }

    /**
     * An epoch that nothing will confirm, or every boot up to one.
     */
    public static final class Retired extends JournalRecord
    {
        private final CodedValue<RetiredKind> kind;
        private final long value;

        /**
         * @param value an epoch, or the last boot counter retired
         */
        public Retired(CodedValue<RetiredKind> kind, long value)
        {
            this.kind = Objects.requireNonNull(kind);
            this.value = Ids.check(value);
        }

        @Override
        public Type type()
        {
            return Type.RETIRED;
        }

        public CodedValue<RetiredKind> kind()
        {
            return kind;
        }

        public long value()
        {
            return value;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "kind", kind, "value", value };
        }
    }

    /**
     * A step of a truncate.
     */
    public static final class Truncate extends JournalRecord
    {
        private final TruncateMarker.Step step;
        private final long truncatedAt;
        private final List<TruncatedSSTables> sstables;
        private final List<PendingEntry> entries;
        private final List<Long> removed;
        private final List<Shard> added;
        private final List<Long> retired;

        /**
         * @param truncatedAt the time of the truncation, in milliseconds
         * @param sstables the live sstables that the truncate drops, by data directory
         * @param entries the pending entries added
         * @param removed the shards removed
         * @param added the shards added, as in {@link Shards}
         * @param retired the epochs retired
         */
        public Truncate(TruncateMarker.Step step,
                        long truncatedAt,
                        List<TruncatedSSTables> sstables,
                        List<PendingEntry> entries,
                        List<Long> removed,
                        List<Shard> added,
                        List<Long> retired)
        {
            this.step = Objects.requireNonNull(step);
            this.truncatedAt = truncatedAt;
            this.sstables = Ids.list(sstables);
            this.entries = Ids.list(entries);
            this.removed = checkIds(removed);
            this.added = Ids.list(added);
            this.retired = checkIds(retired);
        }

        @Override
        public Type type()
        {
            return Type.TRUNCATE;
        }

        public TruncateMarker.Step step()
        {
            return step;
        }

        public long truncatedAt()
        {
            return truncatedAt;
        }

        public List<TruncatedSSTables> sstables()
        {
            return sstables;
        }

        public List<PendingEntry> entries()
        {
            return entries;
        }

        public List<Long> removed()
        {
            return removed;
        }

        public List<Shard> added()
        {
            return added;
        }

        public List<Long> retired()
        {
            return retired;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "step", step, "truncatedAt", truncatedAt, "sstables", sstables, "entries", entries,
                                 "removed", removed, "added", added, "retired", retired };
        }
    }

    /**
     * The switches, overrides and format of the table after an operator's command.
     */
    public static final class SettingsChange extends JournalRecord
    {
        private final Settings settings;

        public SettingsChange(Settings settings)
        {
            this.settings = Objects.requireNonNull(settings);
        }

        @Override
        public Type type()
        {
            return Type.SETTINGS;
        }

        public Settings settings()
        {
            return settings;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "settings", settings };
        }
    }

    /**
     * A record of a type that this release does not know, written by a later minor format. A reader skips it; a
     * checkpoint that holds it as an open transaction writes its bytes again.
     */
    public static final class Unknown extends JournalRecord
    {
        private final int code;
        private final byte[] payload;

        /**
         * @param payload copied
         */
        public Unknown(int code, ByteBuffer payload)
        {
            if (code < 0 || code > 0xFF || Type.of(code) != null)
                throw new IllegalArgumentException("Not the code of an unknown type: " + code);
            this.code = code;
            this.payload = ByteBufferUtil.getArray(payload);
        }

        @Override
        @Nullable
        public Type type()
        {
            return null;
        }

        @Override
        public int code()
        {
            return code;
        }

        public ByteBuffer payload()
        {
            return ByteBuffer.wrap(payload).asReadOnlyBuffer();
        }

        byte[] bytes()
        {
            return payload;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "code", code, "payload", ByteBufferUtil.bytesToHex(ByteBuffer.wrap(payload)) };
        }
    }

    private static List<Long> checkIds(List<Long> ids)
    {
        for (long id : ids)
            Ids.check(id);
        return Ids.list(ids);
    }
}
