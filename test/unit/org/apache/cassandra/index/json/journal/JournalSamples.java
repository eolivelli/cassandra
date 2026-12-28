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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import de.huxhorn.sulky.ulid.ULID;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.ULIDBasedSSTableId;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.TimeUUID;

/**
 * Records for the tests of the journal: fixed ones with the boundary values of every field, and random ones.
 */
final class JournalSamples
{
    static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    static final String NONCE = "00112233445566778899aabbccddeeff";
    static final long SALT = 0x5a17_5a17_5a17_5a17L;
    static final TableId TABLE = TableId.fromUUID(new UUID(0x0123456789abcdefL, 0xfedcba9876543210L));
    static final TimeUUID TRANSACTION = TimeUUID.fromBytes(0x0123456789ab1defL, 0x8123456789abcdefL);
    static final SSTableId SEQUENCE_ID = new SequenceBasedSSTableId(7);
    static final SSTableId MAX_SEQUENCE_ID = new SequenceBasedSSTableId(Integer.MAX_VALUE);
    static final SSTableId UUID_ID = new UUIDBasedSSTableId(TimeUUID.fromBytes(0x1111111111111111L, 0x2222222222222222L));
    static final SSTableId ULID_ID = new ULIDBasedSSTableId(new ULID.Value(0x0000018b2f5e3a40L, 0x1234567890abcdefL));

    private JournalSamples()
    {
    }

    static Token token(long value)
    {
        return new Murmur3Partitioner.LongToken(value);
    }

    static Range<Token> range(long left, long right)
    {
        return new Range<>(token(left), token(right));
    }

    static JournalHeader header(int major, int minor, long checkpointSequence)
    {
        return new JournalHeader(new FormatVersion(major, minor), TABLE, NONCE, "a1b2c3d4e5f60718293a4b5c6d7e8f90", 3, 42,
                                 checkpointSequence, SALT);
    }

    static <E extends Enum<E> & Coded> CodedValue<E> c(E value)
    {
        return CodedValue.of(value);
    }

    /**
     * @return a checkpoint with the boundary values of every field, and items of every kind
     */
    static Checkpoint checkpoint()
    {
        Settings settings = new Settings(true, false, true, Map.of("", "", "max_\u00e9", "\u20ac"), new FormatVersion(1, 65535));
        return new Checkpoint(Long.MIN_VALUE, 0, Long.MAX_VALUE,
                              List.of(generation(Long.MAX_VALUE, Generation.State.BUILDING), generation(0, Generation.State.SERVING)),
                              List.of(failedShard(), servingShard()),
                              Long.MAX_VALUE,
                              List.of(0L, Long.MAX_VALUE),
                              List.of(known(), digested()),
                              List.of(new CheckpointEntry(sourced(), List.of(Long.MAX_VALUE)),
                                      new CheckpointEntry(ranged(), List.of(0L, 1L))),
                              new TruncateMarker(TruncateMarker.Step.APPLIED, Long.MIN_VALUE,
                                                 List.of(new TruncatedSSTables("/data/\u20ac", List.of(SEQUENCE_ID, UUID_ID)),
                                                         new TruncatedSSTables("", List.of(ULID_ID)))),
                              settings,
                              List.of(new OpenTransaction(Long.MAX_VALUE, flush()),
                                      new OpenTransaction(0, new JournalRecord.Unknown(255, ByteBuffer.wrap(new byte[]{ 1, 2, 3 })))),
                              List.of(JournalRecord.CheckpointItem.unknown(0, ByteBuffer.wrap(new byte[]{ 9 })),
                                      JournalRecord.CheckpointItem.unknown(Integer.MAX_VALUE, ByteBuffer.allocate(0))));
    }

    static Checkpoint emptiestCheckpoint()
    {
        return new Checkpoint(0, 0, 0, List.of(), List.of(), 0, List.of(), List.of(), List.of(), null,
                              new Settings(false, false, false, Map.of(), FormatVersion.V1_0), List.of(), List.of());
    }

    private static KnownSSTable known()
    {
        return new KnownSSTable(SEQUENCE_ID, 0, c(KnownSSTable.CheckKind.STATISTICS), "", token(Long.MIN_VALUE), token(Long.MAX_VALUE));
    }

    private static KnownSSTable digested()
    {
        return new KnownSSTable(ULID_ID, Long.MAX_VALUE, c(KnownSSTable.CheckKind.DIGEST_CRC64NVME),
                                "00".repeat(KnownSSTable.MAX_CHECK_BYTES - 1) + "ff", token(-1), token(1));
    }

    private static PendingEntry sourced()
    {
        return new PendingEntry(Target.generation(0), List.of(range(Long.MIN_VALUE, Long.MIN_VALUE)), UUID_ID, null,
                                c(PendingEntry.Cause.IMPORT), c(PendingEntry.Report.NOT_INDEXED), Long.MIN_VALUE);
    }

    private static PendingEntry ranged()
    {
        return new PendingEntry(Target.shard(Long.MAX_VALUE), List.of(range(-5, 5), range(10, -10)), null,
                                c(PendingEntry.Mode.CHECKED), c(PendingEntry.Cause.RECONCILE), c(PendingEntry.Report.INCOMPLETE),
                                Long.MAX_VALUE);
    }

    private static Shard failedShard()
    {
        return new Shard(Long.MAX_VALUE, 0, range(Long.MIN_VALUE, Long.MIN_VALUE), "/data\u00e9/\u20ac", Integer.MAX_VALUE,
                         "10.3.2", c(Shard.State.FAILED), List.of(0L, Long.MAX_VALUE), "", true, Integer.MAX_VALUE);
    }

    private static Shard servingShard()
    {
        return new Shard(0, Long.MAX_VALUE, range(0, 100), "", 0, "", c(Shard.State.SERVING), List.of(), null, false, 0);
    }

    /**
     * @return one record of every type that is not part of a checkpoint, in the order of their codes, with the boundary
     * values of their fields
     */
    static List<JournalRecord> everyType()
    {
        Target generation = Target.generation(0);
        Target shard = Target.shard(Long.MAX_VALUE);
        Settings settings = new Settings(true, false, true, Map.of("", "", "max_\u00e9", "\u20ac"), new FormatVersion(1, 65535));
        List<JournalRecord> records = new ArrayList<>();
        records.add(new JournalRecord.GenerationChange(Long.MAX_VALUE, generation(Long.MAX_VALUE, Generation.State.BUILDING)));
        records.add(new JournalRecord.Shards(List.of(0L, Long.MAX_VALUE), List.of(failedShard(), servingShard()), Long.MAX_VALUE,
                                             List.of(sourced(), ranged()), shard));
        records.add(new JournalRecord.ShardFailed(Long.MAX_VALUE, "\u20ac reason", true, Integer.MAX_VALUE));
        records.add(new JournalRecord.ShardReopened(0));
        records.add(flush());
        records.add(new JournalRecord.Add(TRANSACTION, c(PendingEntry.Cause.BOOTSTRAP),
                                          List.of(new AddedSSTable(known(), List.of(range(1, 2)), c(PendingEntry.Report.INCOMPLETE))),
                                          List.of(range(1, 2))));
        records.add(new JournalRecord.Replace(TRANSACTION, List.of(SEQUENCE_ID, UUID_ID), List.of()));
        records.add(new JournalRecord.Drop(TRANSACTION, List.of(ULID_ID, MAX_SEQUENCE_ID), List.of(ranged())));
        records.add(new JournalRecord.Abort(TRANSACTION));
        records.add(new JournalRecord.Built(c(JournalRecord.BuiltKind.RANGE_BUILD), generation, List.of(range(3, 4)),
                                            List.of(SEQUENCE_ID), Long.MAX_VALUE));
        records.add(new JournalRecord.Pending(List.of(new ReplacingEntry(ranged(), List.of(UUID_ID, SEQUENCE_ID))),
                                              List.of(range(Long.MIN_VALUE, 0))));
        records.add(new JournalRecord.Confirmed(Long.MAX_VALUE));
        records.add(new JournalRecord.Retired(c(JournalRecord.RetiredKind.BOOTS), JournalHeader.MAX_BOOT_COUNTER));
        records.add(new JournalRecord.Truncate(TruncateMarker.Step.CLEARED, Long.MAX_VALUE,
                                               List.of(new TruncatedSSTables("/d", List.of(SEQUENCE_ID))),
                                               List.of(sourced()), List.of(1L), List.of(servingShard()), List.of(Long.MAX_VALUE)));
        records.add(new JournalRecord.SettingsChange(settings));
        return records;
    }

    /**
     * @return records of every type that is not part of a checkpoint with their fields empty or absent where they can be
     */
    static List<JournalRecord> emptiest()
    {
        Settings settings = new Settings(false, false, false, Map.of(), FormatVersion.V1_0);
        List<JournalRecord> records = new ArrayList<>();
        records.add(new JournalRecord.GenerationChange(0, null));
        records.add(new JournalRecord.Shards(List.of(), List.of(), null, List.of(), null));
        records.add(new JournalRecord.ShardFailed(0, "", false, 0));
        records.add(new JournalRecord.ShardReopened(0));
        records.add(new JournalRecord.Flush(TRANSACTION, 0, List.of(), List.of()));
        records.add(new JournalRecord.Add(TRANSACTION, c(PendingEntry.Cause.FIRST_BUILD), List.of(), List.of()));
        records.add(new JournalRecord.Replace(TRANSACTION, List.of(), List.of()));
        records.add(new JournalRecord.Drop(TRANSACTION, List.of(), List.of()));
        records.add(new JournalRecord.Abort(TRANSACTION));
        records.add(new JournalRecord.Built(c(JournalRecord.BuiltKind.SOURCE_SCAN), Target.generation(0), List.of(), List.of(), 0));
        records.add(new JournalRecord.Pending(List.of(), null));
        records.add(new JournalRecord.Confirmed(0));
        records.add(new JournalRecord.Retired(c(JournalRecord.RetiredKind.EPOCH), 0));
        records.add(new JournalRecord.Truncate(TruncateMarker.Step.STARTED, 0, List.of(), List.of(), List.of(), List.of(), List.of()));
        records.add(new JournalRecord.SettingsChange(settings));
        return records;
    }

    private static JournalRecord.Flush flush()
    {
        KnownSSTable known = new KnownSSTable(UUID_ID, 1 << 20, c(KnownSSTable.CheckKind.DIGEST_CRC32), "0badf00d", token(-7), token(7));
        return new JournalRecord.Flush(TRANSACTION, Long.MAX_VALUE, List.of(known),
                                       List.of(new Gap(Target.generation(1), List.of(range(0, 1))),
                                               new Gap(Target.shard(2), List.of())));
    }

    private static Generation generation(long id, Generation.State state)
    {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("target", "doc");
        options.put("nonce", NONCE);
        IndexDefinition document = new IndexDefinition("doc_idx", NONCE, options);
        IndexDefinition path = new IndexDefinition("\u20ac", "ffffffffffffffffffffffffffffffff", Map.of());
        return new Generation(id, state, document, List.of(path), Map.of("standard", "1"), FormatVersion.V1_0);
    }

    /**
     * Random records of every type, with sizes and values drawn from the seed.
     */
    static final class RandomRecords
    {
        private final Random random;

        RandomRecords(long seed)
        {
            random = new Random(seed);
        }

        /**
         * @return a record of a type that is not part of a checkpoint
         */
        JournalRecord next()
        {
            switch (random.nextInt(16))
            {
                case 0:
                {
                    Generation generation = random.nextBoolean() ? null : generation();
                    return new JournalRecord.GenerationChange(generation == null ? id() : generation.id(), generation);
                }
                case 1:
                    return new JournalRecord.Shards(list(this::id), list(this::shard), random.nextBoolean() ? null : id(),
                                                    list(this::entry), random.nextBoolean() ? null : target());
                case 2:
                    return new JournalRecord.ShardFailed(id(), string(), random.nextBoolean(), random.nextInt(Integer.MAX_VALUE));
                case 3:
                    return new JournalRecord.ShardReopened(id());
                case 4:
                    return flush();
                case 5:
                    return add();
                case 6:
                    return new JournalRecord.Replace(transaction(), list(this::sstableId), list(this::known));
                case 7:
                    return new JournalRecord.Drop(transaction(), list(this::sstableId), list(this::entry));
                case 8:
                    return new JournalRecord.Abort(transaction());
                case 9:
                    return new JournalRecord.Built(coded(JournalRecord.BuiltKind.class), target(), list(this::range),
                                                   list(this::sstableId), id());
                case 10:
                    return new JournalRecord.Pending(list(() -> new ReplacingEntry(entry(), list(this::sstableId))),
                                                     random.nextBoolean() ? null : list(this::range));
                case 11:
                    return new JournalRecord.Confirmed(id());
                case 12:
                    return new JournalRecord.Retired(coded(JournalRecord.RetiredKind.class), id());
                case 13:
                    return new JournalRecord.Truncate(pick(TruncateMarker.Step.values()), random.nextLong(), list(this::truncated),
                                                      list(this::entry), list(this::id), list(this::shard), list(this::id));
                case 14:
                    return new JournalRecord.SettingsChange(settings());
                default:
                    return unknown();
            }
        }

        Checkpoint checkpoint()
        {
            List<JournalRecord.CheckpointItem> unknownItems = new ArrayList<>();
            for (int i = random.nextInt(3); i > 0; i--)
            {
                byte[] bytes = new byte[random.nextInt(10)];
                random.nextBytes(bytes);
                unknownItems.add(JournalRecord.CheckpointItem.unknown(8 + random.nextInt(1000), ByteBuffer.wrap(bytes)));
            }
            return new Checkpoint(random.nextLong(), id(), id(), list(this::generation), list(this::shard), id(), list(this::id),
                                  list(this::known), list(this::checkpointEntry), random.nextBoolean() ? null : marker(),
                                  settings(), list(this::openTransaction), unknownItems);
        }

        private JournalRecord.Unknown unknown()
        {
            byte[] payload = new byte[random.nextInt(20)];
            random.nextBytes(payload);
            return new JournalRecord.Unknown(19 + random.nextInt(237), ByteBuffer.wrap(payload));
        }

        private OpenTransaction openTransaction()
        {
            JournalRecord record;
            switch (random.nextInt(5))
            {
                case 0:
                    record = flush();
                    break;
                case 1:
                    record = add();
                    break;
                case 2:
                    record = new JournalRecord.Replace(transaction(), list(this::sstableId), list(this::known));
                    break;
                case 3:
                    record = new JournalRecord.Drop(transaction(), list(this::sstableId), list(this::entry));
                    break;
                default:
                    record = unknown();
            }
            return new OpenTransaction(id(), record);
        }

        private JournalRecord.Flush flush()
        {
            return new JournalRecord.Flush(transaction(), id(), list(this::known),
                                           unique(list(() -> new Gap(target(), list(this::range))), Gap::target));
        }

        private JournalRecord.Add add()
        {
            List<AddedSSTable> added = unique(list(this::added), a -> a.sstable().id());
            return new JournalRecord.Add(transaction(), coded(PendingEntry.Cause.class), added, list(this::range));
        }

        /**
         * @return the values without those whose identity an earlier one has: a transaction holds one gap per
         * target and one added sstable per id
         */
        private <T> List<T> unique(List<T> values, Function<T, Object> identity)
        {
            Set<Object> seen = new HashSet<>();
            List<T> unique = new ArrayList<>();
            for (T value : values)
            {
                if (seen.add(identity.apply(value)))
                    unique.add(value);
            }
            return unique;
        }

        private AddedSSTable added()
        {
            return new AddedSSTable(known(), list(this::range), coded(PendingEntry.Report.class));
        }

        private TruncateMarker marker()
        {
            // a directory once, as a truncate lists them: a reader joins the consecutive items of one
            List<TruncatedSSTables> sstables = new ArrayList<>();
            Set<String> directories = new HashSet<>();
            for (TruncatedSSTables truncated : list(this::truncated))
            {
                if (directories.add(truncated.dataDirectory()))
                    sstables.add(truncated);
            }
            return new TruncateMarker(random.nextBoolean() ? TruncateMarker.Step.STARTED : TruncateMarker.Step.APPLIED,
                                      random.nextLong(), sstables);
        }

        private TruncatedSSTables truncated()
        {
            return new TruncatedSSTables(string(), list(this::sstableId));
        }

        /**
         * @return settings that a file of format 1 holds
         */
        private Settings settings()
        {
            return new Settings(random.nextBoolean(), random.nextBoolean(), random.nextBoolean(), map(),
                                new FormatVersion(1, random.nextInt(65536)));
        }

        /**
         * @return a code of the enumeration, one that this release does not know at times
         */
        private <E extends Enum<E> & Coded> CodedValue<E> coded(Class<E> type)
        {
            if (random.nextInt(8) == 0)
                return CodedValue.of(type, type.getEnumConstants().length + random.nextInt(1000));
            return c(pick(type.getEnumConstants()));
        }

        private CheckpointEntry checkpointEntry()
        {
            PendingEntry entry = entry();
            List<Long> sequences = new ArrayList<>();
            for (int i = 0; i < entry.ranges().size(); i++)
                sequences.add(id());
            return new CheckpointEntry(entry, sequences);
        }

        private PendingEntry entry()
        {
            boolean hasSource = random.nextBoolean();
            return new PendingEntry(target(), list(this::range), hasSource ? sstableId() : null,
                                    hasSource ? null : coded(PendingEntry.Mode.class), coded(PendingEntry.Cause.class),
                                    coded(PendingEntry.Report.class), random.nextLong());
        }

        private Shard shard()
        {
            return new Shard(id(), id(), range(), string(), random.nextInt(Integer.MAX_VALUE), string(),
                             coded(Shard.State.class), list(this::id), random.nextBoolean() ? null : string(),
                             random.nextBoolean(), random.nextInt(Integer.MAX_VALUE));
        }

        private Generation generation()
        {
            return new Generation(id(), pick(Generation.State.values()), definition(), list(this::definition), map(),
                                  new FormatVersion(random.nextInt(65536), random.nextInt(65536)));
        }

        private IndexDefinition definition()
        {
            return new IndexDefinition(string(), hex(16), map());
        }

        private KnownSSTable known()
        {
            return new KnownSSTable(sstableId(), id(), coded(KnownSSTable.CheckKind.class),
                                    hex(random.nextInt(KnownSSTable.MAX_CHECK_BYTES + 1)), token(), token());
        }

        private Target target()
        {
            return new Target(pick(Target.Kind.values()), id());
        }

        private SSTableId sstableId()
        {
            switch (random.nextInt(4))
            {
                case 0:
                    return new SequenceBasedSSTableId(random.nextInt(Integer.MAX_VALUE));
                case 1:
                    return new UUIDBasedSSTableId(TimeUUID.fromBytes(timeUUIDMsb(), random.nextLong()));
                case 2:
                    return new ULIDBasedSSTableId(new ULID.Value(random.nextLong(), random.nextLong()));
                default:
                {
                    byte[] bytes = new byte[random.nextInt(20)];
                    random.nextBytes(bytes);
                    return new UnknownSSTableId(PayloadInput.FIRST_UNKNOWN_ID_KIND + random.nextInt(300), ByteBuffer.wrap(bytes));
                }
            }
        }

        private TimeUUID transaction()
        {
            return TimeUUID.fromBytes(timeUUIDMsb(), random.nextLong());
        }

        /**
         * @return the most significant bits of a UUID of version 1, as a {@link TimeUUID} gives them back
         */
        private long timeUUIDMsb()
        {
            return TimeUUID.fromBytes(random.nextLong() & ~0xF000L | 0x1000L, 0).msb();
        }

        private Range<Token> range()
        {
            return new Range<>(token(), token());
        }

        private Token token()
        {
            int kind = random.nextInt(4);
            return JournalSamples.token(kind == 0 ? Long.MIN_VALUE : kind == 1 ? Long.MAX_VALUE : random.nextLong());
        }

        /**
         * @return a value that is not negative, near a boundary of its encodings most of the time
         */
        private long id()
        {
            switch (random.nextInt(4))
            {
                case 0:
                    return random.nextInt(130);
                case 1:
                    return Long.MAX_VALUE - random.nextInt(3);
                case 2:
                    return (1L << random.nextInt(63)) - random.nextInt(2);
                default:
                    return random.nextLong() & Long.MAX_VALUE;
            }
        }

        private String string()
        {
            int length = random.nextInt(8);
            StringBuilder text = new StringBuilder();
            for (int i = 0; i < length; i++)
            {
                int kind = random.nextInt(4);
                text.appendCodePoint(kind == 0 ? 'a' + random.nextInt(26) : kind == 1 ? 0x80 + random.nextInt(0x700)
                                                                     : kind == 2 ? 0x20ac : 0x1f600 + random.nextInt(50));
            }
            return text.toString();
        }

        private String hex(int bytes)
        {
            StringBuilder hex = new StringBuilder();
            for (int i = 0; i < bytes; i++)
                hex.append(String.format("%02x", random.nextInt(256)));
            return hex.toString();
        }

        private Map<String, String> map()
        {
            Map<String, String> map = new LinkedHashMap<>();
            int size = random.nextInt(3);
            for (int i = 0; i < size; i++)
                map.put(string(), string());
            return map;
        }

        private <T> T pick(T[] values)
        {
            return values[random.nextInt(values.length)];
        }

        private <T> List<T> list(java.util.function.Supplier<T> values)
        {
            int size = random.nextInt(4) == 0 ? 0 : random.nextInt(4);
            List<T> list = new ArrayList<>();
            for (int i = 0; i < size; i++)
                list.add(values.get());
            return list;
        }
    }
}
