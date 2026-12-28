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
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.OrderPreservingPartitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.index.json.journal.JournalSamples.PARTITIONER;
import static org.apache.cassandra.index.json.journal.JournalSamples.TRANSACTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The payloads of the records: what is written is read back, what a later minor format adds is skipped, and bytes that
 * do not form a record are refused with {@link MalformedRecordException} only.
 */
public class JournalRecordsTest
{
    /**
     * The hash of a definition leaves out the creation nonce, whatever the options call it.
     */
    @Test
    public void testNonceIsNotHashed()
    {
        assertThat(JournalHeader.UNHASHED_OPTIONS).contains(IndexOptions.NONCE);
    }

    /**
     * The size of a definition, which bounds the definitions of a table at its creation, is what its record writes.
     */
    @Test
    public void testDefinitionSize() throws Exception
    {
        Map<String, String> options = new HashMap<>();
        options.put(IndexOptions.NONCE, JournalSamples.NONCE);
        options.put("dedicated_paths", "caf\u00e9, " + "x".repeat(200));
        for (int i = 0; i < 130; i++)
            options.put("option" + i, String.valueOf(i));
        for (String name : new String[]{ "d", "\u00e9".repeat(70) })
        {
            IndexDefinition definition = new IndexDefinition(name, JournalSamples.NONCE, options);
            try (DataOutputBuffer buffer = new DataOutputBuffer())
            {
                PayloadOutput out = new PayloadOutput(buffer);
                out.writeString(definition.name());
                out.writeHex(definition.nonce());
                out.writeMap(definition.options());
                assertThat(IndexDefinition.serializedSize(name, options)).isEqualTo(buffer.getLength());
            }
        }
    }

    @Test
    public void testEveryTypeHasSamples()
    {
        Set<JournalRecord.Type> parts = EnumSet.of(JournalRecord.Type.CHECKPOINT, JournalRecord.Type.CHECKPOINT_DATA,
                                                   JournalRecord.Type.CHECKPOINT_END);
        Set<JournalRecord.Type> types = EnumSet.noneOf(JournalRecord.Type.class);
        for (JournalRecord record : JournalSamples.everyType())
            types.add(record.type());
        assertThat(types).containsExactlyInAnyOrderElementsOf(EnumSet.complementOf(EnumSet.copyOf(parts)));
        types.clear();
        for (JournalRecord record : JournalSamples.emptiest())
            types.add(record.type());
        assertThat(types).containsExactlyInAnyOrderElementsOf(EnumSet.complementOf(EnumSet.copyOf(parts)));
        Set<JournalRecord.CheckpointItem.Kind> kinds = EnumSet.noneOf(JournalRecord.CheckpointItem.Kind.class);
        for (JournalRecord.CheckpointItem item : JournalSamples.checkpoint().items())
        {
            if (item.kind().known() != null)
                kinds.add(item.kind().known());
        }
        assertThat(kinds).containsExactlyInAnyOrder(JournalRecord.CheckpointItem.Kind.values());
    }

    /**
     * Every code of the format, written out: a code never changes.
     */
    @Test
    public void testCodes()
    {
        List<String> codes = new ArrayList<>();
        codes(JournalRecord.Type.class, codes);
        codes(JournalRecord.CheckpointItem.Kind.class, codes);
        codes(Target.Kind.class, codes);
        codes(Generation.State.class, codes);
        codes(Shard.State.class, codes);
        codes(PendingEntry.Mode.class, codes);
        codes(PendingEntry.Cause.class, codes);
        codes(PendingEntry.Report.class, codes);
        codes(KnownSSTable.CheckKind.class, codes);
        codes(JournalRecord.BuiltKind.class, codes);
        codes(JournalRecord.RetiredKind.class, codes);
        codes(TruncateMarker.Step.class, codes);
        assertThat(codes).containsExactly(
        "Type CHECKPOINT 1", "Type CHECKPOINT_DATA 2", "Type CHECKPOINT_END 3", "Type GENERATION 4", "Type SHARDS 5",
        "Type SHARD_FAILED 6", "Type SHARD_REOPENED 7", "Type FLUSH 8", "Type ADD 9", "Type REPLACE 10", "Type DROP 11",
        "Type ABORT 12", "Type BUILT 13", "Type PENDING 14", "Type CONFIRMED 15", "Type RETIRED 16", "Type TRUNCATE 17",
        "Type SETTINGS 18",
        "Kind GENERATION 1", "Kind SHARD 2", "Kind ENDED_EPOCH 3", "Kind KNOWN 4", "Kind PENDING 5", "Kind TRUNCATED 6",
        "Kind OPEN_TRANSACTION 7",
        "Kind GENERATION 0", "Kind SHARD 1",
        "State BUILDING 0", "State SERVING 1",
        "State BUILDING 0", "State SERVING 1", "State FAILED 2",
        "Mode PLAIN 0", "Mode CHECKED 1",
        "Cause FIRST_BUILD 0", "Cause BOOTSTRAP 1", "Cause OWNERSHIP_CHANGE 2", "Cause LOST_SHARD 3", "Cause GAP 4",
        "Cause REPAIR 5", "Cause IMPORT 6", "Cause TRUNCATE 7", "Cause RECONCILE 8",
        "Report NOT_INDEXED 0", "Report INCOMPLETE 1",
        "CheckKind STATISTICS 0", "CheckKind DIGEST_CRC32 1", "CheckKind DIGEST_CRC32C 2", "CheckKind DIGEST_CRC64NVME 3",
        "BuiltKind SOURCE_SCAN 0", "BuiltKind RANGE_BUILD 1",
        "RetiredKind EPOCH 0", "RetiredKind BOOTS 1",
        "Step STARTED 0", "Step APPLIED 1", "Step CLEARED 2");
        assertThat(PayloadInput.SEQUENCE_ID).isEqualTo(0);
        assertThat(PayloadInput.UUID_ID).isEqualTo(1);
        assertThat(PayloadInput.ULID_ID).isEqualTo(2);
        assertThat(PayloadInput.FIRST_UNKNOWN_ID_KIND).isEqualTo(3);
        assertThat(JournalRecord.Type.of(0)).isNull();
        assertThat(JournalRecord.Type.of(19)).isNull();
        assertThat(JournalRecord.Type.of(255)).isNull();
    }

    private static <E extends Enum<E> & Coded> void codes(Class<E> type, List<String> codes)
    {
        for (E value : type.getEnumConstants())
            codes.add(type.getSimpleName() + ' ' + value.name() + ' ' + value.code());
    }

    @Test
    public void testRoundTripWithBoundaryValues() throws Exception
    {
        for (JournalRecord record : JournalSamples.everyType())
            assertRoundTrip(record);
        for (JournalRecord record : JournalSamples.emptiest())
            assertRoundTrip(record);
        for (Checkpoint checkpoint : List.of(JournalSamples.checkpoint(), JournalSamples.emptiestCheckpoint()))
        {
            assertRoundTrip(checkpoint.begin());
            for (JournalRecord.CheckpointItem item : checkpoint.items())
                assertItemRoundTrip(item);
        }
        assertRoundTrip(new JournalRecord.CheckpointEnd(0, 0, 0));
        assertRoundTrip(new JournalRecord.CheckpointEnd(Long.MAX_VALUE, Long.MAX_VALUE, -1));
    }

    /**
     * A code that this release does not know, in an enumeration to which a minor format may add values, is read, kept
     * and written again as it was.
     */
    @Test
    public void testUnknownCodes() throws Exception
    {
        int code = 1000;
        PendingEntry ranged = new PendingEntry(Target.generation(1), List.of(), null, CodedValue.of(PendingEntry.Mode.class, code),
                                               CodedValue.of(PendingEntry.Cause.class, code), CodedValue.of(PendingEntry.Report.class, code), 0);
        KnownSSTable known = new KnownSSTable(JournalSamples.SEQUENCE_ID, 1, CodedValue.of(KnownSSTable.CheckKind.class, code), "ab",
                                              JournalSamples.token(0), JournalSamples.token(1));
        Shard shard = new Shard(1, 1, JournalSamples.range(0, 1), "", 1, "", CodedValue.of(Shard.State.class, code), List.of(), null, false, 0);
        List<JournalRecord> records = List.of(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.class, code), Target.shard(3), List.of(), List.of(), 1),
                                              new JournalRecord.Drop(TRANSACTION, List.of(), List.of(ranged)),
                                              new JournalRecord.Replace(TRANSACTION, List.of(), List.of(known)),
                                              new JournalRecord.Shards(List.of(), List.of(shard), null, List.of(), null),
                                              new JournalRecord.Retired(CodedValue.of(JournalRecord.RetiredKind.class, code), 1),
                                              new JournalRecord.Add(TRANSACTION, CodedValue.of(PendingEntry.Cause.class, code), List.of(), List.of()));
        for (JournalRecord record : records)
        {
            assertRoundTrip(record);
            JournalRecord read = RecordSerializer.deserialize(record.code(), RecordSerializer.serialize(record), PARTITIONER);
            assertThat(read.toString()).contains("#" + code);
        }
        assertItemRoundTrip(JournalRecord.CheckpointItem.of(shard));
        JournalRecord.CheckpointItem unknown = JournalRecord.CheckpointItem.unknown(code, ByteBuffer.wrap(new byte[]{ 1, 2 }));
        assertThat(assertItemRoundTrip(unknown)).isEqualTo(ByteBuffer.wrap(new byte[]{ 1, 2 }));
        assertThat(unknown.kind().known()).isNull();
        assertThat(unknown.unknownBytes()).isEqualTo(ByteBuffer.wrap(new byte[]{ 1, 2 }));
    }

    /**
     * Only a new major format adds a kind of target, a state of a generation or a step of a truncate: a code of them that
     * this release does not know is damage.
     */
    @Test
    public void testCodesOfANewMajorAreRefused()
    {
        int built = JournalRecord.Type.BUILT.code();
        // a target of kind 2
        assertMalformed(built, bytes(0, 2, 2, 0, 0, 0, 0), "A code of Kind that only a new major format can add: 2");
        // a generation of state 2: id 1, state 2
        assertMalformed(JournalRecord.Type.GENERATION.code(), bytes(1, 1, 2, 1, 2), "A code of State that only a new major format can add: 2");
        // a truncate of step 3
        assertMalformed(JournalRecord.Type.TRUNCATE.code(), bytes(3, 0, 0, 0, 0, 0, 0), "A code of Step that only a new major format can add: 3");
        // a truncate marker of step 3 in a checkpoint
        assertMalformed(JournalRecord.Type.CHECKPOINT.code(), bytes(0, 0, 0, 0, 1, 2, 3, 0), "A code of Step that only a new major format can add: 3");
    }

    /**
     * What the state reads for each code that this release does not know.
     */
    @Test
    public void testSafeReadings()
    {
        int code = 77;
        Shard unknownState = new Shard(1, 1, JournalSamples.range(0, 1), "", 1, "", CodedValue.of(Shard.State.class, code), List.of(), null, false, 0);
        assertThat(SafeReadings.state(unknownState)).isEqualTo(Shard.State.FAILED);
        assertThat(SafeReadings.isCorrupt(unknownState)).isTrue();
        Shard serving = new Shard(1, 1, JournalSamples.range(0, 1), "", 1, "", JournalSamples.c(Shard.State.SERVING), List.of(), null, false, 0);
        assertThat(SafeReadings.state(serving)).isEqualTo(Shard.State.SERVING);
        assertThat(SafeReadings.isCorrupt(serving)).isFalse();

        PendingEntry ranged = new PendingEntry(Target.generation(1), List.of(), null, CodedValue.of(PendingEntry.Mode.class, code),
                                               CodedValue.of(PendingEntry.Cause.class, code), CodedValue.of(PendingEntry.Report.class, code), 0);
        assertThat(SafeReadings.mode(ranged)).isEqualTo(PendingEntry.Mode.CHECKED);
        assertThat(SafeReadings.cause(ranged.cause())).isEqualTo(PendingEntry.Cause.RECONCILE);
        assertThat(SafeReadings.report(ranged.report())).isEqualTo(PendingEntry.Report.NOT_INDEXED);
        PendingEntry plain = new PendingEntry(Target.generation(1), List.of(), null, JournalSamples.c(PendingEntry.Mode.PLAIN),
                                              JournalSamples.c(PendingEntry.Cause.GAP), JournalSamples.c(PendingEntry.Report.INCOMPLETE), 0);
        assertThat(SafeReadings.mode(plain)).isEqualTo(PendingEntry.Mode.PLAIN);
        assertThat(SafeReadings.cause(plain.cause())).isEqualTo(PendingEntry.Cause.GAP);
        assertThat(SafeReadings.report(plain.report())).isEqualTo(PendingEntry.Report.INCOMPLETE);
        PendingEntry sourced = new PendingEntry(Target.generation(1), List.of(), JournalSamples.SEQUENCE_ID, null,
                                                JournalSamples.c(PendingEntry.Cause.GAP), JournalSamples.c(PendingEntry.Report.INCOMPLETE), 0);
        assertThat(SafeReadings.mode(sourced)).isNull();

        KnownSSTable known = new KnownSSTable(JournalSamples.SEQUENCE_ID, 5, JournalSamples.c(KnownSSTable.CheckKind.DIGEST_CRC32), "ab",
                                              JournalSamples.token(0), JournalSamples.token(1));
        assertThat(SafeReadings.isSame(known, JournalSamples.SEQUENCE_ID, 5, KnownSSTable.CheckKind.DIGEST_CRC32, "ab")).isTrue();
        assertThat(SafeReadings.isSame(known, JournalSamples.SEQUENCE_ID, 5, KnownSSTable.CheckKind.DIGEST_CRC32, "ac")).isFalse();
        assertThat(SafeReadings.isSame(known, JournalSamples.SEQUENCE_ID, 6, KnownSSTable.CheckKind.DIGEST_CRC32, "ab")).isFalse();
        KnownSSTable unknownCheck = new KnownSSTable(JournalSamples.SEQUENCE_ID, 5, CodedValue.of(KnownSSTable.CheckKind.class, code), "ab",
                                                     JournalSamples.token(0), JournalSamples.token(1));
        for (KnownSSTable.CheckKind kind : KnownSSTable.CheckKind.values())
            assertThat(SafeReadings.isSame(unknownCheck, JournalSamples.SEQUENCE_ID, 5, kind, "ab")).isFalse();
        UnknownSSTableId unknownId = new UnknownSSTableId(9, ByteBuffer.wrap(new byte[]{ 1 }));
        KnownSSTable unknownKind = new KnownSSTable(unknownId, 5, JournalSamples.c(KnownSSTable.CheckKind.DIGEST_CRC32), "ab",
                                                    JournalSamples.token(0), JournalSamples.token(1));
        assertThat(SafeReadings.isSame(unknownKind, unknownId, 5, KnownSSTable.CheckKind.DIGEST_CRC32, "ab")).isFalse();
        assertThat(SafeReadings.isNameable(unknownId)).isFalse();
        assertThat(SafeReadings.isNameable(JournalSamples.ULID_ID)).isTrue();

        assertThat(SafeReadings.isApplied(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.class, code), Target.shard(1), List.of(), List.of(), 1))).isFalse();
        assertThat(SafeReadings.isApplied(new JournalRecord.Built(JournalSamples.c(JournalRecord.BuiltKind.RANGE_BUILD), Target.shard(1), List.of(), List.of(), 1))).isTrue();
        assertThat(SafeReadings.isApplied(new JournalRecord.Retired(CodedValue.of(JournalRecord.RetiredKind.class, code), 1))).isFalse();
        assertThat(SafeReadings.isApplied(new JournalRecord.Retired(JournalSamples.c(JournalRecord.RetiredKind.EPOCH), 1))).isTrue();
    }

    /**
     * The reason of a failure is cut to 1,024 bytes of UTF-8, between two code points.
     */
    @Test
    public void testReasonIsCut()
    {
        String ascii = "x".repeat(2000);
        assertThat(new JournalRecord.ShardFailed(1, ascii, false, 1).reason()).hasSize(1024);
        // a character of 3 bytes does not fit after 1,023 bytes
        String euro = "x".repeat(1023) + "\u20ac";
        assertThat(new JournalRecord.ShardFailed(1, euro, false, 1).reason()).isEqualTo("x".repeat(1023));
        String emoji = "\ud83d\ude00".repeat(300);
        Shard shard = new Shard(1, 1, JournalSamples.range(0, 1), "", 1, "", JournalSamples.c(Shard.State.FAILED), List.of(), emoji, true, 1);
        assertThat(shard.failure()).isEqualTo("\ud83d\ude00".repeat(256));
        assertThat("x".repeat(1024)).isEqualTo(new JournalRecord.ShardFailed(1, "x".repeat(1024), false, 1).reason());
    }

    /**
     * An sstable id of a kind that this release does not know is kept with its bytes, and written again as it was.
     */
    @Test
    public void testUnknownSSTableIdKind() throws Exception
    {
        UnknownSSTableId id = new UnknownSSTableId(7, ByteBuffer.wrap(new byte[]{ 1, 2, 3 }));
        UnknownSSTableId empty = new UnknownSSTableId(Integer.MAX_VALUE, ByteBuffer.allocate(0));
        JournalRecord record = new JournalRecord.Replace(TRANSACTION, List.of(id, empty, JournalSamples.SEQUENCE_ID), List.of());
        ByteBuffer payload = assertRoundTrip(record);
        // after the transaction and its part field, 0 for a transaction of one record, the inputs: their count, then
        // the id as its kind, its length and its bytes
        assertThat(payload.get(16)).isEqualTo((byte) 0);
        assertThat(payload.get(17)).isEqualTo((byte) 3);
        assertThat(ByteBufferUtil.getArray(payload, 18, 5)).containsExactly(7, 3, 1, 2, 3);
        assertThat(id.compareTo(new UnknownSSTableId(7, ByteBuffer.wrap(new byte[]{ 1, 2, 4 })))).isNegative();
        assertThat(id.compareTo(new UnknownSSTableId(8, ByteBuffer.allocate(0)))).isNegative();
        assertThatThrownBy(() -> new UnknownSSTableId(2, ByteBuffer.allocate(0))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testTokensOfVariableLength() throws Exception
    {
        ByteOrderedPartitioner partitioner = ByteOrderedPartitioner.instance;
        Token empty = partitioner.getMinimumToken();
        Token large = new ByteOrderedPartitioner.BytesToken(new byte[1000]);
        JournalRecord record = new JournalRecord.Built(JournalSamples.c(JournalRecord.BuiltKind.SOURCE_SCAN), Target.generation(1),
                                                       List.of(new Range<>(empty, large), new Range<>(large, empty)),
                                                       List.of(), 5);
        ByteBuffer payload = RecordSerializer.serialize(record);
        assertThat(RecordSerializer.deserialize(record.type().code(), payload, partitioner)).isEqualTo(record);
    }

    /**
     * Tokens are the bytes of their partitioner's token factory, for every partitioner of user tables; bytes that the
     * factory would not write for the token they give are refused.
     */
    @Test
    public void testTokens() throws Exception
    {
        List<IPartitioner> partitioners = List.of(Murmur3Partitioner.instance, RandomPartitioner.instance,
                                                  ByteOrderedPartitioner.instance, OrderPreservingPartitioner.instance);
        java.util.Random random = new java.util.Random(7);
        for (IPartitioner partitioner : partitioners)
        {
            for (int i = 0; i < 200; i++)
            {
                Token left = i == 0 ? partitioner.getMinimumToken() : partitioner.getRandomToken(random);
                Token right = partitioner.getRandomToken(random);
                JournalRecord record = new JournalRecord.Pending(List.of(), List.of(new Range<>(left, right)));
                ByteBuffer payload = RecordSerializer.serialize(record);
                assertThat(RecordSerializer.deserialize(record.code(), payload, partitioner)).as("%s", partitioner).isEqualTo(record);
            }
        }
        int pending = JournalRecord.Type.PENDING.code();
        // a Murmur3 token is 8 bytes
        assertMalformed(pending, bytes(0, 1, 1, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0), "Not ");
        assertMalformed(pending, bytes(0, 1, 1, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0), "Not ");
        // a random token with a leading zero byte that its factory does not write
        ByteBuffer padded = ByteBuffer.wrap(bytes(0, 1, 1, 0, 0, 0, 2, 0, 5, 0, 0, 0, 1, 5));
        assertThatThrownBy(() -> RecordSerializer.deserialize(pending, padded, RandomPartitioner.instance))
        .isInstanceOf(MalformedRecordException.class)
        .hasMessageContaining("Not the bytes of a token");
        assertThat(RecordSerializer.deserialize(pending, ByteBuffer.wrap(bytes(0, 1, 1, 0, 0, 0, 1, 5, 0, 0, 0, 1, 5)), RandomPartitioner.instance))
        .isEqualTo(new JournalRecord.Pending(List.of(), List.of(new Range<>(new RandomPartitioner.BigIntegerToken(java.math.BigInteger.valueOf(5)),
                                                                            new RandomPartitioner.BigIntegerToken(java.math.BigInteger.valueOf(5))))));
    }

    /**
     * The hash of the definition and the check value of the statistics, against values computed outside of
     * this code.
     */
    @Test
    public void testDefinitionHashAndStatisticsCheck()
    {
        Map<String, String> options = new java.util.LinkedHashMap<>();
        options.put("b", "2");
        options.put("a", "1");
        assertThat(JournalHeader.definitionHash(options)).isEqualTo("77bd997e9a9964765019b353eb1a1d7d");
        assertThat(JournalHeader.definitionHash(Map.of())).isEqualTo("e3b0c44298fc1c149afbf4c8996fb924");
        // the order of the bytes in UTF-8, not of the characters in UTF-16
        Map<String, String> unicode = Map.of("z", "", "\u00e9", "v", "\uffff", "", "\ud83d\ude00", "x");
        assertThat(JournalHeader.definitionHash(unicode)).isEqualTo("c1c8a7029f77d8bf63ecd377ede61ffc");
        // the options that do not shape the index are left out
        Map<String, String> stored = new java.util.LinkedHashMap<>(options);
        stored.put("class_name", "JsonIndex");
        stored.put("target", "doc");
        stored.put(IndexOptions.NONCE, JournalSamples.NONCE);
        assertThat(JournalHeader.definitionHash(stored)).isEqualTo("77bd997e9a9964765019b353eb1a1d7d");

        assertThat(KnownSSTable.statisticsCheck(ByteBuffer.wrap(bytes(1, 2, 3)), ByteBuffer.wrap(bytes(0xff, 0xff, 0xff, 0xff, 0xff)),
                                                -5, 1_700_000_000_000_000L, 12345))
        .isEqualTo("d4257280");
    }

    /**
     * Equal records have equal bytes, different ones different bytes, and the bytes give the record back.
     */
    @Test
    public void testRandomRecords() throws Exception
    {
        for (long seed = 0; seed < 20; seed++)
        {
            JournalSamples.RandomRecords random = new JournalSamples.RandomRecords(seed);
            Map<ByteBuffer, JournalRecord> byBytes = new HashMap<>();
            for (int i = 0; i < 500; i++)
            {
                JournalRecord record = random.next();
                ByteBuffer payload = assertRoundTrip(record);
                for (JournalRecord.CheckpointItem item : random.checkpoint().items())
                    assertItemRoundTrip(item);
                ByteBuffer key = ByteBuffer.allocate(payload.remaining() + 1).put((byte) code(record)).put(payload.duplicate());
                JournalRecord before = byBytes.put((ByteBuffer) key.flip(), record);
                if (before != null)
                    assertThat(before).as("seed %d", seed).isEqualTo(record);
            }
            // the same seed draws the same records, whose bytes are the same
            JournalSamples.RandomRecords again = new JournalSamples.RandomRecords(seed);
            JournalSamples.RandomRecords once = new JournalSamples.RandomRecords(seed);
            for (int i = 0; i < 50; i++)
            {
                JournalRecord record = again.next();
                JournalRecord same = once.next();
                assertThat(same).isEqualTo(record).hasSameHashCodeAs(record);
                assertThat(RecordSerializer.serialize(same)).isEqualTo(RecordSerializer.serialize(record));
            }
        }
    }

    @Test
    public void testDifferentRecordsHaveDifferentBytes() throws Exception
    {
        List<JournalRecord> records = new ArrayList<>(JournalSamples.everyType());
        records.addAll(JournalSamples.emptiest());
        for (JournalRecord a : records)
        {
            for (JournalRecord b : records)
            {
                boolean sameBytes = code(a) == code(b) && RecordSerializer.serialize(a).equals(RecordSerializer.serialize(b));
                assertThat(sameBytes).as("%s and %s", a, b).isEqualTo(a.equals(b));
            }
        }
    }

    @Test
    public void testMapsAreWrittenInTheOrderOfTheirKeys()
    {
        Map<String, String> one = new java.util.LinkedHashMap<>();
        one.put("b", "2");
        one.put("a", "1");
        Map<String, String> other = new java.util.LinkedHashMap<>();
        other.put("a", "1");
        other.put("b", "2");
        JournalRecord first = new JournalRecord.SettingsChange(new Settings(false, false, false, one, FormatVersion.V1_0));
        JournalRecord second = new JournalRecord.SettingsChange(new Settings(false, false, false, other, FormatVersion.V1_0));
        assertThat(RecordSerializer.serialize(first)).isEqualTo(RecordSerializer.serialize(second));
        assertThat(first).isEqualTo(second);
    }

    /**
     * A later minor format adds fields after the last ones of a record; this release skips them.
     */
    @Test
    public void testTrailingFieldsOfARecordAreSkipped() throws Exception
    {
        for (JournalRecord record : JournalSamples.everyType())
        {
            ByteBuffer payload = RecordSerializer.serialize(record);
            ByteBuffer longer = ByteBuffer.allocate(payload.remaining() + 5).put(payload).put(new byte[]{ 1, 2, 3, 4, (byte) 0x80 });
            longer.flip();
            assertThat(RecordSerializer.deserialize(code(record), longer, PARTITIONER)).isEqualTo(record);
        }
    }

    /**
     * A later minor format adds fields after the last ones of a value inside a record, such as a shard or a target;
     * this release skips them, and reads the fields that follow the value.
     */
    @Test
    public void testTrailingFieldsOfAValueAreSkipped() throws Exception
    {
        Shard shard = new Shard(1, 2, JournalSamples.range(0, 9), "/d", 1, "10.3.2", JournalSamples.c(Shard.State.BUILDING), List.of(), null, false, 3);
        JournalRecord shards = new JournalRecord.Shards(List.of(), List.of(shard), 4L, List.of(), Target.shard(1));
        ByteBuffer payload = RecordSerializer.serialize(shards);
        // removed: count 0; added: count 1, then the shard as its length and its fields
        assertThat(payload.get(0)).isEqualTo((byte) 0);
        assertThat(payload.get(1)).isEqualTo((byte) 1);
        int shardLength = payload.get(2);
        ByteBuffer extended = withTrailingBytes(payload, 2, shardLength, new byte[]{ 9, 9, 9 });
        assertThat(RecordSerializer.deserialize(code(shards), extended, PARTITIONER)).isEqualTo(shards);

        JournalRecord built = new JournalRecord.Built(JournalSamples.c(JournalRecord.BuiltKind.RANGE_BUILD), Target.shard(300), List.of(), List.of(), 6);
        payload = RecordSerializer.serialize(built);
        // kind, then the target as its length and its fields
        int targetLength = payload.get(1);
        extended = withTrailingBytes(payload, 1, targetLength, new byte[]{ (byte) 0xff, 0x7f });
        assertThat(RecordSerializer.deserialize(code(built), extended, PARTITIONER)).isEqualTo(built);
    }

    @Test
    public void testUnknownTypeKeepsItsBytes() throws Exception
    {
        ByteBuffer bytes = ByteBuffer.wrap(new byte[]{ 5, 6, 7 });
        JournalRecord read = RecordSerializer.deserialize(200, bytes, PARTITIONER);
        assertThat(read).isEqualTo(new JournalRecord.Unknown(200, ByteBuffer.wrap(new byte[]{ 5, 6, 7 })));
        assertThat(read.type()).isNull();
        assertThat(RecordSerializer.serialize(read)).isEqualTo(bytes);
        assertThatThrownBy(() -> new JournalRecord.Unknown(1, ByteBuffer.allocate(0))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new JournalRecord.Unknown(256, ByteBuffer.allocate(0))).isInstanceOf(IllegalArgumentException.class);
        // an open transaction of an unknown type keeps its bytes in a checkpoint
        JournalRecord.CheckpointItem open = JournalRecord.CheckpointItem.of(new OpenTransaction(4, read));
        assertItemRoundTrip(open);
        // the data of a checkpoint is not a record
        assertMalformed(JournalRecord.Type.CHECKPOINT_DATA.code(), new byte[0], "not a record");
    }

    @Test
    public void testMalformedPayloads()
    {
        int checkpoint = JournalRecord.Type.CHECKPOINT.code();
        int retired = JournalRecord.Type.RETIRED.code();
        int failed = JournalRecord.Type.SHARD_FAILED.code();
        int replace = JournalRecord.Type.REPLACE.code();
        int built = JournalRecord.Type.BUILT.code();
        // nothing where a field is expected
        assertMalformed(retired, new byte[0], "past the end");
        assertMalformed(retired, new byte[]{ 0 }, "past the end");
        // a vint cut
        assertMalformed(retired, new byte[]{ 0, (byte) 0xc0, 1 }, "past the end");
        // above 2^63 - 1
        assertMalformed(retired, bytes(0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff), "above 2^63");
        // a boolean that is neither 0 nor 1
        assertMalformed(failed, new byte[]{ 1, 0, 2, 0 }, "Not a boolean");
        // a string that is not UTF-8
        assertMalformed(failed, bytes(1, 1, 0xff, 0, 0), "not UTF-8");
        // a part field above 2^31 - 1
        assertMalformed(replace, concat(transaction(), bytes(0xf0, 0x80, 0, 0, 0, 0, 0)), "A number above 2^31 - 1");
        // a count above the bytes left: nothing is allocated for it
        assertMalformed(replace, concat(transaction(), bytes(0, 0xf0, 0xff, 0xff, 0xff, 0xff)), "A count of 4294967295 with 0 bytes left");
        // a transaction id that is not a UUID of version 1
        assertMalformed(replace, new byte[16], "Not a transaction id: version 0");
        // an sstable id of a length that is not that of its kind
        assertMalformed(replace, concat(transaction(), bytes(0, 1, 0, 3, 1, 2, 3)), "Not the bytes of a sequence");
        assertMalformed(replace, concat(transaction(), bytes(0, 1, 1, 3, 1, 2, 3)), "An sstable id of kind 1 with 3 bytes");
        // a token of a size that the partitioner does not read, a size above the bytes left
        assertMalformed(built, bytes(0, 2, 0, 0, 1, 0, 0, 0, 4, 1, 2, 3, 4), "Not a token");
        assertMalformed(built, bytes(0, 2, 0, 0, 1, 0x7f, 0xff, 0xff, 0xff, 0, 0, 0, 0), "2147483647 bytes with 4 left");
        // a value whose length is above the bytes left
        assertMalformed(built, bytes(0, 9, 0, 0), "9 bytes with 2 left");
        // values out of the domain of their field: a check value too long, a negative generation
        assertMalformed(replace, concat(transaction(), bytes(0, 0, 1, 9, 0, 4, 0, 0, 0, 7, 0, 0, 65)), "A check value of 65 bytes");
        assertMalformed(replace, concat(transaction(), bytes(0, 1, 0, 4, 0x80, 0, 0, 0)), "Not the bytes of a sequence");
        // a marker cleared in a checkpoint
        assertMalformed(checkpoint, bytes(0, 0, 0, 0, 1, 2, 2, 0), "out of its domain");
        // map keys out of order
        assertMalformed(JournalRecord.Type.SETTINGS.code(), bytes(0, 0, 0, 2, 1, 'b', 0, 1, 'a', 0, 1, 0), "out of order");
    }

    /**
     * The sstable ids that development builds wrote in an {@code add}, where the ranges are now, are not read as ranges.
     */
    @Test
    public void testSSTableIdsInsteadOfRanges()
    {
        for (SSTableId id : List.of(JournalSamples.SEQUENCE_ID, JournalSamples.MAX_SEQUENCE_ID, JournalSamples.UUID_ID,
                                    JournalSamples.ULID_ID))
        {
            for (int count : new int[]{ 1, 2, 100 })
            {
                ByteBuffer empty = RecordSerializer.serialize(new JournalRecord.Add(TRANSACTION,
                                                                                    CodedValue.of(PendingEntry.Cause.IMPORT),
                                                                                    List.of(), List.of()));
                // a drop ends with its ids and no entry: its bytes from the count of the ids on, without the last count
                ByteBuffer drop = RecordSerializer.serialize(new JournalRecord.Drop(TRANSACTION, Collections.nCopies(count, id),
                                                                                    List.of()));
                byte[] ids = Arrays.copyOfRange(ByteBufferUtil.getArray(drop), 17, drop.remaining() - 1);
                byte[] add = concat(Arrays.copyOf(ByteBufferUtil.getArray(empty), empty.remaining() - 1), ids);
                assertThatThrownBy(() -> RecordSerializer.deserialize(JournalRecord.Type.ADD.code(), ByteBuffer.wrap(add),
                                                                      PARTITIONER))
                .as("%d times %s", count, id)
                .isInstanceOf(MalformedRecordException.class);
            }
        }
    }

    /**
     * Random bytes in a payload of every type give a record or {@link MalformedRecordException}, never another error.
     */
    @Test
    public void testRandomBytes()
    {
        Random random = new Random(42);
        List<ByteBuffer> payloads = new ArrayList<>();
        for (JournalRecord record : JournalSamples.everyType())
            payloads.add(RecordSerializer.serialize(record));
        for (int i = 0; i < 100_000; i++)
        {
            int code = 1 + random.nextInt(JournalRecord.Type.values().length);
            if (code == JournalRecord.Type.CHECKPOINT_DATA.code())
            {
                int kind = 1 + random.nextInt(JournalRecord.CheckpointItem.Kind.values().length);
                byte[] item = new byte[random.nextInt(40)];
                random.nextBytes(item);
                try
                {
                    RecordSerializer.deserializeItem(kind, ByteBuffer.wrap(item), PARTITIONER);
                }
                catch (MalformedRecordException e)
                {
                    // a defined result
                }
                continue;
            }
            byte[] bytes;
            if (random.nextBoolean())
            {
                bytes = new byte[random.nextInt(40)];
                random.nextBytes(bytes);
            }
            else
            {
                // a valid payload with a few bytes changed or cut
                bytes = ByteBufferUtil.getArray(payloads.get(random.nextInt(payloads.size())));
                for (int j = random.nextInt(4); j >= 0; j--)
                    bytes[random.nextInt(bytes.length)] ^= (byte) (1 << random.nextInt(8));
                bytes = java.util.Arrays.copyOf(bytes, random.nextInt(bytes.length + 1));
            }
            try
            {
                RecordSerializer.deserialize(code, ByteBuffer.wrap(bytes), PARTITIONER);
            }
            catch (MalformedRecordException e)
            {
                // a defined result
            }
        }
    }

    private static ByteBuffer withTrailingBytes(ByteBuffer payload, int lengthOffset, int valueLength, byte[] extra)
    {
        assertThat(valueLength + extra.length).isLessThan(0x80);
        ByteBuffer extended = ByteBuffer.allocate(payload.remaining() + extra.length);
        ByteBuffer before = payload.duplicate();
        before.limit(lengthOffset);
        extended.put(before).put((byte) (valueLength + extra.length));
        ByteBuffer value = payload.duplicate();
        value.position(lengthOffset + 1).limit(lengthOffset + 1 + valueLength);
        extended.put(value).put(extra);
        ByteBuffer after = payload.duplicate();
        after.position(lengthOffset + 1 + valueLength);
        extended.put(after);
        extended.flip();
        return extended;
    }

    private static ByteBuffer assertItemRoundTrip(JournalRecord.CheckpointItem item) throws MalformedRecordException
    {
        ByteBuffer bytes = RecordSerializer.serializeItem(item);
        JournalRecord.CheckpointItem read = RecordSerializer.deserializeItem(item.kind().code(), bytes.duplicate(), PARTITIONER);
        assertThat(read).isEqualTo(item).hasSameHashCodeAs(item).hasToString(item.toString());
        assertThat(RecordSerializer.serializeItem(read)).isEqualTo(bytes);
        return bytes;
    }

    private static ByteBuffer assertRoundTrip(JournalRecord record) throws MalformedRecordException
    {
        ByteBuffer payload = RecordSerializer.serialize(record);
        JournalRecord read = RecordSerializer.deserialize(code(record), payload.duplicate(), PARTITIONER);
        assertThat(read).isEqualTo(record).hasSameHashCodeAs(record).hasToString(record.toString());
        assertThat(RecordSerializer.serialize(read)).isEqualTo(payload);
        return payload;
    }

    private static int code(JournalRecord record)
    {
        return record.code();
    }

    private static void assertMalformed(int code, byte[] payload, String message)
    {
        assertThatThrownBy(() -> RecordSerializer.deserialize(code, ByteBuffer.wrap(payload), PARTITIONER))
        .isInstanceOf(MalformedRecordException.class)
        .hasMessageContaining(message);
    }

    private static byte[] transaction()
    {
        return ByteBuffer.allocate(16).putLong(TRANSACTION.msb()).putLong(TRANSACTION.lsb()).array();
    }

    private static byte[] bytes(int... values)
    {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++)
            bytes[i] = (byte) values[i];
        return bytes;
    }

    private static byte[] concat(byte[] first, byte[] second)
    {
        byte[] all = java.util.Arrays.copyOf(first, first.length + second.length);
        System.arraycopy(second, 0, all, first.length, second.length);
        return all;
    }
}
