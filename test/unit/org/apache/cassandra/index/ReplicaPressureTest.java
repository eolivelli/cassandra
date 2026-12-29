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

package org.apache.cassandra.index;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.MutationVerbHandler;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.ResponseVerbHandler;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.service.paxos.PaxosV2TestHelper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The pressure that the indexes of a replica report in the answers to writes, and its delivery to the indexes of the
 * coordinator.
 */
public class ReplicaPressureTest extends CQLTester
{
    private static final Range<Token> SLICE = new Range<>(new LongToken(-10), new LongToken(20));
    private static final IPartitioner MURMUR3 = Murmur3Partitioner.instance;

    private final List<Message<?>> sent = new CopyOnWriteArrayList<>();

    @Before
    public void captureMessages()
    {
        MessagingService.instance().outboundSink.add((message, to) -> {
            sent.add(message);
            return false;
        });
    }

    @After
    public void releaseMessages()
    {
        MessagingService.instance().outboundSink.clear();
    }

    @Test
    public void answerToAMutationCarriesThePressure() throws Throwable
    {
        PressureIndex index = createTableWithIndex(PressureIndex.class);
        index.reported = new Index.ReportedPressure(SLICE, 70, true, false);
        Mutation mutation = mutation(getCurrentColumnFamilyStore());

        MutationVerbHandler.instance.doVerb(Message.builder(Verb.MUTATION_REQ, mutation).build());

        assertThat(read(lastAnswer()).pressure(0).refuseForThisReplica).isTrue();
        assertThat(read(lastAnswer()).pressure(0).servesReads).isFalse();
        assertThat(index.calls.to("reportedPressure")).hasSize(1);
        assertThat(index.calls.to("reportedPressure").get(0).get(0)).isSameAs(update(mutation));
        assertPressure(lastAnswer(), getCurrentColumnFamilyStore().metadata.id, 70);
    }

    @Test
    public void answerToAMutationOfSeveralTablesCarriesThePressureOfEach() throws Throwable
    {
        createTableWithIndex(PressureIndex.class).reported = new Index.ReportedPressure(SLICE, 80);
        ColumnFamilyStore first = getCurrentColumnFamilyStore();
        createTableWithIndex(PressureIndex.class).reported = new Index.ReportedPressure(SLICE, 81);
        ColumnFamilyStore second = getCurrentColumnFamilyStore();
        Mutation mutation = new Mutation.PartitionUpdateCollector(KEYSPACE, update(mutation(first)).partitionKey())
                            .add(update(mutation(first)))
                            .add(update(mutation(second)))
                            .build();

        MutationVerbHandler.instance.doVerb(Message.builder(Verb.MUTATION_REQ, mutation).build());

        ReplicaPressure pressure = read(lastAnswer());
        assertThat(pressure.size()).isEqualTo(2);
        assertThat(Arrays.asList(pressure.table(0), pressure.table(1))).containsExactlyInAnyOrder(first.metadata.id,
                                                                                               second.metadata.id);
    }

    @Test
    public void noCallToAnIndexThatDoesNotReport() throws Throwable
    {
        int managers = ReplicaPressure.reportingManagers();

        // an index that does not report, as every index by default: the count of the node does not change
        StubIndex stub = createTableWithIndex(StubIndex.class);
        ColumnFamilyStore silent = getCurrentColumnFamilyStore();
        assertThat(silent.indexManager.reportsPressure()).isFalse();
        assertThat(ReplicaPressure.reportingManagers()).isEqualTo(managers);
        write(silent);
        assertThat(stub.calls.to("reportedPressure")).isEmpty();
        assertNoPressure(lastAnswer());

        // while another table of the node has an index that reports
        PressureIndex reporting = createTableWithIndex(PressureIndex.class);
        reporting.reported = new Index.ReportedPressure(SLICE, 70);
        ColumnFamilyStore reported = getCurrentColumnFamilyStore();
        assertThat(reported.indexManager.reportsPressure()).isTrue();
        assertThat(ReplicaPressure.reportingManagers()).isEqualTo(managers + 1);
        write(silent);
        assertThat(stub.calls.to("reportedPressure")).isEmpty();
        assertNoPressure(lastAnswer());
        // nor beside an index of its table that reports
        StubIndex beside = (StubIndex) createIndexOn(reported, "other", StubIndex.class);
        write(reported);
        assertThat(reporting.calls.to("reportedPressure")).hasSize(1);
        assertThat(beside.calls.to("reportedPressure")).isEmpty();
        assertPressure(lastAnswer(), reported.metadata.id, 70);
        // the answer to a node that does not know the index has no entry, and no index of the coordinator is called
        ResponseVerbHandler.instance.doVerb(answer(InetAddressAndPort.getByName("127.0.0.5"), 0,
                                                   value(silent.metadata(), 75)));
        assertThat(stub.calls.to("onReplicaPressure")).isEmpty();

        // a table without index
        createTable("CREATE TABLE %s (k text PRIMARY KEY, val text)");
        write(getCurrentColumnFamilyStore());
        assertNoPressure(lastAnswer());

        // the reporting index dropped, then its table
        execute("DROP INDEX " + KEYSPACE + '.' + reporting.getIndexMetadata().name);
        assertThat(reported.indexManager.reportsPressure()).isFalse();
        assertThat(ReplicaPressure.reportingManagers()).isEqualTo(managers);
        createIndexOn(reported, PressureIndex.class);
        assertThat(ReplicaPressure.reportingManagers()).isEqualTo(managers + 1);
        execute("DROP TABLE " + KEYSPACE + '.' + reported.name);
        assertThat(ReplicaPressure.reportingManagers()).isEqualTo(managers);
    }

    @Test
    public void indexThatFailsDoesNotDropTheOthers() throws Throwable
    {
        PressureIndex failing = createTableWithIndex(PressureIndex.class);
        PressureIndex other = (PressureIndex) createIndexOn(getCurrentColumnFamilyStore(), "other", PressureIndex.class);
        TableId table = getCurrentColumnFamilyStore().metadata.id;
        other.reported = new Index.ReportedPressure(SLICE, 70);

        failing.failure = new IllegalStateException("failed on purpose");
        write(getCurrentColumnFamilyStore());
        assertPressure(lastAnswer(), table, 70);

        // a slice of tokens of another partitioner, and a negative percent, are dropped alone
        failing.failure = null;
        failing.reported = new Index.ReportedPressure(new Range<>(SLICE.left, new NotALongToken()), 90);
        write(getCurrentColumnFamilyStore());
        assertPressure(lastAnswer(), table, 70);
        failing.reported = new Index.ReportedPressure(SLICE, -1);
        write(getCurrentColumnFamilyStore());
        assertPressure(lastAnswer(), table, 70);

        // every index failing: the answer is still sent, without the entry
        other.failure = new IllegalStateException("failed on purpose");
        int answers = sent.size();
        write(getCurrentColumnFamilyStore());
        assertThat(sent).hasSize(answers + 1);
        assertNoPressure(lastAnswer());
    }

    @Test
    public void answersToTheCommitsOfPaxosCarryThePressure() throws Throwable
    {
        createTableWithIndex(PressureIndex.class).reported = new Index.ReportedPressure(SLICE, 90);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // the commit of both variants
        PaxosV2TestHelper.dispatchV2Commit(cfs);
        assertPressure(lastAnswer(), cfs.metadata.id, 90);
        PaxosV2TestHelper.dispatchV2CommitAndPrepare(cfs);
        assertPressure(lastAnswer(), cfs.metadata.id, 90);
        PaxosV2TestHelper.dispatchV2PrepareRefresh(cfs);
        assertPressure(lastAnswer(), cfs.metadata.id, 90);
        // the commit that a coordinator of the second variant sends to the replicas of other datacenters
        MutationVerbHandler.instance.doVerb(Message.builder(Verb.PAXOS2_COMMIT_REMOTE_REQ, mutation(cfs)).build());
        assertPressure(lastAnswer(), cfs.metadata.id, 90);
    }

    @Test
    public void noEntryToANodeOlderThan40() throws Throwable
    {
        createTableWithIndex(PressureIndex.class).reported = new Index.ReportedPressure(SLICE, 70);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        InetAddressAndPort older = InetAddressAndPort.getByName("127.0.0.6");
        InetAddressAndPort newer = InetAddressAndPort.getByName("127.0.0.7");
        MessagingService.instance().versions.set(older, MessagingService.VERSION_3014);
        MessagingService.instance().versions.set(newer, MessagingService.VERSION_40);
        try
        {
            MutationVerbHandler.instance.doVerb(Message.builder(Verb.MUTATION_REQ, mutation(cfs)).from(older).build());
            assertNoPressure(lastAnswer());
            MutationVerbHandler.instance.doVerb(Message.builder(Verb.MUTATION_REQ, mutation(cfs)).from(newer).build());
            assertPressure(lastAnswer(), cfs.metadata.id, 70);
        }
        finally
        {
            MessagingService.instance().versions.reset(older);
            MessagingService.instance().versions.reset(newer);
        }
    }

    @Test
    public void pressureReachesTheIndexesOfTheCoordinatorThatReport() throws Throwable
    {
        PressureIndex index = createTableWithIndex(PressureIndex.class);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        PressureIndex other = (PressureIndex) createIndexOn(cfs, "other", PressureIndex.class);
        StubIndex silent = (StubIndex) createIndexOn(cfs, StubIndex.class);
        InetAddressAndPort replica = InetAddressAndPort.getByName("127.0.0.5");

        // an answer whose callback was removed, or that never had one
        ResponseVerbHandler.instance.doVerb(answer(replica, 0, value(cfs.metadata(), 75)));

        for (StubIndex i : Arrays.asList(index, other))
        {
            List<List<Object>> calls = i.calls.to("onReplicaPressure");
            assertThat(calls).hasSize(1);
            assertThat(calls.get(0).get(0)).isEqualTo(replica);
            Index.ReportedPressure pressure = (Index.ReportedPressure) calls.get(0).get(1);
            assertThat(pressure.slice).isEqualTo(SLICE);
            assertThat(pressure.percent).isEqualTo(75);
        }
        assertThat(silent.calls.to("onReplicaPressure")).isEmpty();
    }

    @Test
    public void indexOfTheCoordinatorThatFailsDoesNotStopTheOthersNorTheCallback() throws Throwable
    {
        PressureIndex failing = createTableWithIndex(PressureIndex.class);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        PressureIndex other = (PressureIndex) createIndexOn(cfs, "other", PressureIndex.class);
        failing.failure = new IllegalStateException("failed on purpose");
        createTableWithIndex(PressureIndex.class);
        ColumnFamilyStore second = getCurrentColumnFamilyStore();
        PressureIndex ofSecond = (PressureIndex) second.indexManager.listIndexes().iterator().next();
        InetAddressAndPort replica = InetAddressAndPort.getByName("127.0.0.5");
        List<Message<?>> answers = new CopyOnWriteArrayList<>();
        RequestCallback<NoPayload> callback = answers::add;

        ReplicaPressure pressure = new ReplicaPressure();
        pressure.add(cfs.metadata(), new Index.ReportedPressure(SLICE, 75), "test");
        pressure.add(second.metadata(), new Index.ReportedPressure(SLICE, 76), "test");
        Message<NoPayload> request = Message.out(Verb.ECHO_REQ, NoPayload.noPayload);
        MessagingService.instance().callbacks.addWithExpiration(callback, request, replica);
        ResponseVerbHandler.instance.doVerb(answer(replica, request.id(), pressure.serialize()));

        assertThat(answers).hasSize(1);
        assertThat(failing.calls.to("onReplicaPressure")).hasSize(1);
        assertThat(other.calls.to("onReplicaPressure")).hasSize(1);
        assertThat(ofSecond.calls.to("onReplicaPressure")).hasSize(1);
    }

    @Test
    public void answerStillReachesItsCallback() throws Throwable
    {
        PressureIndex index = createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        InetAddressAndPort replica = InetAddressAndPort.getByName("127.0.0.5");
        List<Message<?>> answers = new CopyOnWriteArrayList<>();
        RequestCallback<NoPayload> callback = answers::add;

        // with a pressure, and with a value that cannot be read; the sensors are off
        for (byte[] value : Arrays.asList(value(table, 75), new byte[]{ ReplicaPressure.VERSION, 1, 2 }))
        {
            Message<NoPayload> request = Message.out(Verb.ECHO_REQ, NoPayload.noPayload);
            MessagingService.instance().callbacks.addWithExpiration(callback, request, replica);
            ResponseVerbHandler.instance.doVerb(answer(replica, request.id(), value));
        }

        assertThat(answers).hasSize(2);
        assertThat(index.calls.to("onReplicaPressure")).hasSize(1);
    }

    @Test
    public void answerWithoutUsablePressureIsIgnored() throws Throwable
    {
        PressureIndex index = createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        InetAddressAndPort replica = InetAddressAndPort.getByName("127.0.0.5");

        // an older peer, whose answer has no such parameter, or a parameter of another name
        ResponseVerbHandler.instance.doVerb(Message.builder(Verb.ECHO_RSP, NoPayload.noPayload).from(replica).build());
        ResponseVerbHandler.instance.doVerb(Message.builder(Verb.ECHO_RSP, NoPayload.noPayload)
                                                   .from(replica)
                                                   .withCustomParam("other", new byte[]{ 1 })
                                                   .build());
        // a newer version of the layout
        byte[] newer = value(table, 75);
        newer[0] = ReplicaPressure.VERSION + 1;
        ResponseVerbHandler.instance.doVerb(answer(replica, 0, newer));
        // more items than the value holds, before any of them is delivered: also the largest count
        for (int count : Arrays.asList(2, Integer.MAX_VALUE))
            ResponseVerbHandler.instance.doVerb(answer(replica, 0, withCount(value(table, 75), count)));

        assertThat(index.calls.to("onReplicaPressure")).isEmpty();
    }

    @Test
    public void countOfItemsBeyondTheValueFailsItsReading() throws Throwable
    {
        createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        for (int count : Arrays.asList(2, Integer.MAX_VALUE))
        {
            byte[] value = withCount(value(table, 75), count);
            assertThatThrownBy(() -> ReplicaPressure.deserialize(value, partitioner(table)))
                .isInstanceOf(EOFException.class);
        }
    }

    @Test
    public void itemOfATableThatThisNodeDoesNotHaveIsSkipped() throws Throwable
    {
        PressureIndex index = createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        TableMetadata unknown = table.unbuild().id(TableId.generate()).build();
        ReplicaPressure pressure = new ReplicaPressure();
        pressure.add(unknown, new Index.ReportedPressure(SLICE, 60), "test");
        pressure.add(table, new Index.ReportedPressure(SLICE, 61), "test");

        ResponseVerbHandler.instance.doVerb(answer(InetAddressAndPort.getByName("127.0.0.5"), 0, pressure.serialize()));

        List<List<Object>> calls = index.calls.to("onReplicaPressure");
        assertThat(calls).hasSize(1);
        assertThat(((Index.ReportedPressure) calls.get(0).get(1)).percent).isEqualTo(61);
    }

    @Test
    public void readerIgnoresTheBytesAfterThoseItKnows() throws IOException
    {
        TableId table = TableId.generate();
        // an item longer than its known fields, followed by a known one, and bytes after the last item
        byte[] value;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(ReplicaPressure.VERSION);
            out.writeUnsignedVInt32(2);
            for (int percent : new int[]{ 120, 121 })
            {
                byte[] item = item(table, percent, percent == 121, percent == 120);
                byte[] longer = percent == 120 ? Arrays.copyOf(item, item.length + 3) : item;
                out.writeUnsignedVInt32(longer.length);
                out.write(longer);
            }
            out.write(new byte[]{ 42, 43 });
            value = out.toByteArray();
        }

        ReplicaPressure pressure = ReplicaPressure.deserialize(value, id -> MURMUR3);
        assertThat(pressure.size()).isEqualTo(2);
        for (int i = 0; i < 2; i++)
        {
            assertThat(pressure.table(i)).isEqualTo(table);
            assertThat(pressure.pressure(i).slice).isEqualTo(SLICE);
            assertThat(pressure.pressure(i).percent).isEqualTo(120 + i);
            assertThat(pressure.pressure(i).refuseForThisReplica).isEqualTo(i == 1);
            assertThat(pressure.pressure(i).servesReads).isEqualTo(i == 0);
        }
    }

    @Test
    public void layoutOfTheValue() throws Throwable
    {
        createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        byte[] value = value(table, 300);
        try (DataInputBuffer in = new DataInputBuffer(value))
        {
            assertThat(in.readUnsignedByte()).isEqualTo(1);
            assertThat(in.readUnsignedVInt32()).isEqualTo(1);
            assertThat(in.readUnsignedVInt32()).isEqualTo(16 + 2 * (1 + 8) + 2 + 1 + 1);
            assertThat(TableId.deserialize(in)).isEqualTo(table.id);
            assertThat(in.readUnsignedVInt32()).isEqualTo(8);
            assertThat(in.readLong()).isEqualTo(-10);
            assertThat(in.readUnsignedVInt32()).isEqualTo(8);
            assertThat(in.readLong()).isEqualTo(20);
            assertThat(in.readUnsignedVInt32()).isEqualTo(300);
            assertThat(in.readBoolean()).isFalse();
            assertThat(in.readBoolean()).isTrue();
            assertThat(in.available()).isZero();
        }

        // an item cut short
        assertThatThrownBy(() -> ReplicaPressure.deserialize(Arrays.copyOf(value, value.length - 1), partitioner(table)))
            .isInstanceOf(EOFException.class);
    }

    @Test
    public void valueKeepsTheHighestPressuresThatFit() throws Throwable
    {
        createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        ReplicaPressure pressure = new ReplicaPressure();
        int items = 100;
        for (int i = 0; i < items; i++)
            pressure.add(table, new Index.ReportedPressure(SLICE, i), "test");
        long dropped = ReplicaPressure.droppedItems();

        byte[] value = pressure.serialize();

        assertThat(value.length).isLessThanOrEqualTo(ReplicaPressure.MAX_BYTES);
        ReplicaPressure kept = ReplicaPressure.deserialize(value, partitioner(table));
        // 38 bytes an item with its length, after 2 bytes of version and count: the most that fit
        assertThat(kept.size()).isEqualTo((ReplicaPressure.MAX_BYTES - 2) / 38);
        List<Integer> percents = new ArrayList<>();
        for (int i = 0; i < kept.size(); i++)
            percents.add(kept.pressure(i).percent);
        for (int i = items - kept.size(); i < items; i++)
            assertThat(percents).contains(i);
        assertThat(ReplicaPressure.droppedItems()).isEqualTo(dropped + items - kept.size());

        // as many as fit are all kept
        ReplicaPressure full = new ReplicaPressure();
        for (int i = 0; i < kept.size(); i++)
            full.add(table, new Index.ReportedPressure(SLICE, i), "test");
        assertThat(ReplicaPressure.deserialize(full.serialize(), partitioner(table)).size()).isEqualTo(kept.size());
        assertThat(ReplicaPressure.droppedItems()).isEqualTo(dropped + items - kept.size());
    }

    @Test
    public void valueKeepsTheSlicesThatAreNotServedFirst() throws Throwable
    {
        createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        ReplicaPressure pressure = new ReplicaPressure();
        for (int i = 0; i < 100; i++)
            pressure.add(table, new Index.ReportedPressure(SLICE, 100 + i), "test");
        for (int percent : new int[]{ 0, 1 })
            pressure.add(table, new Index.ReportedPressure(SLICE, percent, false, false), "test");

        ReplicaPressure kept = ReplicaPressure.deserialize(pressure.serialize(), partitioner(table));

        assertThat(kept.size()).isLessThan(100);
        for (int i = 0; i < kept.size(); i++)
        {
            assertThat(kept.pressure(i).servesReads).isEqualTo(i >= 2);
            // then the highest percents
            assertThat(kept.pressure(i).percent).isEqualTo(i < 2 ? 1 - i : 201 - i);
        }
    }

    @Test
    public void parameterSurvivesTheMessagingVersionsBesideTheSensors() throws Throwable
    {
        createTableWithIndex(PressureIndex.class);
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        InetAddressAndPort replica = InetAddressAndPort.getByName("127.0.0.5");
        // a sensor in the same map of custom parameters
        Message<NoPayload> answer = Message.builder(Verb.ECHO_RSP, NoPayload.noPayload)
                                           .from(replica)
                                           .withId(1)
                                           .withCustomParam("WRITE_BYTES_REQUEST", SensorsCustomParams.sensorValueAsBytes(5))
                                           .withCustomParam(ReplicaPressure.PARAM, value(table, 75))
                                           .build();
        for (int version : Arrays.asList(MessagingService.minimum_version, MessagingService.current_version))
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                Message.serializer.serialize(answer, out, version);
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                {
                    Message<?> received = Message.serializer.deserialize(in, replica, version);
                    assertThat(received.header.customParams().get(ReplicaPressure.PARAM)).isEqualTo(value(table, 75));
                    assertThat(SensorsCustomParams.sensorValueFromInternodeResponse(received, "WRITE_BYTES_REQUEST"))
                        .isEqualTo(5.0);
                    assertPressure(received, table.id, 75);
                }
            }
        }
    }

    private <T extends StubIndex> T createTableWithIndex(Class<T> indexClass) throws Throwable
    {
        createTable("CREATE TABLE %s (k text PRIMARY KEY, val text, other text)");
        return indexClass.cast(createIndexOn(getCurrentColumnFamilyStore(), indexClass));
    }

    private Index createIndexOn(ColumnFamilyStore cfs, Class<? extends Index> indexClass) throws Throwable
    {
        return createIndexOn(cfs, "val", indexClass);
    }

    private Index createIndexOn(ColumnFamilyStore cfs, String column, Class<? extends Index> indexClass) throws Throwable
    {
        String name = createIndex(KEYSPACE, "CREATE CUSTOM INDEX ON " + KEYSPACE + '.' + cfs.name
                                            + '(' + column + ") USING '" + indexClass.getName() + "'");
        return cfs.indexManager.getIndex(cfs.metadata().indexes.get(name).get());
    }

    private void write(ColumnFamilyStore cfs)
    {
        MutationVerbHandler.instance.doVerb(Message.builder(Verb.MUTATION_REQ, mutation(cfs)).build());
    }

    private static Mutation mutation(ColumnFamilyStore cfs)
    {
        return new RowUpdateBuilder(cfs.metadata(), 0, "0").add("val", "0").build();
    }

    private static PartitionUpdate update(Mutation mutation)
    {
        return mutation.getPartitionUpdates().iterator().next();
    }

    private static Function<TableId, IPartitioner> partitioner(TableMetadata table)
    {
        return id -> id.equals(table.id) ? table.partitioner : null;
    }

    private static byte[] value(TableMetadata table, int percent) throws IOException
    {
        ReplicaPressure pressure = new ReplicaPressure();
        pressure.add(table, new Index.ReportedPressure(SLICE, percent), "test");
        return pressure.serialize();
    }

    /** @return the fields of an item of {@link #SLICE}, without its length */
    private static byte[] item(TableId table, int percent, boolean refuse, boolean serves) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            table.serialize(out);
            for (Token token : Arrays.asList(SLICE.left, SLICE.right))
            {
                out.writeUnsignedVInt32(8);
                out.writeLong(token.getLongValue());
            }
            out.writeUnsignedVInt32(percent);
            out.writeBoolean(refuse);
            out.writeBoolean(serves);
            return out.toByteArray();
        }
    }

    /** @return the value of one item with another count of items */
    private static byte[] withCount(byte[] value, int count) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(value); DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(in.readUnsignedByte());
            in.readUnsignedVInt32();
            out.writeUnsignedVInt32(count);
            byte[] rest = new byte[in.available()];
            in.readFully(rest);
            out.write(rest);
            return out.toByteArray();
        }
    }

    private static Message<NoPayload> answer(InetAddressAndPort replica, long id, byte[] value)
    {
        return Message.builder(Verb.ECHO_RSP, NoPayload.noPayload)
                      .from(replica)
                      .withId(id)
                      .withCustomParam(ReplicaPressure.PARAM, value)
                      .build();
    }

    private Message<?> lastAnswer()
    {
        assertThat(sent).isNotEmpty();
        return sent.get(sent.size() - 1);
    }

    private static ReplicaPressure read(Message<?> answer) throws IOException
    {
        assertThat(answer.header.customParams()).containsKey(ReplicaPressure.PARAM);
        return ReplicaPressure.deserialize(answer.header.customParams().get(ReplicaPressure.PARAM), id -> MURMUR3);
    }

    private static void assertPressure(Message<?> answer, TableId table, int percent) throws IOException
    {
        ReplicaPressure pressure = read(answer);
        assertThat(pressure.size()).isEqualTo(1);
        assertThat(pressure.table(0)).isEqualTo(table);
        assertThat(pressure.pressure(0).slice).isEqualTo(SLICE);
        assertThat(pressure.pressure(0).percent).isEqualTo(percent);
    }

    private static void assertNoPressure(Message<?> answer)
    {
        if (answer.header.customParams() != null)
            assertThat(answer.header.customParams()).doesNotContainKey(ReplicaPressure.PARAM);
    }

    /** An index that reports pressure: the one set by the test, or it throws the failure set by the test. */
    public static class PressureIndex extends StubIndex
    {
        volatile Index.ReportedPressure reported;
        volatile RuntimeException failure;

        public PressureIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean reportsPressure()
        {
            return true;
        }

        @Override
        public ReportedPressure reportedPressure(PartitionUpdate update)
        {
            super.reportedPressure(update);
            if (failure != null)
                throw failure;
            return reported;
        }

        @Override
        public void onReplicaPressure(InetAddressAndPort replica, ReportedPressure pressure)
        {
            super.onReplicaPressure(replica, pressure);
            if (failure != null)
                throw failure;
        }
    }

    /** A token of another kind than those of the partitioner of the table. */
    private static class NotALongToken extends LongToken
    {
        NotALongToken()
        {
            super(30);
        }
    }
}
