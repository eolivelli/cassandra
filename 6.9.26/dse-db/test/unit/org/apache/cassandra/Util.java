package org.apache.cassandra;
/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

import java.io.Closeable;
import java.io.EOFException;
import java.io.File;
import java.io.IOError;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import com.google.common.base.Function;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Maps;

import org.apache.commons.lang3.StringUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.TPC;
import org.apache.cassandra.concurrent.TPCTaskType;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.*;
import org.apache.cassandra.db.Directories.DataDirectory;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.Regrader;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.*;
import org.apache.cassandra.db.rows.*;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.schema.*;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CounterId;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Reducer;
import org.apache.cassandra.utils.flow.Flow;
import org.apache.cassandra.utils.flow.Threads;
import org.apache.cassandra.utils.time.ApolloTime;

import com.datastax.bdp.db.nodes.LocalInfo;
import com.datastax.bdp.db.nodes.Nodes;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.SSTableWriterCreationHelper;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class Util
{
    private static final Logger logger = LoggerFactory.getLogger(Util.class);

    private static List<UUID> hostIdPool = new ArrayList<>();

    public static IPartitioner testPartitioner()
    {
        return DatabaseDescriptor.getPartitioner();
    }

    public static DecoratedKey dk(String key)
    {
        return testPartitioner().decorateKey(ByteBufferUtil.bytes(key));
    }

    public static DecoratedKey dk(String key, AbstractType<?> type)
    {
        return testPartitioner().decorateKey(type.fromString(key));
    }

    public static DecoratedKey dk(ByteBuffer key)
    {
        return testPartitioner().decorateKey(key);
    }

    public static PartitionPosition rp(String key)
    {
        return rp(key, testPartitioner());
    }

    public static PartitionPosition rp(String key, IPartitioner partitioner)
    {
        return PartitionPosition.ForKey.get(ByteBufferUtil.bytes(key), partitioner);
    }

    public static Clustering clustering(ClusteringComparator comparator, Object... o)
    {
        return comparator.make(o);
    }

    public static Token token(String key)
    {
        return testPartitioner().getToken(ByteBufferUtil.bytes(key));
    }

    public static Range<PartitionPosition> range(String left, String right)
    {
        return new Range<>(rp(left), rp(right));
    }

    public static Range<PartitionPosition> range(IPartitioner p, String left, String right)
    {
        return new Range<>(rp(left, p), rp(right, p));
    }

    //Test helper to make an iterator iterable once
    public static <T> Iterable<T> once(final Iterator<T> source)
    {
        return new Iterable<T>()
        {
            private AtomicBoolean exhausted = new AtomicBoolean();
            public Iterator<T> iterator()
            {
                Preconditions.checkState(!exhausted.getAndSet(true));
                return source;
            }
        };
    }

    public static ByteBuffer getBytes(long v)
    {
        byte[] bytes = new byte[8];
        ByteBuffer bb = ByteBuffer.wrap(bytes);
        bb.putLong(v);
        bb.rewind();
        return bb;
    }

    public static ByteBuffer getBytes(int v)
    {
        byte[] bytes = new byte[4];
        ByteBuffer bb = ByteBuffer.wrap(bytes);
        bb.putInt(v);
        bb.rewind();
        return bb;
    }

    /**
     * Writes out a bunch of mutations for a single column family.
     *
     * @param mutations A group of Mutations for the same keyspace and column family.
     * @return The ColumnFamilyStore that was used.
     */
    public static ColumnFamilyStore writeColumnFamily(List<Mutation> mutations)
    {
        IMutation first = mutations.get(0);
        String keyspaceName = first.getKeyspaceName();
        TableId tableId = first.getTableIds().iterator().next();

        for (Mutation rm : mutations)
            rm.applyUnsafe();

        ColumnFamilyStore store = Keyspace.open(keyspaceName).getColumnFamilyStore(tableId);
        store.forceBlockingFlush();
        return store;
    }

    public static boolean equalsCounterId(CounterId n, ByteBuffer context, int offset)
    {
        return CounterId.wrap(context, context.position() + offset).equals(n);
    }

    /**
     * Creates initial set of nodes and tokens. Nodes are added to StorageService as 'normal'
     */
    public static void createInitialRing(StorageService ss, IPartitioner partitioner, List<Token> endpointTokens,
                                   List<Token> keyTokens, List<InetAddress> hosts, List<UUID> hostIds, int howMany)
        throws UnknownHostException
    {
        // Expand pool of host IDs as necessary
        for (int i = hostIdPool.size(); i < howMany; i++)
            hostIdPool.add(UUID.randomUUID());

        boolean endpointTokenPrefilled = endpointTokens != null && !endpointTokens.isEmpty();
        for (int i = 0; i < howMany; i++)
        {
            if(!endpointTokenPrefilled)
                endpointTokens.add(new Murmur3Partitioner.LongToken(10 * i));
            keyTokens.add(new Murmur3Partitioner.LongToken(10 * i + 5));
            hostIds.add(hostIdPool.get(i));
        }

        for (int i = 0; i < endpointTokens.size(); i++)
        {
            InetAddress ep = InetAddress.getByName("127.0.0." + String.valueOf(i + 1));
            final Set<Token> tokens = Collections.singleton(endpointTokens.get(i));
            Gossiper.instance.initializeNodeUnsafe(ep, hostIds.get(i), 1, ImmutableMap.of(ApplicationState.TOKENS, new VersionedValue.VersionedValueFactory(partitioner).tokens(tokens)),
                    () -> ss.onChange(ep,
                            ApplicationState.STATUS,
                            new VersionedValue.VersionedValueFactory(partitioner).normal(tokens)));
            hosts.add(ep);
        }

        // check that all nodes are in token metadata
        for (int i = 0; i < endpointTokens.size(); ++i)
            assertTrue(ss.getTokenMetadata().isMember(hosts.get(i)));
    }

    public static Future<?> compactAll(ColumnFamilyStore cfs, int gcBefore)
    {
        List<Descriptor> descriptors = new ArrayList<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            descriptors.add(sstable.descriptor);
        return CompactionManager.instance.submitUserDefined(cfs, descriptors, gcBefore);
    }

    public static void compact(ColumnFamilyStore cfs, Collection<SSTableReader> sstables)
    {
        int gcBefore = cfs.gcBefore(ApolloTime.systemClockSecondsAsInt());
        Collection<AbstractCompactionTask> tasks = cfs.getCompactionStrategy().getUserDefinedTasks(sstables, gcBefore);
        for (AbstractCompactionTask task : tasks)
            task.execute();
    }

    /**
     * Perform full compaction, everything in the given CFS to one file. Unlike major compaction, this must also compact
     * non-overlapping files, and should try to not split output.
     */
    public static void forceFullCompaction(ColumnFamilyStore cfs, int timeoutInSeconds)
    {
        FBUtilities.await(
                CompactionManager.instance.submitUserDefined(cfs,
                        cfs.getLiveSSTables()
                                .stream()
                                .map(s -> s.getDescriptor())
                                .collect(Collectors.toList()),
                        FBUtilities.nowInSeconds()),
                Duration.ofSeconds(timeoutInSeconds));
    }

    public static void expectEOF(Callable<?> callable)
    {
        expectException(callable, EOFException.class);
    }

    public static void expectException(Callable<?> callable, Class<?> exception)
    {
        boolean thrown = false;

        try
        {
            callable.call();
        }
        catch (Throwable e)
        {
            assert e.getClass().equals(exception) : e.getClass().getName() + " is not " + exception.getName();
            thrown = true;
        }

        assert thrown : exception.getName() + " not received";
    }

    public static AbstractReadCommandBuilder.SinglePartitionBuilder cmd(ColumnFamilyStore cfs, Object... partitionKey)
    {
        return new AbstractReadCommandBuilder.SinglePartitionBuilder(cfs, makeKey(cfs.metadata(), partitionKey));
    }

    public static AbstractReadCommandBuilder.PartitionRangeBuilder cmd(ColumnFamilyStore cfs)
    {
        return new AbstractReadCommandBuilder.PartitionRangeBuilder(cfs);
    }

    public static SSTableReader writeSSTable(ColumnFamilyStore cfs, int minPartitions)
    {
        return writeSSTable(cfs, minPartitions * 5, 1);
    }

    public static SSTableReader writeSSTable(ColumnFamilyStore cfs, int partitionCount, int clusteringCount)
    {
        return Iterables.getFirst(writeSSTables(cfs, 1, partitionCount, clusteringCount, 1000), null);
    }

    public static Set<SSTableReader> writeSSTables(ColumnFamilyStore cfs, int fileCount, int partitionCount, int clusteringCount, int maxCellSize)
    {
        int i = 0;
        Set<SSTableReader> result = new LinkedHashSet<>();
        for (int f = 0; f < fileCount; f++)
        {
            File dir = cfs.getDirectories().getDirectoryForNewSSTables();
            Descriptor desc = cfs.newSSTableDescriptor(dir);
            TreeMap<DecoratedKey, PartitionUpdate> partitions = Maps.newTreeMap();
            int end = f == fileCount - 1 ? partitionCount : ((f + 1) * partitionCount) / fileCount;
            for (; i < end; i++)
            {
                DecoratedKey dk = Util.dk(ByteBufferUtil.bytesToHex(ByteBufferUtil.bytes(i)));
                UpdateBuilder builder = UpdateBuilder.create(cfs.metadata(), dk);
                for (int j = 0; j < clusteringCount; j++)
                {
                    builder.newRow(Integer.toString(j)).add("val", maxCellSize > 0 ? randomBytesAscii(j, maxCellSize) : ByteBufferUtil.EMPTY_BYTE_BUFFER);
                }
                partitions.put(dk, builder.build());
            }
            try (final SSTableTxnWriter writer = SSTableTxnWriter.create(cfs, desc, SSTableWriterCreationHelper.forTest(cfs.metadata, 0)))
            {
                for (PartitionUpdate upd : partitions.values())
                {
                    writer.append(upd.unfilteredIterator());
                }
                result.addAll(writer.finish(true));
            }
        }
        return result;
    }

    public static void testSSTables(SSTableReader original, Collection<Range<Token>> ranges, Collection<SSTableReader> toTest, int expectedPartitions)
    {
        LinkedList<SSTableReader> sorted = new LinkedList<>(toTest);
        Collections.sort(sorted, (l, r) -> l.first.compareTo(r.first));

        int idx = 0;
        int scannedPartitions = 0;
        ISSTableScanner originalScanner = original.getScanner(ranges);
        ISSTableScanner testedScanner = sorted.get(idx).getScanner();
        while (originalScanner.hasNext())
        {
            scannedPartitions++;
            if (scannedPartitions > expectedPartitions)
                break;

            if (!testedScanner.hasNext())
                testedScanner = sorted.get(++idx).getScanner();

            UnfilteredRowIterator originalRowIt = originalScanner.next();
            UnfilteredRowIterator testedRowIt = testedScanner.next();
            assertTrue(sameContent(originalRowIt, testedRowIt));
        }
        assertFalse(testedScanner.hasNext());
        assertEquals(expectedPartitions, scannedPartitions);
    }

    public static void testSSTablesAsync(SSTableReader original, Collection<Range<Token>> ranges, Collection<SSTableReader> toTest)
    {
        LinkedList<SSTableReader> sorted = new LinkedList<>(toTest);
        Collections.sort(sorted, (l, r) -> l.first.compareTo(r.first));

        Flow<FlowableUnfilteredPartition> originalScanner = original.getAsyncScanner(ranges)
                .lift(Threads.requestOnCore(0, TPCTaskType.UNKNOWN));
        Flow<FlowableUnfilteredPartition> testedScanner = Flow.fromIterable(sorted)
                                                              .flatMap(SSTableReader::getAsyncScanner)
                                                              .lift(Threads.requestOnCore(0, TPCTaskType.UNKNOWN));

        String diff = null;
        try
        {
            diff = Flow.merge(ImmutableList.of(originalScanner, testedScanner),
                              (p1, p2) -> p1.partitionKey().compareTo(p2.partitionKey()),
                              new Reducer<FlowableUnfilteredPartition, Flow<String>>()
                       {
                           FlowableUnfilteredPartition[] partitions = new FlowableUnfilteredPartition[2];

                           public void onKeyChange()
                           {
                               Arrays.fill(partitions, null);
                           }

                           public void reduce(int idx, FlowableUnfilteredPartition current)
                           {
                               partitions[idx] = current;
                           }

                           public Flow<String> getReduced()
                           {
                               return diffAsyncPartitions(partitions[0], partitions[1]);
                           }
                       })
                       .flatMap(x -> x)
                       .reduceBlocking("", String::concat);
        }
        catch (Exception e)
        {
            throw Throwables.propagate(e);
        }

        assertEquals("", diff);
    }

    private static Flow<String> diffAsyncPartitions(FlowableUnfilteredPartition a, FlowableUnfilteredPartition b)
    {
        if (a == null)
            return Flow.just("\nMissing partition " + b.partitionKey());
        else if (b == null)
            return Flow.just("\nUnexpected partition " + a.partitionKey());

        TableMetadata metadata = a.metadata();
        Flow<String> dataDiff = Flow.merge(ImmutableList.of(a.content(), b.content()),
                              metadata.comparator,
                              new Reducer<Unfiltered, String>() {
                                  Unfiltered[] unfiltereds = new Unfiltered[2];

                                  public void onKeyChange()
                                  {
                                      Arrays.fill(unfiltereds, null);
                                  }

                                  public void reduce(int idx, Unfiltered current)
                                  {
                                      unfiltereds[idx] = current;
                                  }

                                  public String getReduced()
                                  {
                                      if (Objects.equals(unfiltereds[0], unfiltereds[1]))
                                          return null;
                                      return "\n" + unfiltereds[0].toString(metadata) + " vs " + unfiltereds[1].toString(metadata);
                                  }
                              });

        String partitionLevel = "";
        if (!a.partitionLevelDeletion().equals(b.partitionLevelDeletion()))
            partitionLevel += "\n" + a.partitionLevelDeletion() + " vs " + b.partitionLevelDeletion();

        return dataDiff.reduce(partitionLevel, String::concat);
    }


    public static ByteBuffer randomBytes(int i, int size)
    {
        byte[] bytes = new byte[size + 4];
        ThreadLocalRandom.current().nextBytes(bytes);
        ByteBuffer r = ByteBuffer.wrap(bytes);
        r.putInt(0, i);
        return r;
    }

    public static ByteBuffer randomBytesAscii(int i, int size)
    {
        byte[] bytes = new byte[size + 4];
        for (int c = 0; c < bytes.length; ++c)
            bytes[c] = (byte) ThreadLocalRandom.current().nextInt(32, 128);
        byte[] index = String.format("%010d", i).getBytes(StandardCharsets.US_ASCII);
        ByteBuffer r = ByteBuffer.wrap(bytes);
        r.put(index);
        return r;
    }

    static DecoratedKey makeKey(TableMetadata metadata, Object... partitionKey)
    {
        if (partitionKey.length == 1 && partitionKey[0] instanceof DecoratedKey)
            return (DecoratedKey)partitionKey[0];

        ByteBuffer key = metadata.partitionKeyAsClusteringComparator().make(partitionKey).serializeAsPartitionKey();
        return metadata.partitioner.decorateKey(key);
    }

    public static void assertEmptyUnfiltered(ReadCommand command)
    {
        List<Partition> res = getAllUnfiltered(command);
        if (!res.isEmpty())
            throw new AssertionError("Expected no results for query " + command.toCQLString() + " but got key " + command.metadata().partitionKeyType.getString(res.get(0).partitionKey().getKey()));
    }

    public static void assertEmpty(ReadCommand command)
    {
        try (PartitionIterator iterator = command.executeInternalForTests())
        {
            if (iterator.hasNext())
            {
                try (RowIterator partition = iterator.next())
                {
                    throw new AssertionError("Expected no results for query " + command.toCQLString() + " but got key " + command.metadata().partitionKeyType.getString(partition.partitionKey().getKey()));
                }
            }
        }
    }

    public static List<Partition> getAllUnfiltered(ReadCommand command)
    {
        return ImmutableArrayBackedPartition.create(command.executeLocally()).toList().blockingSingle();
    }

    public static List<FilteredPartition> getAll(ReadCommand command)
    {
        List<FilteredPartition> results = new ArrayList<>();
        try (PartitionIterator iterator = command.executeInternalForTests())
        {
            while (iterator.hasNext())
            {
                try (RowIterator partition = iterator.next())
                {
                    results.add(FilteredPartition.create(partition));
                }
            }
        }
        return results;
    }

    public static Row getOnlyRowUnfiltered(ReadCommand cmd)
    {
        try (UnfilteredPartitionIterator iterator = cmd.executeForTests())
        {
            assert iterator.hasNext() : "Expecting one row in one partition but got nothing";
            try (UnfilteredRowIterator partition = iterator.next())
            {
                assert !iterator.hasNext() : "Expecting a single partition but got more";

                assert partition.hasNext() : "Expecting one row in one partition but got an empty partition";
                Row row = ((Row)partition.next());
                assert !partition.hasNext() : "Expecting a single row but got more";
                return row;
            }
        }
    }

    public static Row getOnlyRow(ReadCommand cmd)
    {
        try (PartitionIterator iterator = cmd.executeInternalForTests())
        {
            Row row;
            assert iterator.hasNext() : "Expecting one row in one partition but got nothing";
            try (RowIterator partition = iterator.next())
            {
                assert partition.hasNext() : "Expecting one row in one partition but got an empty partition";
                row = partition.next();
                assert !partition.hasNext() : "Expecting a single row but got more";
            }

            assert !iterator.hasNext() : "Expecting a single partition but got more";
            return row;
        }
    }

    public static Partition getOnlyPartitionUnfiltered(ReadCommand cmd)
    {
        try (UnfilteredPartitionIterator iterator = cmd.executeForTests())
        {
            Partition ret;
            assert iterator.hasNext() : "Expecting a single partition but got nothing";
            try (UnfilteredRowIterator partition = iterator.next())
            {
                ret = ImmutableArrayBackedPartition.create(partition);
            }

            assert !iterator.hasNext() : "Expecting a single partition but got more";
            return ret;
        }
    }

    public static FilteredPartition getOnlyPartition(ReadCommand cmd)
    {
        try (PartitionIterator iterator = cmd.executeInternalForTests())
        {
            FilteredPartition ret;
            assert iterator.hasNext() : "Expecting a single partition but got nothing";
            try (RowIterator partition = iterator.next())
            {
                ret = FilteredPartition.create(partition);
            }

            assert !iterator.hasNext() : "Expecting a single partition but got more";
            return ret;
        }
    }

    public static UnfilteredRowIterator apply(Mutation mutation)
    {
        mutation.apply();
        assert mutation.getPartitionUpdates().size() == 1;
        return mutation.getPartitionUpdates().iterator().next().unfilteredIterator();
    }

    public static Cell cell(ColumnFamilyStore cfs, Row row, String columnName)
    {
        ColumnMetadata def = cfs.metadata().getColumn(ByteBufferUtil.bytes(columnName));
        assert def != null;
        return row.getCell(def);
    }

    public static Row row(Partition partition, Object... clustering)
    {
        return partition.getRow(partition.metadata().comparator.make(clustering));
    }

    public static void assertCellValue(Object value, ColumnFamilyStore cfs, Row row, String columnName)
    {
        Cell cell = cell(cfs, row, columnName);
        assert cell != null : "Row " + row.toString(cfs.metadata()) + " has no cell for " + columnName;
        assertEquals(value, cell.column().type.compose(cell.value()));
    }

    public static void consume(UnfilteredRowIterator iter)
    {
        try (UnfilteredRowIterator iterator = iter)
        {
            while (iter.hasNext())
                iter.next();
        }
    }

    public static Flow<DecoratedKey> nonEmptyKeys(FlowablePartitionBase partition)
    {
        if (!partition.staticRow().isEmpty() || !partition.partitionLevelDeletion().isLive())
            return Flow.just(partition.partitionKey());

        return partition.content().take(1).map(x -> partition.partitionKey());
    }

    public static long size(Flow<FlowableUnfilteredPartition> partitions, int nowInSec)
    {
        try
        {
            return FlowablePartitions.filterAndSkipEmpty(partitions, nowInSec)
                                     .countBlocking();
        }
        catch (Exception e)
        {
            throw Throwables.propagate(e);
        }
    }

    public static int size(PartitionIterator iter)
    {
        int size = 0;
        while (iter.hasNext())
        {
            ++size;
            iter.next().close();
        }
        return size;
    }

    public static boolean equal(UnfilteredRowIterator a, UnfilteredRowIterator b)
    {
        return Objects.equals(a.columns(), b.columns())
            && Objects.equals(a.stats(), b.stats())
            && sameContent(a, b);
    }

    // Test equality of the iterators, but without caring too much about the "metadata" of said iterator. This is often
    // what we want in tests. In particular, the columns() reported by the iterators will sometimes differ because they
    // are a superset of what the iterator actually contains, and depending on the method used to get each iterator
    // tested, one may include a defined column the other don't while there is not actual content for that column.
    public static boolean sameContent(UnfilteredRowIterator a, UnfilteredRowIterator b)
    {
        return Objects.equals(a.metadata(), b.metadata())
            && Objects.equals(a.isReverseOrder(), b.isReverseOrder())
            && Objects.equals(a.partitionKey(), b.partitionKey())
            && Objects.equals(a.partitionLevelDeletion(), b.partitionLevelDeletion())
            && Objects.equals(a.staticRow(), b.staticRow())
            && Iterators.elementsEqual(a, b);
    }

    public static boolean sameContent(Mutation a, Mutation b)
    {
        if (!a.key().equals(b.key()) || !a.getTableIds().equals(b.getTableIds()))
            return false;

        for (PartitionUpdate update : a.getPartitionUpdates())
        {
            if (!sameContent(update.unfilteredIterator(), b.getPartitionUpdate(update.metadata()).unfilteredIterator()))
                return false;
        }
        return true;
    }

    // moved & refactored from KeyspaceTest in < 3.0
    public static void assertColumns(Row row, String... expectedColumnNames)
    {
        Iterator<Cell> cells = row == null ? Collections.emptyIterator() : row.cells().iterator();
        String[] actual = Iterators.toArray(Iterators.transform(cells, new Function<Cell, String>()
        {
            public String apply(Cell cell)
            {
                return cell.column().name.toString();
            }
        }), String.class);

        assert Arrays.equals(actual, expectedColumnNames)
        : String.format("Columns [%s])] is not expected [%s]",
                        ((row == null) ? "" : row.columns().toString()),
                        StringUtils.join(expectedColumnNames, ","));
    }

    public static void assertColumn(TableMetadata cfm, Row row, String name, String value, long timestamp)
    {
        Cell cell = row.getCell(cfm.getColumn(new ColumnIdentifier(name, true)));
        assertColumn(cell, value, timestamp);
    }

    public static void assertColumn(Cell cell, String value, long timestamp)
    {
        assertNotNull(cell);
        assertEquals(0, ByteBufferUtil.compareUnsigned(cell.value(), ByteBufferUtil.bytes(value)));
        assertEquals(timestamp, cell.timestamp());
    }

    public static void assertClustering(TableMetadata cfm, Row row, Object... clusteringValue)
    {
        assertEquals(row.clustering().size(), clusteringValue.length);
        assertEquals(0, cfm.comparator.compare(row.clustering(), cfm.comparator.make(clusteringValue)));
    }

    public static PartitionerSwitcher switchPartitioner(IPartitioner p)
    {
        return new PartitionerSwitcher(p);
    }

    public static class PartitionerSwitcher implements AutoCloseable
    {
        final IPartitioner oldP;
        final IPartitioner newP;

        public PartitionerSwitcher(IPartitioner partitioner)
        {
            newP = partitioner;
            oldP = StorageService.instance.setPartitionerUnsafe(partitioner);
        }

        public void close()
        {
            IPartitioner p = StorageService.instance.setPartitionerUnsafe(oldP);
            assert p == newP;
        }
    }

    public static void spinAssertEquals(Object expected, Supplier<Object> s, int timeoutInSeconds)
    {
        long start = ApolloTime.millisSinceStartup();
        while (ApolloTime.millisSinceStartupDelta(start) < TimeUnit.SECONDS.toMillis(timeoutInSeconds))
        {
            if (s.get().equals(expected))
                break;
            Thread.yield();
        }
        assertEquals(expected, s.get());
    }

    public static void joinThread(Thread thread) throws InterruptedException
    {
        thread.join(10000);
    }

    public static AssertionError runCatchingAssertionError(Runnable test)
    {
        try
        {
            test.run();
            return null;
        }
        catch (AssertionError e)
        {
            return e;
        }
    }

    /**
     * Wrapper function used to run a test that can sometimes flake for uncontrollable reasons.
     *
     * If the given test fails on the first run, it is executed the given number of times again, expecting all secondary
     * runs to succeed. If they do, the failure is understood as a flake and the test is treated as passing.
     *
     * Do not use this if the test is deterministic and its success is not influenced by external factors (such as time,
     * selection of random seed, network failures, etc.). If the test can be made independent of such factors, it is
     * probably preferable to do so rather than use this method.
     *
     * @param test The test to run.
     * @param rerunsOnFailure How many times to re-run it if it fails. All reruns must pass.
     * @param message Message to send to System.err on initial failure.
     */
    public static void flakyTest(Runnable test, int rerunsOnFailure, String message)
    {
        AssertionError e = runCatchingAssertionError(test);
        if (e == null)
            return;     // success

        logger.info("Test failed. {}", message, e);
        logger.info("Re-running {} times to verify it isn't failing more often than it should.", rerunsOnFailure);

        int rerunsFailed = 0;
        for (int i = 0; i < rerunsOnFailure; ++i)
        {
            AssertionError t = runCatchingAssertionError(test);
            if (t != null)
            {
                ++rerunsFailed;
                e.addSuppressed(t);

                logger.debug("Test failed again, total num failures: {}", rerunsFailed, t);
            }
        }
        if (rerunsFailed > 0)
        {
            logger.error("Test failed in {} of the {} reruns.", rerunsFailed, rerunsOnFailure);
            throw e;
        }

        logger.info("All reruns succeeded. Failure treated as flake.");
    }

    // for use with Optional in tests, can be used as an argument to orElseThrow
    public static Supplier<AssertionError> throwAssert(final String message)
    {
        return () -> new AssertionError(message);
    }

    public static class UnfilteredSource extends AbstractUnfilteredRowIterator implements UnfilteredRowIterator
    {
        Iterator<Unfiltered> content;

        public UnfilteredSource(TableMetadata metadata, DecoratedKey partitionKey, Row staticRow, Iterator<Unfiltered> content)
        {
            super(metadata,
                  partitionKey,
                  DeletionTime.LIVE,
                  metadata.regularAndStaticColumns(),
                  staticRow != null ? staticRow : Rows.EMPTY_STATIC_ROW,
                  false,
                  EncodingStats.NO_STATS);
            this.content = content;
        }

        @Override
        protected Unfiltered computeNext()
        {
            return content.hasNext() ? content.next() : endOfData();
        }
    }

    public static Flow<FlowableUnfilteredPartition> executeLocally(PartitionRangeReadCommand command,
                                                                   ColumnFamilyStore cfs,
                                                                   ReadExecutionController controller)
    {
        return command.queryStorage(cfs, controller);
    }

    public static Closeable markDirectoriesUnwriteable(ColumnFamilyStore cfs)
    {
        try
        {
            for ( ; ; )
            {
                DataDirectory dir = cfs.getDirectories().getWriteableLocation(1);
                BlacklistedDirectories.maybeMarkUnwritable(cfs.getDirectories().getLocationForDisk(dir));
            }
        }
        catch (IOError e)
        {
            // Expected -- marked all directories as unwritable
        }
        return () -> BlacklistedDirectories.clearUnwritableUnsafe();
    }

    public static boolean getDirectoriesWriteable(ColumnFamilyStore cfs)
    {
        boolean ret = true;
        for (File dir : cfs.getDirectories().getCFDirectories())
            ret &= !BlacklistedDirectories.isUnwritable(dir);

        return ret;
    }

    public static PagingState makeSomePagingState(ProtocolVersion protocolVersion)
    {
        return makeSomePagingState(protocolVersion, 0);
    }

    public static PagingState makeSomePagingState(ProtocolVersion protocolVersion, int remainingInPartition)
    {
        TableMetadata metadata =
                TableMetadata.builder("ks", "tbl")
                        .addPartitionKeyColumn("k", AsciiType.instance)
                        .addClusteringColumn("c1", AsciiType.instance)
                        .addClusteringColumn("c2", Int32Type.instance)
                        .addRegularColumn("myCol", AsciiType.instance)
                        .build();

        ByteBuffer pk = ByteBufferUtil.bytes("someKey");

        ColumnMetadata def = metadata.getColumn(new ColumnIdentifier("myCol", false));
        Clustering c = Clustering.make(ByteBufferUtil.bytes("c1"), ByteBufferUtil.bytes(42));
        Row row = ArrayBackedRow.singleCellRow(c, BufferCell.live(def, 0, ByteBufferUtil.EMPTY_BYTE_BUFFER));
        PagingState.RowMark mark = PagingState.RowMark.create(metadata, row, protocolVersion);
        boolean inclusive = protocolVersion.isGreaterOrEqualTo(ProtocolVersion.DSE_V1);
        return new PagingState(pk, mark, 10, remainingInPartition, inclusive);
    }

    public static void rewriteToFormat(ColumnFamilyStore cfs, SSTableFormat.Type destinationFormat)
    {
        rewriteToFormat(cfs, destinationFormat.info.getLatestVersion(), true, false, false);
    }

    public static void rewriteToFormat(ColumnFamilyStore cfs, Version version, boolean upgrading, boolean keepOriginals, boolean keepGeneration)
    {
        OutputHandler handler = new OutputHandler.SystemOutput(true, true);
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, upgrading ? OperationType.UPGRADE_SSTABLES : OperationType.DOWNGRADE_SSTABLES))
            {
                Regrader regrader = new Regrader(cfs, txn, handler, version);
                regrader.regrade(keepOriginals, keepGeneration);
            }
        }
    }

    /**
     * Reset the startup state and remove the internal caches, this is used exclusively for testing.
     */
    public static void resetStartupBlocking()
    {
        SchemaKeyspace.resetUnsafe();
        Nodes.nodes().resetUnsafe();
        Nodes.local().update(null, LocalInfo::setBootstrapState, true);
    }

    /**
     * Execute each task in parallel using the specified number of threads. Once a task has been executed
     * by all threads, move on to the next task and so on.
     *
     * A fixed thread pool executor service is created before executing the first task, and shutdown
     * once the last task has completed.
     */
    public static void executeInParallelBlocking(int numThreads, Runnable ... tasks) throws InterruptedException
    {
        final ExecutorService executorService = Executors.newFixedThreadPool(numThreads);

        List<Throwable> errors = new ArrayList<>();

        for (Runnable task : tasks)
        {
            final CountDownLatch finished = new CountDownLatch(numThreads);
            AtomicReference<Throwable> err = new AtomicReference<>(null);

            for (int i = 0; i < numThreads; i++)
            {
                executorService.submit(() -> {
                    try
                    {
                        task.run();
                    }
                    catch (Throwable t)
                    {
                        err.compareAndSet(null, t);
                        t.printStackTrace();
                    }
                    finally
                    {
                        finished.countDown();
                    }
                });
            }

            finished.await(1, TimeUnit.MINUTES);
            if(err.get() != null)
                errors.add(err.get());

        }

        executorService.shutdown();
        executorService.awaitTermination(1, TimeUnit.MINUTES);

        for (Throwable err : errors)
            err.printStackTrace();

        assertTrue("Parallel execution failed, search stack trace in logs", errors.isEmpty());
    }

    /**
     * Execute the given task for the specified number of repetitions by submitting the task to the specified
     * executor service. If {@code mixWithTPC}  is true, then half of the executions are on the executor service
     * and half are on the TPC schedulers using TPCTaskType.UNKNOWN.
     */
    public static void executeInParallelBlocking(int numRepetitions,
                                                 Consumer<Integer> task,
                                                 ExecutorService executorService,
                                                 boolean mixWithTPC) throws InterruptedException
    {
        final CountDownLatch finished = new CountDownLatch(numRepetitions);
        AtomicReference<Throwable> err = new AtomicReference<>(null);

        for (int i = 0; i < numRepetitions; i++)
        {
            final int taskNo = i;
            Runnable wrappedTask = (() -> {
                try
                {
                    task.accept(taskNo);
                }
                catch (Throwable t)
                {
                    logger.error("Failed: {}/{}", t.getClass().getName(), t.getMessage(), t);
                    err.compareAndSet(null, t);
                }
                finally
                {
                    finished.countDown();
                }
            });

            if (mixWithTPC && i % 2 == 0)
                TPC.getNextTPCScheduler().forTaskType(TPCTaskType.UNKNOWN).execute(wrappedTask);
            else
                executorService.submit(wrappedTask);
        }

        finished.await(1, TimeUnit.MINUTES);
        assertNull("Parallel execution failed, search stack trace in logs", err.get());
    }

    public static void executeOnTPCBlocking(Runnable task) throws InterruptedException
    {
        final CountDownLatch finished = new CountDownLatch(1);
        AtomicReference<Throwable> err = new AtomicReference<>(null);

        Runnable wrappedTask = (() -> {
            try
            {
                task.run();
            }
            catch (Throwable t)
            {
                logger.error("Failed: {}/{}", t.getClass().getName(), t.getMessage(), t);
                err.compareAndSet(null, t);
            }
            finally
            {
                finished.countDown();
            }
        });

        TPC.getNextTPCScheduler().forTaskType(TPCTaskType.UNKNOWN).execute(wrappedTask);

        finished.await(1, TimeUnit.MINUTES);
        assertNull("Execution on TPC failed, search stack trace in logs", err.get());
    }

    /**
     * Asserts that the specified callable throw an {@code IllegalArgumentException}.
     *
     * @param callable the callable
     * @throws Exception an Exception if the {@code Callable} throw another type of exception
     */
    public static void assertThrowsIllegalArgumentException(Callable<?> callable) throws Exception
    {
        try
        {
            callable.call();
            fail("It was expected to throw a IllegalArgumentException but it didn't");
        }
        catch (IllegalArgumentException e)
        {
        }
    }

    public static UserType makeUDT(String name, Map<String, AbstractType<?>> fields, boolean multicell)
    {
        return makeUDT("ks", name, fields, multicell);
    }

    public static UserType makeUDT(String ks, String name, Map<String, AbstractType<?>> fields, boolean multicell)
    {
        List<FieldIdentifier> fieldNames = new ArrayList<>(fields.size());
        List<AbstractType<?>> fieldTypes = new ArrayList<>(fields.size());
        for (Map.Entry<String, AbstractType<?>> entry : fields.entrySet())
        {
            fieldNames.add(FieldIdentifier.forUnquoted(entry.getKey()));
            fieldTypes.add(entry.getValue());
        }
        return new UserType(ks, UTF8Type.instance.decompose(name), fieldNames, fieldTypes, multicell);
    }

}
