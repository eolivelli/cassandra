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

package org.apache.cassandra.index.json.read;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.Cache;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.OptimizerOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.PathIndexer;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.AppliedBatch;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineSettings;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.FormatVersion;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.lifecycle.TableIndexes;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The range reads of a JSON index on the shards that the test opens, since the index opens none yet. The commands
 * are made from statements; those of a replica go through their serialization.
 */
public class IndexReadsTest extends CQLTester
{
    private static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    private static final LongToken MIN = PARTITIONER.getMinimumToken();
    private static final long HOUR = TimeUnit.HOURS.toNanos(1);
    private static final int ROWS = 60;
    private static final String OTHER_NONCE = "0123456789abcdef0123456789abcdef";
    private static final int MAX_EXACT_BYTES = 16;
    private static final String LONG_PREFIX = "a-long-shared-prefix-";

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private boolean skipValidation;

    private String indexName;
    private JsonIndex index;
    private DocumentSettings documents;
    private final List<IndexShard> shards = new ArrayList<>();
    private final List<IndexShard> closed = new ArrayList<>();
    private volatile boolean shardsOpen = true;
    private TokenIntervals notIndexed = TokenIntervals.NONE;
    private TokenIntervals incomplete = TokenIntervals.NONE;
    private volatile long readBytes = 64L << 20;
    private volatile LongSupplier clock = approxTime::now;
    /** The name of the method of the engine that fails with an I/O error. */
    private volatile String failing;
    /** How many calls of the failing method succeed first. */
    private volatile int failingAfter;
    private final AtomicInteger failingCalls = new AtomicInteger();
    private final AtomicInteger readsInReducedMode = new AtomicInteger();
    private final AtomicInteger openReaders = new AtomicInteger();
    private final AtomicInteger estimates = new AtomicInteger();
    private final List<Integer> windows = new CopyOnWriteArrayList<>();
    private IndexReads reads;
    private final RunningQueries queries = new RunningQueries(approxTime::now, () -> 1024);
    private ShardEngine.Factory factory;

    @Before
    public void createIndexAndShards() throws IOException
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        skipValidation = settings().skip_validation;
        settings().allow_create = true;

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int)");
        indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        IndexView view = index.lifecycle().view();
        // strings longer than this are indexed by their prefix and rechecked
        documents = DocumentSettings.builder()
                                    .limits(view.limits())
                                    .idType(Int32Type.instance)
                                    .maxExactBytes(MAX_EXACT_BYTES)
                                    .build();

        factory = counting(new LuceneShards(engineSettings(), path -> {}, merges()));
        // two shards, cut at token 0
        List<Range<Token>> slices = List.of(new Range<>(MIN, new LongToken(0)), new Range<>(new LongToken(0), MIN));
        for (int id = 0; id < slices.size(); id++)
        {
            Path directory = ShardPaths.shardDirectory(folder.getRoot().toPath(), view.nonce(), 0, id);
            ShardCommitData first = new ShardCommitData(view.nonce(), FormatVersion.V1_0, 0, Map.of(), List.of(), id,
                                                        List.of(), ShardRole.SERVING, slices.get(id), 200, List.of(),
                                                        1, 0);
            shards.add(IndexShard.create(factory, directory, first, PARTITIONER, 100));
        }
        reads = new IndexReads(index, index.lifecycle()::view, this::openShards, () -> clock.getAsLong(), queries);
    }

    @After
    public void closeShards() throws IOException
    {
        try
        {
            // every search left the registry, on every path
            assertThat(queries.running()).isEmpty();
            for (IndexShard shard : shards)
            {
                if (!closed.contains(shard))
                    shard.close();
            }
        }
        finally
        {
            settings().allow_create = allowCreate;
            settings().skip_validation = skipValidation;
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private ReadShards openShards()
    {
        if (!shardsOpen)
            return null;
        return new ReadShards()
        {
            @Override
            public List<IndexShard> shards()
            {
                return shards;
            }

            @Override
            public List<DirectoryViews> views()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public UnbuiltTokens unbuilt()
            {
                return new UnbuiltTokens(notIndexed, incomplete);
            }

            @Override
            public DocumentSettings documentSettings()
            {
                return documents;
            }

            @Override
            public WrittenKeys writtenSinceRefresh(IndexShard shard)
            {
                return (key, token) -> false;
            }

            @Override
            public Future<?> awaitVisible(Predicate<IndexShard> read, long sinceNanos, long deadlineNanos)
            {
                return null;
            }
        };
    }

    private static InMemoryMergeExecutor merges()
    {
        return new InMemoryMergeExecutor(new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return true;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        });
    }

    private EngineSettings engineSettings()
    {
        return new EngineSettings()
        {
            @Override
            public String tableName()
            {
                return KEYSPACE + '.' + currentTable();
            }

            @Override
            public long maxSegmentBytes()
            {
                return 5L << 30;
            }

            @Override
            public int deletesPercentAllowed()
            {
                return 20;
            }

            @Override
            public int purgeMergeThresholdPercent()
            {
                return 10;
            }

            @Override
            public long maxBufferedBytes()
            {
                return 64L << 20;
            }

            @Override
            public long maxReadBytes()
            {
                return readBytes;
            }

            @Override
            public void readInReducedMode()
            {
                readsInReducedMode.incrementAndGet();
            }

            @Override
            public long maxPatternTerms()
            {
                return 10_000_000;
            }

            @Override
            public void patternTermsRead(long terms)
            {
            }
        };
    }

    // the engines count their open readers and the estimates they make

    private ShardEngine.Factory counting(ShardEngine.Factory factory)
    {
        return proxy(ShardEngine.Factory.class, factory, (method, result) -> method.getName().equals("create")
                                                                              ? countingEngine((ShardEngine) result)
                                                                              : result);
    }

    private ShardEngine countingEngine(ShardEngine engine)
    {
        return proxy(ShardEngine.class, engine, (method, result) -> {
            if (!method.getName().equals("acquireReader"))
                return result;
            openReaders.incrementAndGet();
            return countingReader((ShardReader) result);
        });
    }

    private ShardReader countingReader(ShardReader reader)
    {
        AtomicBoolean released = new AtomicBoolean();
        return proxy(ShardReader.class, reader, (method, result) -> {
            if (method.getName().equals("close") && released.compareAndSet(false, true))
                openReaders.decrementAndGet();
            if (method.getName().equals("estimateMatches"))
                estimates.incrementAndGet();
            if (method.getName().equals("search"))
                return proxy(SearchCursor.class, (SearchCursor) result, (m, r) -> r);
            return result;
        });
    }

    private interface AfterCall
    {
        Object after(Method method, Object result);
    }

    private <T> T proxy(Class<T> type, T target, AfterCall after)
    {
        InvocationHandler handler = (proxy, method, args) -> {
            if (method.getName().equals(failing) && failingCalls.incrementAndGet() > failingAfter)
                throw new IOException("Cannot read " + method.getName());
            if (method.getName().equals("search"))
                windows.add(((SearchRequest) args[0]).maxWindowMatches());
            Object result;
            try
            {
                result = method.invoke(target, args);
            }
            catch (InvocationTargetException e)
            {
                throw e.getCause();
            }
            return after.after(method, result);
        };
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{ type }, handler));
    }

    // rows and their documents

    private static ByteBuffer key(int k)
    {
        return Int32Type.instance.decompose(k);
    }

    private static DecoratedKey decorated(int k)
    {
        return PARTITIONER.decorateKey(key(k));
    }

    private IndexShard shardOf(DecoratedKey key)
    {
        for (IndexShard shard : shards)
        {
            if (shard.lastCommit().slice().contains(key.getToken()))
                return shard;
        }
        throw new AssertionError("No shard for " + key);
    }

    /** Writes the row, and its document in its shard. */
    private void write(int k, String json) throws IOException
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, json);
        indexDocument(k, json);
    }

    private void indexDocument(int k, String json) throws IOException
    {
        indexDocument(shardOf(decorated(k)), k, json);
    }

    private void indexDocument(IndexShard shard, int k, String json) throws IOException
    {
        indexDocument(shard, k, json, false);
    }

    private void indexDocument(IndexShard shard, int k, String json, boolean mustRecheck) throws IOException
    {
        DecoratedKey key = decorated(k);
        long token = key.getToken().getLongValue();
        ByteBuffer value = UTF8Type.instance.decompose(json);
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, Long.MAX_VALUE, 0, Long.MAX_VALUE, value), 0,
                                                false);
        DocumentUpdate update = DocumentUpdate.replace(new DocumentBuilder(documents, shard.dedicatedPaths())
                                                       .document(DocumentBuilder.key(key.getKey(), token), stamp, value,
                                                                 mustRecheck, PathIndexer.NONE));
        AppliedBatch applied = shard.engine().apply(List.of(update));
        assertThat(applied.rejections()).isEmpty();
    }

    private void refresh() throws IOException
    {
        for (IndexShard shard : shards)
            shard.engine().refresh();
    }

    private static String document(int k)
    {
        StringBuilder json = new StringBuilder("{\"name\": \"n").append(k % 5).append('"');
        if (k % 7 != 0)
            json.append(", \"age\": ").append(k);
        json.append(", \"tags\": [\"t").append(k % 3).append("\", \"t").append(k % 4).append('"');
        if (k % 5 == 0)
            json.append(", \"t5\"");
        json.append(']');
        json.append(", \"num\": ").append(k % 4 == 0 ? "1" : k % 4 == 1 ? "1.0" : "2");
        if (k % 3 == 0)
            json.append(", \"big\": ").append(k % 2 == 0 ? "9007199254740993" : "9007199254740992");
        json.append(", \"long\": \"").append(LONG_PREFIX).append(k % 3).append('"');
        json.append(", \"address\": {\"city\": \"").append(k % 2 == 0 ? "Rome" : "Paris")
            .append("\", \"zip\": ").append(1000 + k).append('}');
        json.append(", \"flag\": ").append(k % 3 == 0);
        json.append(", \"nested\": [{\"a\": ").append(k % 2).append("}]");
        if (k % 11 == 0)
            json.append(", \"nothing\": null");
        return json.append('}').toString();
    }

    /** The rows of the test: documents, one that is not JSON, and one without a document. */
    private void writeRows() throws IOException
    {
        for (int k = 0; k < ROWS; k++)
            write(k, document(k));
        // as a document written while validation was off
        settings().skip_validation = true;
        write(ROWS, "not json");
        settings().skip_validation = skipValidation;
        execute("INSERT INTO %s (k, other) VALUES (?, 1)", ROWS + 1);
        refresh();
    }

    // commands and searches

    private String select(String expression)
    {
        return "SELECT * FROM %s WHERE expr(" + indexName + ", '" + expression + "')";
    }

    /**
     * @return the range read of the statement; for a filter that gives the keys of its rows, which the statement reads
     * instead, the range read of the same filter
     */
    private PartitionRangeReadCommand command(String expression)
    {
        ClientState state = ClientState.forInternalCalls();
        String text = formatQuery(select(expression));
        SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(text, state);
        ReadQuery query = statement.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
        if (query instanceof PartitionRangeReadCommand)
            return (PartitionRangeReadCommand) query;
        TableMetadata table = currentTableMetadata();
        return PartitionRangeReadCommand.create(table,
                                                FBUtilities.nowInSeconds(),
                                                ColumnFilter.all(table),
                                                statement.getRowFilter(QueryOptions.DEFAULT, state),
                                                DataLimits.NONE,
                                                DataRange.allData(table.partitioner));
    }

    /** The command as a replica reads it from a message. */
    private static <T extends ReadCommand> T received(T command) throws IOException
    {
        @SuppressWarnings("unchecked")
        T read = (T) received(serialized(command));
        return read;
    }

    private static byte[] serialized(ReadCommand command) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, MessagingService.current_version);
            return out.toByteArray();
        }
    }

    private static ReadCommand received(byte[] message) throws IOException
    {
        return ReadCommand.serializer.deserialize(new DataInputBuffer(message), MessagingService.current_version);
    }

    private static RowFilter.CustomExpression expressionOf(ReadCommand command)
    {
        return (RowFilter.CustomExpression) command.rowFilter().root().expressions().get(0);
    }

    private List<Integer> search(ReadCommand command)
    {
        return search(reads, command, Integer.MAX_VALUE);
    }

    private static List<Integer> search(IndexReads reads, ReadCommand command, int limit)
    {
        return search(reads, command, null, limit);
    }

    private static List<Integer> search(IndexReads reads,
                                        ReadCommand command,
                                        @Nullable IndexReadRequest request,
                                        int limit)
    {
        Index.QueryPlan plan = reads.queryPlanFor(command.rowFilter(), false);
        assertThat(plan).isNotNull();
        List<Integer> keys = new ArrayList<>();
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = plan.searcherFor(command, request).search(controller))
        {
            while (keys.size() < limit && partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    keys.add(Int32Type.instance.compose(partition.partitionKey().getKey()));
                }
            }
        }
        return keys;
    }

    /**
     * @return the keys of the rows whose documents the matcher accepts, in the order of the ring
     */
    private List<Integer> expected(ReadCommand command, Predicate<DecoratedKey> inRanges)
    {
        JsonMatcher matcher = new JsonMatcher(((JsonExpression) expressionOf(command)).ids());
        List<DecoratedKey> matching = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT k, doc FROM %s"))
        {
            DecoratedKey key = decorated(row.getInt("k"));
            ByteBuffer document = row.has("doc") ? row.getBytes("doc") : null;
            if (inRanges.test(key) && matcher.matches(key.getKey(), document, () -> false))
                matching.add(key);
        }
        matching.sort(Comparator.naturalOrder());
        List<Integer> keys = new ArrayList<>();
        for (DecoratedKey key : matching)
            keys.add(Int32Type.instance.compose(key.getKey()));
        return keys;
    }

    private List<Integer> expected(ReadCommand command)
    {
        return expected(command, key -> true);
    }

    private static ByteBuffer text(String expression)
    {
        return ByteBuffer.wrap(expression.getBytes(StandardCharsets.UTF_8));
    }

    private ByteBuffer encoded(String expression) throws Exception
    {
        return ReplicaExpression.encode(index.lifecycle().view().nonce(), List.of(), text(expression));
    }

    // the tests

    @Test
    public void testFilterOfEachKind() throws Exception
    {
        writeRows();
        String[] filters = { "{}",
                             "{\"filter\": {}}",
                             "{\"filter\": {\"name\": \"n1\"}}",
                             "{\"filter\": {\"age\": {\"$gte\": 10, \"$lt\": 20}}}",
                             "{\"filter\": {\"age\": {\"$gt\": 40}}}",
                             "{\"filter\": {\"name\": {\"$in\": [\"n1\", \"n3\"]}}}",
                             "{\"filter\": {\"name\": {\"$nin\": [\"n1\", \"n3\"]}}}",
                             "{\"filter\": {\"name\": {\"$ne\": \"n2\"}}}",
                             "{\"filter\": {\"age\": {\"$exists\": false}}}",
                             "{\"filter\": {\"tags\": \"t2\"}}",
                             "{\"filter\": {\"tags\": {\"$all\": [\"t0\", \"t1\"]}}}",
                             "{\"filter\": {\"tags\": {\"$size\": 2}}}",
                             "{\"filter\": {\"address.city\": \"Rome\", \"flag\": true}}",
                             "{\"filter\": {\"address\": {\"city\": \"Paris\", \"zip\": 1003}}}",
                             "{\"filter\": {\"$or\": [{\"name\": \"n0\"}, {\"age\": {\"$lte\": 3}}]}}",
                             "{\"filter\": {\"$not\": {\"address.city\": \"Rome\"}}}",
                             "{\"filter\": {\"nested.0.a\": 1}}",
                             "{\"filter\": {\"nothing\": null}}",
                             "{\"filter\": {\"_id\": 7}}",
                             "{\"filter\": {\"_id\": {\"$in\": [3, 4, 500]}}}",
                             "{\"filter\": {\"_id\": {\"$gt\": 30}, \"name\": \"n2\"}}",
                             "{\"filter\": {\"age\": {\"$exists\": true}}}",
                             // a path that some documents lack
                             "{\"filter\": {\"age\": {\"$ne\": 10}}}",
                             "{\"filter\": {\"age\": {\"$nin\": [10, 11]}}}",
                             // 1 and 1.0 are the same number
                             "{\"filter\": {\"num\": 1}}",
                             "{\"filter\": {\"num\": 1.0}}",
                             // above 2^53
                             "{\"filter\": {\"big\": 9007199254740993}}",
                             "{\"filter\": {\"big\": {\"$lt\": 9007199254740993}}}",
                             // longer than the exact bytes, with a shared prefix
                             "{\"filter\": {\"long\": \"" + LONG_PREFIX + "1\"}}",
                             "{\"filter\": {\"long\": {\"$gt\": \"" + LONG_PREFIX + "0\"}}}",
                             "{\"filter\": {\"$not\": {\"tags\": {\"$size\": 2}}}}",
                             "{\"filter\": {\"$not\": {\"tags\": {\"$all\": [\"t0\", \"t1\"]}}}}" };
        for (String filter : filters)
        {
            PartitionRangeReadCommand command = command(filter);
            List<Integer> expected = expected(command);
            assertThat(expected).as(filter).isNotEmpty();
            assertThat(search(command)).as(filter).isEqualTo(expected);
            assertThat(search(received(command))).as(filter).isEqualTo(expected);
        }
        // neither the row that is not JSON nor the one without a document matches
        assertThat(search(command("{}"))).hasSize(ROWS);
        assertThat(search(command("{\"filter\": {\"name\": \"none\"}}"))).isEmpty();
        // a contradiction, and null on a path that no document has
        for (String filter : new String[]{ "{\"filter\": {\"age\": {\"$gt\": 10, \"$lt\": 5}}}",
                                           "{\"filter\": {\"absent\": null}}" })
        {
            PartitionRangeReadCommand nothing = command(filter);
            assertThat(expected(nothing)).as(filter).isEmpty();
            assertThat(search(nothing)).as(filter).isEmpty();
            assertThat(search(received(nothing))).as(filter).isEmpty();
        }
        assertThat(openReaders).hasValue(0);
    }

    @Test
    public void testCandidatesThatTheRowsReject() throws Exception
    {
        write(1, "{\"a\": 1}");
        write(2, "{\"a\": 1}");
        write(3, "{\"a\": 1}");
        refresh();
        // the rows change after their documents were indexed
        execute("UPDATE %s SET doc = '{\"a\": 2}' WHERE k = 1");
        execute("DELETE FROM %s WHERE k = 2");
        execute("DELETE doc FROM %s WHERE k = 3");
        assertThat(search(command("{\"filter\": {\"a\": 1}}"))).isEmpty();
        // the index does not have the new value: no candidate
        assertThat(search(command("{\"filter\": {\"a\": 2}}"))).isEmpty();
        assertThat(search(command("{}"))).containsExactly(1);
    }

    @Test
    public void testDocumentExpiredAtTheTimeOfTheRead() throws Exception
    {
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}') USING TTL 100");
        indexDocument(1, "{\"a\": 1}");
        write(2, "{\"a\": 1}");
        refresh();
        PartitionRangeReadCommand now = command("{\"filter\": {\"a\": 1}}");
        assertThat(search(now)).containsExactlyInAnyOrder(1, 2);
        // the document is still in the shard, but its cell has expired when the read happens
        PartitionRangeReadCommand later = PartitionRangeReadCommand.create(now.metadata(), now.nowInSec() + 200,
                                                                           now.columnFilter(), now.rowFilter(),
                                                                           now.limits(), now.dataRange(), null,
                                                                           false);
        assertThat(search(later)).containsExactly(2);
        assertThat(search(received(later))).containsExactly(2);
    }

    @Test
    public void testWindowOfTheEngine() throws Exception
    {
        writeRows();
        PartitionRangeReadCommand all = command("{}");
        int[] limits = { 1, JsonSearcher.MIN_WINDOW_MATCHES, JsonSearcher.MIN_WINDOW_MATCHES + 1 };
        for (int limit : limits)
        {
            windows.clear();
            PartitionRangeReadCommand limited = all.withUpdatedLimit(DataLimits.cqlLimits(limit));
            assertThat(search(received(limited))).hasSize(ROWS);
            assertThat(windows).as("limit %d", limit)
                               .isNotEmpty()
                               .containsOnly(Math.max(limit, JsonSearcher.MIN_WINDOW_MATCHES));
        }
        windows.clear();
        assertThat(search(received(all))).hasSize(ROWS);
        assertThat(windows).isNotEmpty().containsOnly(DataLimits.NO_LIMIT);
    }

    @Test
    public void testCommandAbortedBeforeTheRead() throws Exception
    {
        writeRows();
        AtomicLong questions = new AtomicLong();
        clock = () -> {
            questions.incrementAndGet();
            return approxTime.now();
        };
        PartitionRangeReadCommand command = monitored("{}");
        command.abort();
        assertThatThrownBy(() -> search(command)).isInstanceOf(QueryCancelledException.class);
        assertThat(questions).hasValue(1);
        assertThat(openReaders).hasValue(0);
    }

    @Test
    public void testEngineThatCannotRead() throws Exception
    {
        writeRows();
        for (String method : new String[]{ "search", "next" })
        {
            failing = method;
            assertUnavailable(() -> search(received(command("{}"))), "Cannot read " + method);
            assertThat(openReaders).as(method).hasValue(0);
        }
        failing = null;
        assertThat(search(received(command("{}")))).hasSize(ROWS);
        assertThat(openReaders).hasValue(0);
    }

    private IndexShard openShard(long generation, long id, Range<Token> slice, String nonce,
                                 Map<String, String> pathIndexes) throws IOException
    {
        Path directory = ShardPaths.shardDirectory(folder.getRoot().toPath(), nonce, generation, id);
        ShardCommitData first = new ShardCommitData(nonce, FormatVersion.V1_0, generation, pathIndexes, List.of(), id,
                                                    List.of(), ShardRole.SERVING, slice, 200, List.of(), 1, 0);
        IndexShard shard = IndexShard.create(factory, directory, first, PARTITIONER, 100);
        shards.add(shard);
        return shard;
    }

    /**
     * @return reads of these shards only
     */
    private IndexReads readsOf(List<IndexShard> only)
    {
        ReadShards open = new ReadShards()
        {
            @Override
            public List<IndexShard> shards()
            {
                return only;
            }

            @Override
            public List<DirectoryViews> views()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public UnbuiltTokens unbuilt()
            {
                return new UnbuiltTokens(notIndexed, incomplete);
            }

            @Override
            public DocumentSettings documentSettings()
            {
                return documents;
            }

            @Override
            public WrittenKeys writtenSinceRefresh(IndexShard shard)
            {
                return (key, token) -> false;
            }

            @Override
            public Future<?> awaitVisible(Predicate<IndexShard> read, long sinceNanos, long deadlineNanos)
            {
                return null;
            }
        };
        return new IndexReads(index, index.lifecycle()::view, () -> open, approxTime::now, queries);
    }

    /**
     * Shards whose slices overlap, as those of two generations, give their keys merged in ascending order, each once.
     */
    @Test
    public void testShardsOfTwoGenerations() throws Exception
    {
        assertMergedWith(openShard(1, 0, new Range<>(MIN, MIN), index.lifecycle().view().nonce(), Map.of()));
    }

    /**
     * A shard and its halves, during a split in one generation, are merged in the same way.
     */
    @Test
    public void testShardAndItsHalves() throws Exception
    {
        assertMergedWith(openShard(0, 2, new Range<>(MIN, MIN), index.lifecycle().view().nonce(), Map.of()));
    }

    /**
     * Writes rows that the two shards of the test and the shard that overlaps them hold in part, and reads them.
     */
    private void assertMergedWith(IndexShard overlapping) throws Exception
    {
        Set<Integer> indexed = new HashSet<>();
        for (int k = 0; k < ROWS; k++)
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, document(k));
            // the two shards have some keys, the overlapping one others, and both have the rest
            if (k % 3 != 0)
            {
                indexDocument(k, document(k));
                indexed.add(k);
            }
            if (k % 2 == 0)
            {
                indexDocument(overlapping, k, document(k));
                indexed.add(k);
            }
        }
        refresh();
        for (String filter : new String[]{ "{}", "{\"filter\": {\"tags\": \"t1\"}}" })
        {
            PartitionRangeReadCommand command = command(filter);
            Predicate<DecoratedKey> isIndexed = key -> indexed.contains(Int32Type.instance.compose(key.getKey()));
            List<Integer> expected = expected(command, isIndexed);
            assertThat(expected).as(filter).isNotEmpty();
            assertThat(search(command)).as(filter).isEqualTo(expected);
            assertThat(search(received(command))).as(filter).isEqualTo(expected);
            // a page that starts after a key of both
            DecoratedKey last = decorated(expected.get(expected.size() / 2));
            PartitionRangeReadCommand page = command.forSubRange(new Range<PartitionPosition>(last, MIN.minKeyBound()),
                                                                 true);
            assertThat(search(received(page))).as(filter)
                                              .isEqualTo(expected.subList(expected.size() / 2 + 1, expected.size()));
        }
        assertThat(openReaders).hasValue(0);

        // a cursor that fails while the sources of both are open
        failing = "next";
        failingAfter = 5;
        failingCalls.set(0);
        assertUnavailable(() -> search(received(command("{}"))), "Cannot read next");
        failing = null;
        assertThat(openReaders).hasValue(0);
        assertThat(queries.running()).isEmpty();
    }

    /**
     * A key lower than one that the merge returned fails the read: here a shard holds a key under a token in its
     * slice that is not the token of the key.
     */
    @Test
    public void testKeyOutOfOrderAcrossTheShards() throws Exception
    {
        writeRows();
        DecoratedKey lowest = decorated(0);
        for (int k = 1; k < ROWS; k++)
        {
            if (decorated(k).compareTo(lowest) < 0)
                lowest = decorated(k);
        }
        int k = Int32Type.instance.compose(lowest.getKey());
        String json = document(k);
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, Long.MAX_VALUE, 0, Long.MAX_VALUE,
                                                                   UTF8Type.instance.decompose(json)), 0, false);
        IndexShard right = shards.get(1);
        DocumentUpdate update = DocumentUpdate.replace(new DocumentBuilder(documents, right.dedicatedPaths())
                                                       .document(DocumentBuilder.key(lowest.getKey(), 1), stamp,
                                                                 UTF8Type.instance.decompose(json), false,
                                                                 PathIndexer.NONE));
        assertThat(right.engine().apply(List.of(update)).rejections()).isEmpty();
        refresh();
        assertThatThrownBy(() -> search(received(command("{}")))).isInstanceOf(IllegalStateException.class)
                                                                .hasMessageContaining("gave the key " + lowest);
        assertThat(openReaders).hasValue(0);
    }

    @Test
    public void testFingerprintAgainstTheShards() throws Throwable
    {
        writeRows();
        String nonce = index.lifecycle().view().nonce();
        PartitionRangeReadCommand all = received(command("{}"));

        // shards of another definition of the index
        IndexShard other = openShard(0, 7, new Range<>(MIN, MIN), OTHER_NONCE, Map.of());
        assertUnavailable(() -> search(readsOf(List.of(other)), all, Integer.MAX_VALUE),
                          "the expression uses another definition of the index " + indexName + " than the shard");
        assertThat(queries.running()).isEmpty();

        // a path index of the schema that the index has built and the shards of these reads do not name
        String path = injectPathIndex("p", "a");
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable("p"));
        ByteBuffer value = ReplicaExpression.encode(nonce, List.of(path), text("{}"));
        RowFilter.CustomExpression expression = index.customExpressionForReplica(currentTableMetadata(), value);
        assertUnavailable(() -> searchWith(reads, all, expression), "than the shard");
        IndexShard withPath = openShard(0, 8, new Range<>(MIN, MIN), nonce, Map.of("p", path));
        for (int k = 0; k < ROWS; k++)
            indexDocument(withPath, k, document(k));
        withPath.engine().refresh();
        assertThat(searchWith(readsOf(List.of(withPath)), all, expression)).hasSize(ROWS);
        assertThat(openReaders).hasValue(0);
    }

    /**
     * @return the keys that a search with this expression in place of that of the command gives
     */
    private static List<Integer> searchWith(IndexReads reads,
                                            ReadCommand command,
                                            RowFilter.CustomExpression expression)
    {
        List<Integer> keys = new ArrayList<>();
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = reads.searcherFor(command, expression, RowFilter.none(), null)
                                                          .search(controller))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    keys.add(Int32Type.instance.compose(partition.partitionKey().getKey()));
                }
            }
        }
        return keys;
    }

    /**
     * Adds a path index to the schema, as a schema that comes from another node, without its validation.
     *
     * @return its nonce
     */
    private String injectPathIndex(String name, String path)
    {
        return injectPathIndex(name, path, "sortable", "true");
    }

    private String injectPathIndex(String name, String path, String option, String value)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        options.put("path", path);
        options.put(option, value);
        TableMetadata table = currentTableMetadata();
        Map<String, String> completed = IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                                              Integer.MAX_VALUE);
        completed.put("target", "doc");
        IndexMetadata added = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, completed);
        TableMetadata withIndex = table.unbuild().indexes(table.indexes.with(added)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(withIndex.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(withIndex)));
        }, false);
        return completed.get(IndexOptions.NONCE);
    }

    /**
     * The sort of a statement reaches the replicas with the nonces of the indexes that declare its paths. A
     * range read cannot give the order.
     */
    @Test
    public void testSortOfAnExpression() throws Exception
    {
        String nonce = index.lifecycle().view().nonce();
        String pathNonce = injectPathIndex("p", "a");
        TableMetadata table = currentTableMetadata();
        IndexView view = IndexView.of(table, index.getIndexMetadata());
        IndexReads sorting = new IndexReads(index, () -> view, this::openShards, approxTime::now, queries);
        String sorted = "{\"filter\": {\"b\": 1}, \"sort\": {\"a\": -1}, \"after\": [5, 7]}";

        JsonExpression statement = (JsonExpression) sorting.customExpressionFor(table, text(sorted));
        assertThat(statement.pathIndexNonces()).containsExactly(pathNonce);
        ByteBuffer value = statement.getValue();
        assertThat(value).isEqualTo(ReplicaExpression.encode(nonce, List.of(pathNonce), text(sorted)));
        JsonExpression replica = (JsonExpression) sorting.customExpressionForReplica(table, value);
        for (JsonExpression expression : List.of(statement, replica))
        {
            assertThat(expression.text()).isEqualTo(text(sorted));
            assertThat(expression.sort().keys()).hasSize(1);
            assertThat(expression.sort().keys().get(0).path()).isEqualTo("a");
            assertThat(expression.sort().keys().get(0).nonce()).isEqualTo(pathNonce);
            assertThat(expression.sort().after().key()).isEqualTo(Int32Type.instance.decompose(7));
        }
        assertThat(sorting.ordersRows(statement)).isTrue();
        RowFilter.CustomExpression unsorted = sorting.customExpressionFor(table, text("{\"filter\": {\"_id\": 1}}"));
        assertThat(sorting.ordersRows(unsorted)).isFalse();
        assertThat(sorting.partitionKeysFor(unsorted)).hasSize(1);
        // its keys would be read in token order
        RowFilter.CustomExpression sortedKeys =
            sorting.customExpressionFor(table, text("{\"filter\": {\"_id\": 1}, \"sort\": {\"a\": 1}}"));
        assertThat(sorting.partitionKeysFor(sortedKeys)).isNull();
        assertUnavailable(() -> searchWith(sorting, command("{}"), replica), "cannot sort");

        assertThatThrownBy(() -> sorting.customExpressionFor(table, text("{\"sort\": {\"b\": 1}}")))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Not a sort path of the table, at path 'sort.b'");
        assertUnavailable(() -> sorting.customExpressionForReplica(table, encoded("{\"sort\": {\"b\": 1}}")),
                          "Not a sort path of the table");
        assertUnavailable(() -> sorting.customExpressionForReplica(table, encoded("{\"sort\": {\"a\": 1}}")),
                          "has a path that another index declares here");
    }

    /**
     * The nonces of the indexes whose words a filter looks for go with those of its sort, each once.
     */
    @Test
    public void testMatchOfAnExpression() throws Exception
    {
        IndexView without = index.lifecycle().view();
        String sortNonce = injectPathIndex("p", "a");
        String textNonce = injectPathIndex("t", "a, b", "index_analyzer", "standard");
        injectPathIndex("unused", "c", "index_analyzer", "standard");
        TableMetadata table = currentTableMetadata();
        IndexView view = IndexView.of(table, index.getIndexMetadata());
        IndexReads matching = new IndexReads(index, () -> view, this::openShards, approxTime::now, queries);
        String filter = "{\"$or\": [{\"a\": {\"$match\": \"x\"}}, {\"$not\": {\"b\": {\"$match\": \"y\"}}}]}";

        String matched = "{\"filter\": " + filter + '}';
        JsonExpression statement = (JsonExpression) matching.customExpressionFor(table, text(matched));
        assertThat(statement.pathIndexNonces()).containsExactly(textNonce);
        JsonExpression replica = (JsonExpression) matching.customExpressionForReplica(table, statement.getValue());
        assertThat(replica.pathIndexNonces()).containsExactly(textNonce);
        String sorted = "{\"filter\": " + filter + ", \"sort\": {\"a\": 1}}";
        assertThat(((JsonExpression) matching.customExpressionFor(table, text(sorted))).pathIndexNonces())
        .containsExactlyInAnyOrder(textNonce, sortNonce).isSorted();
        assertUnavailable(() -> matching.customExpressionForReplica(table, encoded(matched)),
                          "has a path that another index declares here");

        // on a replica without the index, and with another one of the same path
        IndexReads other = new IndexReads(index, () -> without, this::openShards, approxTime::now, queries);
        assertUnavailable(() -> other.customExpressionForReplica(table, statement.getValue()),
                          "No path index with an analyzer has this path");
        ByteBuffer dropped = ReplicaExpression.encode(view.nonce(), List.of("ab".repeat(16)), text(matched));
        assertUnavailable(() -> matching.customExpressionForReplica(table, dropped),
                          "uses another definition of the index");
    }

    @Test
    public void testRunningQueries() throws Exception
    {
        writeRows();
        PartitionRangeReadCommand command = received(command("{}"));
        Index.QueryPlan plan = reads.queryPlanFor(command.rowFilter(), false);
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = plan.searcherFor(command).search(controller))
        {
            assertThat(partitions.hasNext()).isTrue();
            partitions.next().close();
            List<RunningQueries.Query> running = queries.running();
            assertThat(running).hasSize(1);
            RunningQueries.Query query = running.get(0);
            assertThat(query.table().id).isEqualTo(currentTableMetadata().id);
            assertThat(query.kind()).isEqualTo("filter");
            assertThat(query.expression()).isEqualTo("{}");
            assertThat(query.documentsVisited()).isPositive();
            assertThat(query.phase()).isEqualTo(RunningQueries.Phase.READING);

            // the queries of another table go on
            assertThat(queries.end(TableId.generate(), "another table")).isZero();
            assertThat(queries.end(currentTableMetadata().id, "the reads of the table are disabled")).isEqualTo(1);
            assertUnavailable(() -> {
                while (partitions.hasNext())
                    partitions.next().close();
            }, "the queries of its JSON index were ended on this node: the reads of the table are disabled");
            assertThat(command.isAborted()).isFalse();
            assertThat(openReaders).hasValue(0);
            assertThat(queries.running()).isEmpty();
        }
        // a query that starts afterwards is not ended
        assertThat(search(received(command("{}")))).hasSize(ROWS);
        assertThat(queries.running()).isEmpty();
    }

    @Test
    public void testIndexReadResult() throws Exception
    {
        writeRows();
        IndexReadRequest request = new IndexReadRequest(1000, 1 << 20, 0);

        // no request, no result
        MessageParams.reset();
        assertThat(search(reads, received(command("{}")), null, Integer.MAX_VALUE)).hasSize(ROWS);
        assertThat((Object) MessageParams.get(ParamType.INDEX_READ_RESULT)).isNull();

        // a search that reaches its end: complete, with the time since the creation of the command
        MessageParams.reset();
        PartitionRangeReadCommand command = received(command("{}"));
        command.setMonitoringTime(approxTime.now() - TimeUnit.SECONDS.toNanos(2), false, HOUR, HOUR);
        assertThat(search(reads, command, request, Integer.MAX_VALUE)).hasSize(ROWS);
        IndexReadResult result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.stopPosition).isNull();
        assertThat(result.notIndexed).isEmpty();
        assertThat(result.incomplete).isEmpty();
        assertThat(result.queuedMillis).isBetween(2000L, HOUR / 1_000_000);

        // a search closed before its end lacks rows
        MessageParams.reset();
        assertThat(search(reads, received(command("{}")), request, 1)).hasSize(1);
        assertThat((Object) MessageParams.get(ParamType.INDEX_READ_RESULT)).isNull();

        // shards that do not cover the ranges asked
        IndexReads half = readsOf(List.of(shards.get(0)));
        MessageParams.reset();
        search(half, received(command("{}")), request, Integer.MAX_VALUE);
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.notIndexed).containsExactly(new Range<>(new LongToken(0), new LongToken(Long.MAX_VALUE)));
        MessageParams.reset();
        AbstractBounds<PartitionPosition> tokens = new Range<>(new LongToken(-(1L << 62)).maxKeyBound(),
                                                                new LongToken(1L << 61).maxKeyBound());
        search(half, received(command("{}").forSubRange(tokens, false)), request, Integer.MAX_VALUE);
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.notIndexed).containsExactly(new Range<>(new LongToken(0), new LongToken(1L << 61)));
        // a part not covered from the minimum token, and an asked range that wraps
        IndexReads otherHalf = readsOf(List.of(shards.get(1)));
        MessageParams.reset();
        search(otherHalf, received(command("{}")), request, Integer.MAX_VALUE);
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.notIndexed).containsExactly(new Range<>(MIN, new LongToken(0)));
        AbstractBounds<PartitionPosition> wrapping = new Range<>(new LongToken(1L << 61).maxKeyBound(),
                                                                  new LongToken(-(1L << 62)).maxKeyBound());
        MessageParams.reset();
        search(otherHalf, received(command("{}").forSubRange(wrapping, false)), request, Integer.MAX_VALUE);
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.notIndexed).containsExactly(new Range<>(MIN, new LongToken(-(1L << 62))));
        MessageParams.reset();
        search(half, received(command("{}").forSubRange(wrapping, false)), request, Integer.MAX_VALUE);
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        // without the token of the bound, which excludes its keys
        assertThat(result.notIndexed).containsExactly(new Range<>(new LongToken(1L << 61),
                                                                  new LongToken(Long.MAX_VALUE)));
        MessageParams.reset();
        assertThat(openReaders).hasValue(0);

        // rows not built yet: their tokens are not searched, and are reported with those that no shard covers
        notIndexed = TokenIntervals.of(List.of(new TokenIntervals.Interval(Long.MIN_VALUE, -(1L << 62)),
                                               new TokenIntervals.Interval(1, 1L << 61)));
        Predicate<DecoratedKey> built = key -> !notIndexed.contains(key.getToken().getLongValue());
        List<Integer> expected = expected(command("{}"), built);
        assertThat(expected).isNotEmpty().hasSizeLessThan(ROWS);
        assertThat(search(reads, received(command("{}")), request, Integer.MAX_VALUE)).isEqualTo(expected);
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.stopPosition).isNull();
        assertThat(result.notIndexed).containsExactly(new Range<>(MIN, new LongToken(-(1L << 62))),
                                                      new Range<>(new LongToken(0), new LongToken(1L << 61)));
        MessageParams.reset();
        search(half, received(command("{}")), request, Integer.MAX_VALUE);
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.notIndexed).containsExactly(new Range<>(MIN, new LongToken(-(1L << 62))),
                                                      new Range<>(new LongToken(0), new LongToken(Long.MAX_VALUE)));
        // without a request nothing reports them
        assertThatThrownBy(() -> search(reads, command("{}"), Integer.MAX_VALUE))
        .hasMessageContaining("is not built for a part of the ranges");
        AbstractBounds<PartitionPosition> indexed = new Range<>(new LongToken(-(1L << 62)).maxKeyBound(),
                                                                 new LongToken(0).maxKeyBound());
        search(reads, command("{}").forSubRange(indexed, false), Integer.MAX_VALUE);

        // those that are incomplete are searched
        notIndexed = TokenIntervals.NONE;
        incomplete = TokenIntervals.of(1, 1L << 61);
        assertThat(search(reads, received(command("{}")), request, Integer.MAX_VALUE))
        .isEqualTo(expected(command("{}"), key -> true));
        result = MessageParams.get(ParamType.INDEX_READ_RESULT);
        assertThat(result.notIndexed).isEmpty();
        assertThat(result.incomplete).containsExactly(new Range<>(new LongToken(0), new LongToken(1L << 61)));
        MessageParams.reset();
        search(reads, received(command("{}").forSubRange(indexed, false)), request, Integer.MAX_VALUE);
        assertThat(MessageParams.<IndexReadResult>get(ParamType.INDEX_READ_RESULT).incomplete).isEmpty();
        // without a request the search warns
        long warned = index.reads().metrics().incompleteAnswers.getCount();
        ClientWarn.instance.captureWarnings();
        try
        {
            search(reads, command("{}").forSubRange(indexed, false), Integer.MAX_VALUE);
            assertThat(ClientWarn.instance.getWarnings()).isNull();
            search(reads, command("{}"), Integer.MAX_VALUE);
            assertThat(ClientWarn.instance.getWarnings()).hasSize(1).first().asString()
                                                         .contains("can miss rows received by an import or a repair");
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
        assertThat(index.reads().metrics().incompleteAnswers.getCount()).isEqualTo(warned + 1);
        MessageParams.reset();
        incomplete = TokenIntervals.NONE;
    }

    @Test
    public void testReadResultOfAReplica() throws Exception
    {
        Index.QueryPlan plan = reads.queryPlanFor(command("{}").rowFilter(), false);
        IndexReadResult result = new IndexReadResult(new LongToken(5),
                                                     List.of(new Range<>(new LongToken(1), new LongToken(2))),
                                                     List.of(new Range<>(new LongToken(3), new LongToken(4))), 0);
        assertThat(plan.onReadResult(FBUtilities.getBroadcastAddressAndPort(), result)).isNull();
    }

    @Test
    public void testStopPositions() throws Exception
    {
        writeRows();
        // candidates that the matcher rejects: their documents are not those of the rows
        for (int k = 100; k < 120; k++)
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, '{\"name\": \"other\"}')", k);
            indexDocument(k, document(k));
        }
        refresh();
        long maxVisited = settings().max_docs_visited;
        int maxRejected = settings().max_rejected_candidates;
        try
        {
            for (String filter : List.of("{}",
                                         "{\"filter\": {\"name\": \"n1\"}}",
                                         "{\"filter\": {\"name\": \"none\"}}"))
            {
                int rows = expected(command(filter)).size();
                assertRequests(filter, new IndexReadRequest(1000, 1 << 20, 0), 1);
                // nothing is left after the last row
                assertRequests(filter, new IndexReadRequest(Math.max(1, rows), 1 << 20, 0), 1);
                assertRequests(filter, new IndexReadRequest(7, 1 << 20, 0), Math.max(1, (rows + 6) / 7));
                assertRequests(filter, new IndexReadRequest(1000, 1, 0), Math.max(1, rows));
                for (long visited : new long[]{ 1, 5, 50 })
                {
                    settings().max_docs_visited = visited;
                    assertRequests(filter, new IndexReadRequest(1000, 1 << 20, 0), -1);
                }
                settings().max_docs_visited = maxVisited;
                settings().max_rejected_candidates = 3;
                assertRequests(filter, new IndexReadRequest(1000, 1 << 20, 0), -1);
                settings().max_rejected_candidates = maxRejected;
            }
            // four candidates of this filter are rejected, each at the end of a request
            settings().max_rejected_candidates = 1;
            assertThat(readToTheEnd(command("{\"filter\": {\"name\": \"n1\"}}"),
                                    new IndexReadRequest(1000, 1 << 20, 0), new ArrayList<>())).isBetween(4, 5);
        }
        finally
        {
            settings().max_docs_visited = maxVisited;
            settings().max_rejected_candidates = maxRejected;
        }
        assertThat(openReaders).hasValue(0);
    }

    /** The tokens of a rejected row count as more of them, and a match costs nothing. */
    @Test
    public void testTokensOfRejectedRows() throws Exception
    {
        String nonce = injectPathIndex("t", "name, words", "index_analyzer", "standard");
        for (IndexShard shard : shards)
            shard.close();
        shards.clear();
        openShard(0, 9, new Range<>(MIN, MIN), index.lifecycle().view().nonce(), Map.of("t", nonce));
        documents = IndexView.of(currentTableMetadata(), index.getIndexMetadata())
                             .documentSettings(currentTableMetadata());
        String words = "w ".repeat(1_100);
        for (int k = 0; k < 30; k++)
        {
            String json = "{\"words\": \"" + words + (k == 0 ? "x" : "") + "\"}";
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, json);
            // each query looks at its row
            indexDocument(shards.get(0), k, json, true);
        }
        refresh();
        int maxRejected = settings().max_rejected_candidates;
        try
        {
            // each of the 29 counts 3, whatever the others before it count
            int[][] limitsAndRequests = { { 1_000, 1 }, { 40, 3 }, { 3, 30 }, { 1, 30 } };
            for (int[] limit : limitsAndRequests)
            {
                settings().max_rejected_candidates = limit[0];
                List<Integer> keys = new ArrayList<>();
                int requests = readToTheEnd(command("{\"filter\": {\"words\": {\"$match\": \"x\"}}}"),
                                            new IndexReadRequest(1000, 1 << 20, 0), keys);
                assertThat(keys).containsExactly(0);
                assertThat(requests).as("limit %d", limit[0]).isBetween(limit[1] - 1, limit[1]);
            }
        }
        finally
        {
            settings().max_rejected_candidates = maxRejected;
        }
    }

    /** @param requests how many requests read all the rows, negative when it is not known */
    private void assertRequests(String filter, IndexReadRequest request, int requests) throws Exception
    {
        List<Integer> keys = new ArrayList<>();
        int sent = readToTheEnd(command(filter), request, keys);
        assertThat(keys).as(filter).isEqualTo(expected(command(filter)));
        if (requests >= 0)
            assertThat(sent).as(filter).isEqualTo(requests);
    }

    /**
     * Sends requests, each from where the previous one stopped.
     *
     * @return the number of requests
     */
    private int readToTheEnd(PartitionRangeReadCommand command, IndexReadRequest request, List<Integer> keys)
    throws Exception
    {
        PartitionPosition end = command.dataRange().keyRange().right;
        PartitionRangeReadCommand next = command;
        Token last = null;
        for (int requests = 1; ; requests++)
        {
            MessageParams.reset();
            keys.addAll(search(reads, received(next), request, Integer.MAX_VALUE));
            IndexReadResult result = MessageParams.get(ParamType.INDEX_READ_RESULT);
            MessageParams.reset();
            assertThat(result.notIndexed).isEmpty();
            if (result.stopPosition == null)
                return requests;
            if (last != null)
                assertThat(result.stopPosition).isGreaterThan(last);
            last = result.stopPosition;
            next = command.forSubRange(new Range<PartitionPosition>(last.maxKeyBound(), end), false);
        }
    }

    @Test
    public void testLimitsCountTheRowsOfTheWholeFilter() throws Exception
    {
        writeRows();
        for (int k = 0; k < ROWS; k += 3)
            execute("INSERT INTO %s (k, other) VALUES (?, 7)", k);
        String text = formatQuery(select("{}") + " AND other = 7 ALLOW FILTERING");
        SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(text, ClientState.forInternalCalls());
        PartitionRangeReadCommand command =
            (PartitionRangeReadCommand) statement.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
        List<Integer> keys = new ArrayList<>();
        assertThat(readToTheEnd(command, new IndexReadRequest(5, 1 << 20, 0), keys)).isEqualTo(ROWS / 3 / 5);
        assertThat(keys).hasSize(ROWS / 3).allMatch(k -> k % 3 == 0);
    }

    /** The clients know the text. */
    @Test
    public void testWarningOfAFailedRead()
    {
        Index.QueryPlan plan = reads.queryPlanFor(command("{}").rowFilter(), false);
        String start = "The read of the JSON index " + index.getIndexMetadata().name + " failed: ";
        for (RequestFailureReason reason : List.of(RequestFailureReason.INDEX_NOT_AVAILABLE,
                                                   RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                                                   RequestFailureReason.INDEX_OVERLOADED,
                                                   RequestFailureReason.INDEX_RANGE_INCOMPLETE))
            assertThat(warningsOf(plan, failure(reason))).containsExactly(start + reason);
        assertThat(warningsOf(plan, failure(RequestFailureReason.INDEX_NOT_AVAILABLE,
                                            RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                                            RequestFailureReason.INDEX_NOT_AVAILABLE)))
            .containsExactly(start + "INDEX_BUILD_IN_PROGRESS, INDEX_NOT_AVAILABLE");
        assertThat(warningsOf(plan, failure(RequestFailureReason.TIMEOUT, RequestFailureReason.INDEX_OVERLOADED)))
            .containsExactly(start + "INDEX_OVERLOADED, TIMEOUT");
        assertThat(warningsOf(plan, failure(RequestFailureReason.READ_TOO_MANY_TOMBSTONES,
                                            RequestFailureReason.TIMEOUT))).isNull();
    }

    /** Another replica has answered that it has not indexed all its rows, but there is no answer that can miss some. */
    @Test
    public void testWarningOfAFailedReadWithAnIncompleteReplica() throws Exception
    {
        IndexReadResult incomplete = new IndexReadResult(null, List.of(),
                                                         List.of(new Range<>(new LongToken(3), new LongToken(4))), 0);
        PartitionRangeReadCommand command = command("{}");
        String name = index.getIndexMetadata().name;
        long answers = index.reads().metrics().incompleteAnswers.getCount();
        for (RequestFailureReason reason : List.of(RequestFailureReason.INDEX_NOT_AVAILABLE,
                                                   RequestFailureReason.TIMEOUT,
                                                   RequestFailureReason.INDEX_RESULT_TOO_LARGE))
        {
            Index.QueryPlan plan = reads.queryPlanFor(command.rowFilter(), false);
            ClientWarn.instance.captureWarnings();
            try
            {
                try (PartitionIterator ignored = plan.postProcessor(command).apply(EmptyIterators.partition()))
                {
                    plan.onReadResult(SortReplicasTest.endpoint(2), incomplete);
                    plan.invalidRequest(failure(reason));
                }
                List<String> warnings = ClientWarn.instance.getWarnings();
                if (reason == RequestFailureReason.INDEX_NOT_AVAILABLE)
                    assertThat(warnings).containsExactly("The read of the JSON index " + name + " failed: " + reason);
                else
                    assertThat(warnings).as(reason.name()).isNull();
            }
            finally
            {
                ClientWarn.instance.resetWarnings();
            }
        }
        assertThat(index.reads().metrics().incompleteAnswers.getCount()).isEqualTo(answers);
    }

    /** @param reasons of as many replicas */
    private static ReadFailureException failure(RequestFailureReason... reasons)
    {
        Map<InetAddressAndPort, RequestFailureReason> byReplica = new HashMap<>();
        for (RequestFailureReason reason : reasons)
            byReplica.put(SortReplicasTest.endpoint(byReplica.size() + 1), reason);
        return new ReadFailureException(ConsistencyLevel.QUORUM, 0, 2, false, byReplica);
    }

    private static List<String> warningsOf(Index.QueryPlan plan, ReadFailureException failure)
    {
        ClientWarn.instance.captureWarnings();
        try
        {
            plan.invalidRequest(failure);
            return ClientWarn.instance.getWarnings();
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
    }

    @Test
    public void testPlanOfTheCoordinator() throws Exception
    {
        writeRows();
        PartitionRangeReadCommand command = command("{}");
        Index.QueryPlan plan = reads.queryPlanFor(command.rowFilter(), false);
        assertThat(plan.usesStopPositions()).isTrue();
        assertThat(plan.retriesPerRange()).isTrue();
        assertThat(plan.batchesCompletionReads()).isTrue();
        assertThat(plan.rowSpace()).isSameAs(SearchSpace.node());
        plan.validate(command);
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            Index.QueryPlan ungrouped = plan;
            assertThatThrownBy(() -> ungrouped.validate(command)).isInstanceOf(InvalidRequestException.class)
                                                                 .hasMessageContaining("DSE compatibility mode");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
        // the query is what is wrong, whatever else another replica says
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.9");
        ReadFailureException tooLarge =
            new ReadFailureException(ConsistencyLevel.QUORUM, 0, 2, false,
                                     Map.of(self, RequestFailureReason.INDEX_OVERLOADED,
                                            other, RequestFailureReason.INDEX_RESULT_TOO_LARGE));
        assertThat(plan.invalidRequest(tooLarge)).hasMessageContaining(" is too expensive: ").hasCause(tooLarge);
        assertThat(plan.invalidRequest(new ReadFailureException(ConsistencyLevel.QUORUM, 0, 2, false,
                                                                Map.of(self, RequestFailureReason.INDEX_OVERLOADED))))
            .isNull();
        assertThat(warningsOf(plan, tooLarge)).isNull();
        // all the ranges at once when this node has less than a page
        long estimate = plan.getEstimatedResultRows();
        assertThat(estimate).isPositive();
        assertThat(plan.runsInOneRound(command.withUpdatedLimit(DataLimits.cqlLimits((int) estimate)))).isFalse();
        assertThat(plan.runsInOneRound(command.withUpdatedLimit(DataLimits.cqlLimits((int) estimate + 1)))).isTrue();
        shardsOpen = false;
        plan = reads.queryPlanFor(command("{\"filter\": {\"age\": 3}}").rowFilter(), false);
        assertThat(plan.runsInOneRound(command.withUpdatedLimit(DataLimits.cqlLimits(1)))).isTrue();
    }

    @Test
    public void testEstimatesKeptAreBounded()
    {
        Cache<ByteBuffer, IndexReads.Estimate> kept = reads.estimates();
        for (int i = 0; i < 2 * IndexReads.ESTIMATES_MAX_ENTRIES; i++)
            reads.keep(text("{\"filter\": {\"a\": " + i + "}}"), new IndexReads.Estimate(i, true));
        kept.cleanUp();
        assertThat(kept.estimatedSize()).isPositive().isLessThanOrEqualTo(IndexReads.ESTIMATES_MAX_ENTRIES);

        int longest = IndexReads.ESTIMATE_MAX_TEXT_BYTES;
        for (int i = 0; i < 64; i++)
            reads.keep(text(i + "x".repeat(longest - String.valueOf(i).length())), new IndexReads.Estimate(i, true));
        kept.cleanUp();
        assertThat(kept.policy().eviction().get().weightedSize().getAsLong())
        .isLessThanOrEqualTo(IndexReads.ESTIMATES_MAX_BYTES);

        // a longer text is not kept; the key is a copy, so the text of the caller does not move
        IndexReads empty = new IndexReads(index, index.lifecycle()::view, this::openShards, approxTime::now,
                                          queries);
        ByteBuffer atLimit = text("y".repeat(longest));
        ByteBuffer above = text("y".repeat(longest + 1));
        empty.keep(atLimit, new IndexReads.Estimate(7, true));
        empty.keep(above, new IndexReads.Estimate(8, true));
        assertThat(empty.estimates().getIfPresent(atLimit).rows).isEqualTo(7);
        assertThat(empty.estimates().getIfPresent(above)).isNull();
        assertThat(atLimit.remaining()).isEqualTo(longest);
    }

    @Test
    public void testTokenPaging() throws Exception
    {
        writeRows();
        String filter = "{\"filter\": {\"name\": {\"$ne\": \"n2\"}}}";
        PartitionRangeReadCommand all = command(filter);
        List<Integer> expected = expected(all);
        assertThat(expected.size()).isGreaterThan(20);

        // pages of 7 rows, each after the last key of the previous one
        List<Integer> paged = new ArrayList<>();
        PartitionRangeReadCommand page = all;
        while (true)
        {
            List<Integer> keys = search(reads, received(page), 7);
            paged.addAll(keys);
            if (keys.size() < 7)
                break;
            DecoratedKey last = decorated(keys.get(keys.size() - 1));
            page = all.forSubRange(new Range<PartitionPosition>(last, all.dataRange().keyRange().right), true);
        }
        assertThat(paged).isEqualTo(expected);

        // a range of tokens, in both shards
        long left = -(1L << 62);
        long right = 1L << 61;
        AbstractBounds<PartitionPosition> tokens = new Range<>(new LongToken(left).maxKeyBound(),
                                                                new LongToken(right).maxKeyBound());
        PartitionRangeReadCommand ranged = all.forSubRange(tokens, false);
        List<Integer> inRange = expected(all, tokens::contains);
        assertThat(inRange).isNotEmpty().isNotEqualTo(expected);
        assertThat(search(received(ranged))).isEqualTo(inRange);
        assertThat(openReaders).hasValue(0);
    }

    @Test
    public void testSeveralRanges() throws Exception
    {
        writeRows();
        PartitionRangeReadCommand all = command("{\"filter\": {\"tags\": \"t1\"}}");
        List<AbstractBounds<PartitionPosition>> ranges = List.of(range(Long.MIN_VALUE, -(1L << 62)),
                                                                 range(-1000, 1L << 61),
                                                                 range(1L << 62, Long.MIN_VALUE));
        MultiRangeReadCommand command = MultiRangeReadCommand.create(all, ranges, false);
        List<Integer> expected = expected(all, key -> {
            for (AbstractBounds<PartitionPosition> range : ranges)
            {
                if (range.contains(key))
                    return true;
            }
            return false;
        });
        assertThat(expected).isNotEmpty().isNotEqualTo(expected(all));
        assertThat(search(command)).isEqualTo(expected);
        assertThat(search(received(command))).isEqualTo(expected);
        assertThat(ReadRanges.of(command).intervals()).isEqualTo(new ReadRanges(ranges).intervals());
    }

    private static AbstractBounds<PartitionPosition> range(long left, long right)
    {
        Token leftToken = left == Long.MIN_VALUE ? MIN : new LongToken(left);
        Token rightToken = right == Long.MIN_VALUE ? MIN : new LongToken(right);
        return new Range<>(leftToken.maxKeyBound(), rightToken.maxKeyBound());
    }

    @Test
    public void testSinglePartitionReads() throws Throwable
    {
        writeRows();
        String matching = "{\"filter\": {\"name\": \"n3\"}}";
        // a point read has no plan: the expression evaluates the row, on the coordinator and on a replica
        assertThat(parseReadCommand("SELECT * FROM %s WHERE k = 3 AND expr(" + indexName + ", '" + matching + "')")
                   .indexQueryPlan()).isNull();
        assertThat(reads.queryPlanFor(command(matching).rowFilter(), true)).isNull();
        assertRows(execute("SELECT k FROM %s WHERE k = 3 AND expr(" + indexName + ", ?)", matching), row(3));
        assertEmpty(execute("SELECT k FROM %s WHERE k = 4 AND expr(" + indexName + ", ?)", matching));
        assertEmpty(execute("SELECT k FROM %s WHERE k = ? AND expr(" + indexName + ", '{}')", ROWS));
        SinglePartitionReadCommand point = (SinglePartitionReadCommand) parseReadCommand(
        "SELECT * FROM %s WHERE k = 3 AND expr(" + indexName + ", '" + matching + "')");
        SinglePartitionReadCommand received = received(point);
        assertThat(expressionOf(received)).isNotInstanceOf(JsonExpression.class);
        try (ReadExecutionController controller = received.executionController();
             UnfilteredPartitionIterator partitions = received.executeLocally(controller))
        {
            assertThat(partitions.hasNext()).isTrue();
            partitions.next().close();
        }

        // Only short-read protection copies the plan of a range read into a single-partition command, and never for a
        // table without clustering columns: ShortReadRowsProtection.moreContents stops at a partition whose last row
        // has the empty clustering, and one without rows has nothing counted. Such a command would be a bug.
        Index.QueryPlan plan = reads.queryPlanFor(command(matching).rowFilter(), false);
        SinglePartitionReadCommand command =
        SinglePartitionReadCommand.create(currentTableMetadata(), FBUtilities.nowInSeconds(),
                                          ColumnFilter.all(currentTableMetadata()), point.rowFilter(),
                                          DataLimits.NONE, decorated(3),
                                          new ClusteringIndexSliceFilter(Slices.ALL, false), plan);
        assertThatThrownBy(() -> plan.searcherFor(command)).isInstanceOf(IllegalStateException.class)
                                                          .hasMessageContaining("has no plan for a single-partition " +
                                                                                "read");
        assertThat(queries.running()).isEmpty();
    }

    @Test
    public void testPartitionKeys() throws Throwable
    {
        // equalities and $in that every row satisfies, at any depth of $and, with the rest of the filter
        assertKeys("{\"filter\": {\"_id\": 7}}", 7);
        assertKeys("{\"filter\": {\"_id\": {\"$in\": [3, 1, 3, 1.0]}}}", 3, 1);
        assertKeys("{\"filter\": {\"_id\": {\"$in\": [3, 4]}, \"name\": \"n3\"}}", 3, 4);
        assertKeys("{\"filter\": {\"$and\": [{\"name\": \"n3\"}, {\"$and\": [{\"_id\": {\"$eq\": 3}}]}]}}", 3);
        assertKeys("{\"filter\": {\"$not\": {\"_id\": {\"$ne\": 3}}}}", 3);
        assertKeys("{\"filter\": {\"$and\": [{\"_id\": {\"$in\": [1, 2, 3]}}, {\"_id\": {\"$in\": [3, 2]}}]}}", 2, 3);
        // no row can match
        assertKeys("{\"filter\": {\"$and\": [{\"_id\": 1}, {\"_id\": 2}]}}");
        assertKeys("{\"filter\": {\"_id\": {\"$in\": []}}}");
        assertKeys("{\"filter\": {\"name\": {\"$in\": []}}}");
        // the filter does not name its rows
        for (String filter : new String[]{ "{}",
                                           "{\"filter\": {\"name\": \"n3\"}}",
                                           "{\"filter\": {\"$or\": [{\"_id\": 1}, {\"name\": \"n3\"}]}}",
                                           "{\"filter\": {\"_id\": {\"$gt\": 1}}}",
                                           "{\"filter\": {\"_id\": {\"$ne\": 1}}}",
                                           "{\"filter\": {\"_id\": {\"$nin\": [1, 2]}}}",
                                           "{\"filter\": {\"$not\": {\"_id\": 1}}}" })
            assertThat(partitionKeys(filter)).as(filter).isNull();

        // each call gives keys of its own
        RowFilter.CustomExpression expression = index.customExpressionFor(currentTableMetadata(),
                                                                          text("{\"filter\": {\"_id\": 7}}"));
        index.partitionKeysFor(expression).get(0).position(4);
        assertThat(index.partitionKeysFor(expression)).containsExactly(key(7));

        // a bound value
        SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(
        formatQuery("SELECT * FROM %s WHERE expr(" + indexName + ", ?)"), ClientState.forInternalCalls());
        QueryOptions options = QueryOptions.forInternalCalls(List.of(text("{\"filter\": {\"_id\": 5}}")));
        RowFilter bound = statement.getRowFilter(options, ClientState.forInternalCalls());
        assertThat(index.partitionKeysFor((RowFilter.CustomExpression) bound.root().expressions().get(0)))
        .containsExactly(key(5));

        // the replicas never give the keys
        RowFilter.CustomExpression received = expressionOf(received(command("{\"filter\": {\"_id\": 7}}")));
        assertThatThrownBy(() -> index.partitionKeysFor(received)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testExpressionsThatUsePartitionKey() throws IOException
    {
        // _id with any operator, wherever it is, also where it does not change the result
        for (String filter : new String[]{ "{\"filter\": {\"_id\": 7}}",
                                           "{\"filter\": {\"_id\": {\"$gt\": 1}}}",
                                           "{\"filter\": {\"_id\": {\"$ne\": 1}}}",
                                           "{\"filter\": {\"_id\": {\"$nin\": [1, 2]}}}",
                                           "{\"filter\": {\"_id\": {\"$exists\": true}}}",
                                           "{\"filter\": {\"$or\": [{\"name\": \"n3\"}, {\"_id\": 1}]}}",
                                           "{\"filter\": {\"$not\": {\"_id\": 1}}}",
                                           "{\"filter\": {\"$and\": [{\"name\": {\"$in\": []}}, {\"_id\": 1}]}}" })
        {
            RowFilter.CustomExpression expression = index.customExpressionFor(currentTableMetadata(), text(filter));
            assertThat(index.expressionUsesPartitionKey(expression)).as(filter).isTrue();
        }
        for (String filter : new String[]{ "{}", "{\"filter\": {\"name\": \"n3\"}}", "{\"filter\": {\"a._id\": 1}}" })
        {
            RowFilter.CustomExpression expression = index.customExpressionFor(currentTableMetadata(), text(filter));
            assertThat(index.expressionUsesPartitionKey(expression)).as(filter).isFalse();
        }
        RowFilter.CustomExpression sorted = index.customExpressionFor(currentTableMetadata(),
                                                                      text("{\"sort\": {\"_id\": 1}}"));
        assertThat(index.expressionUsesPartitionKey(sorted)).isTrue();
        RowFilter.CustomExpression received = expressionOf(received(command("{\"filter\": {\"_id\": 7}}")));
        assertThatThrownBy(() -> index.expressionUsesPartitionKey(received))
        .isInstanceOf(IllegalArgumentException.class);
    }

    /** A plan is made for an expression that every row of the result matches only. */
    @Test
    public void testPlanOfAnExpressionUnderAnOr() throws IOException
    {
        RowFilter.Expression expression = command("{}").rowFilter().root().expressions().get(0);
        TableMetadata table = currentTableMetadata();
        RowFilter.Builder others = RowFilter.builder(false);
        others.add(table.getColumn(ColumnIdentifier.getInterned("doc", false)), Operator.EQ, text("{}"));
        RowFilter.Expression other = others.build().root().expressions().get(0);
        List<RowFilter.FilterElement> none = List.of();
        RowFilter.FilterElement or = new RowFilter.FilterElement(true, List.of(expression, other), none);
        RowFilter.FilterElement and = new RowFilter.FilterElement(false, List.of(expression, other), none);
        RowFilter.FilterElement otherOr = new RowFilter.FilterElement(true, List.of(other, other), none);
        RowFilter.FilterElement[] refused = { or,
                                              new RowFilter.FilterElement(false, List.of(other), List.of(or)),
                                              new RowFilter.FilterElement(false, List.of(expression), List.of(or)),
                                              new RowFilter.FilterElement(true, List.of(other), List.of(and)) };
        for (RowFilter.FilterElement root : refused)
        {
            RowFilter filter = filterOf(root);
            assertThatThrownBy(() -> reads.queryPlanFor(filter, false))
            .as(root.toString())
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cannot be under an OR");
        }
        RowFilter.FilterElement beside = new RowFilter.FilterElement(false, List.of(expression), List.of(otherOr));
        assertThat(reads.queryPlanFor(filterOf(and), false)).isNotNull();
        assertThat(reads.queryPlanFor(filterOf(beside), false)).isNotNull();
        assertThat(reads.queryPlanFor(filterOf(otherOr), false)).isNull();
    }

    private static RowFilter filterOf(RowFilter.FilterElement root)
    {
        return new RowFilter(root, false, IndexHints.NONE, OptimizerOptions.NONE)
        {
        };
    }

    @Test
    public void testLoggedExpressionMaxBytes()
    {
        int maxBytes = settings().logged_expression_max_bytes;
        assertThat(index.loggedExpressionMaxBytes()).isEqualTo(maxBytes);
        try
        {
            settings().logged_expression_max_bytes = 7;
            assertThat(index.loggedExpressionMaxBytes()).isEqualTo(7);
        }
        finally
        {
            settings().logged_expression_max_bytes = maxBytes;
        }
    }

    @Test
    public void testAggregateBound()
    {
        int maxRows = settings().count_max_rows;
        try
        {
            settings().count_max_rows = 7;
            assertThat(index.aggregateBound().maxRows).isEqualTo(7);
            assertThat(index.aggregateBound().messageBeyond).contains("more than 7 rows");
        }
        finally
        {
            settings().count_max_rows = maxRows;
        }
    }

    private List<ByteBuffer> partitionKeys(String filter)
    {
        return index.partitionKeysFor(index.customExpressionFor(currentTableMetadata(), text(filter)));
    }

    private void assertKeys(String filter, int... expected)
    {
        List<ByteBuffer> keys = new ArrayList<>();
        for (int k : expected)
            keys.add(key(k));
        assertThat(partitionKeys(filter)).as(filter).isEqualTo(keys);
    }

    @Test
    public void testExpressionsOfStatements() throws Throwable
    {
        IndexView view = index.lifecycle().view();
        String filter = "{\"filter\": {\"a\": 1}}";
        RowFilter.CustomExpression expression = index.customExpressionFor(currentTableMetadata(), text(filter));
        // the replicas get the nonce of the index before the text
        assertThat(expression.getValue()).isEqualTo(encoded(filter));
        assertThat(((JsonExpression) expression).text()).isEqualTo(text(filter));
        assertThat(index.customExpressionColumns()).containsExactly(view.column());
        assertThat(index.evaluatesCustomExpressions()).isTrue();

        assertThatThrownBy(() -> index.customExpressionFor(currentTableMetadata(), null))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("is null");
        assertThatThrownBy(() -> index.customExpressionFor(currentTableMetadata(), ByteBufferUtil.UNSET_BYTE_BUFFER))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("is unset");
        assertThatThrownBy(() -> index.customExpressionFor(currentTableMetadata(), ByteBuffer.allocate(0)))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("is empty");
        // a client cannot give the nonce
        assertThatThrownBy(() -> index.customExpressionFor(currentTableMetadata(), encoded(filter)))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("which only a node can add");
        assertInvalidMessage("Duplicate member name", select("{\"filter\": {\"a\": 1, \"a\": 2}}"));
        assertInvalidMessage("The expression of the JSON index " + indexName, select("{\"sort\": {\"a\": 1}}"));
        assertInvalidMessage("_id", "SELECT * FROM %s WHERE expr(" + indexName + ", '{\"filter\": {\"_id\": \"x\"}}')");
    }

    @Test
    public void testExpressionsThatAReplicaCannotEvaluate() throws Exception
    {
        String filter = "{\"filter\": {\"a\": 1}}";
        assertUnavailable(() -> index.customExpressionForReplica(currentTableMetadata(), text(filter)),
                          "does not start with a known layout");
        assertUnavailable(() -> index.customExpressionForReplica(currentTableMetadata(),
                                                                 ReplicaExpression.encode(OTHER_NONCE, List.of(),
                                                                                          text(filter))),
                          "another definition");
        assertUnavailable(() -> index.customExpressionForReplica(currentTableMetadata(),
                                                                 ReplicaExpression.encode(index.lifecycle().view()
                                                                                               .nonce(),
                                                                                          List.of(OTHER_NONCE),
                                                                                          text(filter))),
                          "another definition");
        // what the coordinator accepted and this node does not know
        assertUnavailable(() -> index.customExpressionForReplica(currentTableMetadata(),
                                                                 encoded("{\"filter\": {\"a\": {\"$near\": 1}}}")),
                          "cannot be read here");

        // the read of a command with another definition fails when its searcher is made
        RowFilter.Builder rows = RowFilter.builder(false);
        rows.add(new RowFilter.CustomExpression(currentTableMetadata(), index.getIndexMetadata(),
                                                ReplicaExpression.encode(OTHER_NONCE, List.of(), text(filter))));
        PartitionRangeReadCommand other = PartitionRangeReadCommand.allDataRead(currentTableMetadata(),
                                                                                FBUtilities.nowInSeconds());
        other = (PartitionRangeReadCommand) received(PartitionRangeReadCommand.create(currentTableMetadata(),
                                                                                       other.nowInSec(),
                                                                                       other.columnFilter(),
                                                                                       rows.build(),
                                                                                       other.limits(),
                                                                                       other.dataRange(),
                                                                                       null,
                                                                                       false));
        Index.QueryPlan plan = reads.queryPlanFor(other.rowFilter(), false);
        PartitionRangeReadCommand command = other;
        assertUnavailable(() -> plan.searcherFor(command), "another definition");
    }

    private static void assertUnavailable(ThrowingCall call, String message)
    {
        assertThatThrownBy(call::call).isInstanceOf(IndexExpressionUnavailableException.class)
                                      .hasMessageContaining(message)
                                      .satisfies(e -> assertThat(((IndexExpressionUnavailableException) e).getReason())
                                                      .isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE));
    }

    private interface ThrowingCall
    {
        void call() throws Exception;
    }

    @Test
    public void testShardsThatCannotBeRead() throws Exception
    {
        writeRows();
        PartitionRangeReadCommand command = received(command("{}"));
        shardsOpen = false;
        assertUnavailable(() -> search(command), "has no shard open");
        shardsOpen = true;

        // a shard closed meanwhile, as at the drop of the index
        IndexShard last = shards.get(1);
        last.close();
        closed.add(last);
        assertUnavailable(() -> search(command), "is closed");
        assertThat(openReaders).hasValue(0);
    }

    @Test
    public void testExpressionAfterTheDropOfTheIndex() throws Throwable
    {
        write(1, "{\"a\": 1}");
        write(2, "{\"a\": 2}");
        RowFilter.CustomExpression expression = index.customExpressionForReplica(currentTableMetadata(),
                                                                                 encoded("{\"filter\": {\"a\": 1}}"));
        for (IndexShard shard : shards)
        {
            shard.close();
            closed.add(shard);
        }
        dropIndex("DROP INDEX %s." + indexName);
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName)).isNull();
        assertThat(matches(expression, 1)).isTrue();
        assertThat(matches(expression, 2)).isFalse();
        // and one built afterwards, for a read in flight
        RowFilter.CustomExpression later = index.customExpressionForReplica(currentTableMetadata(),
                                                                            encoded("{\"filter\": {\"a\": 2}}"));
        assertThat(matches(later, 2)).isTrue();
    }

    @Test
    public void testPointReadsReceivedAroundTheDrop() throws Throwable
    {
        write(1, "{\"a\": 1}");
        String point = "SELECT * FROM %s WHERE k = 1 AND expr(" + indexName + ", ";
        String matching = point + "'{\"filter\": {\"_id\": 1, \"a\": 1}}')";
        // read before the drop, so evaluated with the instance of the index taken then
        ReadCommand accepting = received(parseReadCommand(matching));
        ReadCommand rejecting = received(parseReadCommand(point + "'{\"filter\": {\"_id\": 1, \"a\": 2}}')"));
        byte[] message = serialized(parseReadCommand(matching));
        for (IndexShard shard : shards)
        {
            shard.close();
            closed.add(shard);
        }
        dropIndex("DROP INDEX %s." + indexName);

        assertThat(keysOf(accepting)).containsExactly(1);
        assertThat(keysOf(rejecting)).isEmpty();
        // read after the drop
        ReadCommand after = received(message);
        assertUnavailable(() -> keysOf(after), "is not in the schema of this node");
    }

    /**
     * @return the keys of the rows that the command reads on this node, without an index
     */
    private static List<Integer> keysOf(ReadCommand command)
    {
        assertThat(command.indexQueryPlan()).isNull();
        List<Integer> keys = new ArrayList<>();
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    keys.add(Int32Type.instance.compose(partition.partitionKey().getKey()));
                }
            }
        }
        return keys;
    }

    private boolean matches(RowFilter.CustomExpression expression, int k)
    {
        SinglePartitionReadCommand read = SinglePartitionReadCommand.fullPartitionRead(currentTableMetadata(),
                                                                                       FBUtilities.nowInSeconds(),
                                                                                       decorated(k));
        try (ReadExecutionController controller = read.executionController();
             UnfilteredRowIterator partition = read.queryMemtableAndDisk(getCurrentColumnFamilyStore(), controller))
        {
            Row row = (Row) partition.next();
            assertThat(row.clustering()).isEqualTo(Clustering.EMPTY);
            return expression.isSatisfiedBy(currentTableMetadata(), decorated(k), row, read.nowInSec());
        }
    }

    @Test
    public void testFilterAppliedAfterTheIndex() throws Throwable
    {
        ReadCommand command = parseReadCommand("SELECT * FROM %s WHERE other = 1 AND expr(" + indexName +
                                               ", '{}') ALLOW FILTERING");
        Index.QueryPlan plan = reads.queryPlanFor(command.rowFilter(), false);
        assertThat(command.rowFilter().expressions()).hasSize(2);
        assertThat(plan.postIndexQueryFilter().expressions()).hasSize(1)
                                                             .allSatisfy(e -> assertThat(e.isCustom()).isFalse());
        assertThat(plan.getIndexes()).containsExactly(index);
        // above ONE, the coordinator fetches again the rows that a replica skipped as stale
        assertThat(plan.supportsReplicaFilteringProtection(command.rowFilter())).isTrue();
        assertThat(plan.supportsMultiRangeReadCommand()).isTrue();
    }

    @Test
    public void testMaxMovedAttemptsIsTheOption() throws Throwable
    {
        Index.QueryPlan plan = reads.queryPlanFor(command("{}").rowFilter(), false);
        int configured = settings().search_max_moved;
        try
        {
            settings().search_max_moved = configured + 3;
            assertThat(plan.maxMovedAttempts()).isEqualTo(configured + 3);
        }
        finally
        {
            settings().search_max_moved = configured;
        }
    }

    /** The writes that a query waits for are missing from an estimate, and each round would wait again. */
    @Test
    public void testQueryThatWaitsIsNotEstimated()
    {
        Index.QueryPlan plan = reads.queryPlanFor(command("{}").rowFilter(), false);
        assertThat(plan.shouldEstimateInitialConcurrency()).isTrue();
        assertThat(plan.maxReadinessWaitNanos()).isZero();
        Index.QueryPlan waiting = reads.queryPlanFor(command("{\"refresh\": \"wait_for\"}").rowFilter(), false);
        assertThat(waiting.shouldEstimateInitialConcurrency()).isFalse();
        assertThat(waiting.maxReadinessWaitNanos())
        .isEqualTo(TimeUnit.MILLISECONDS.toNanos(settings().refresh_max_interval_ms));
    }

    /** The plan declares its own order, which has to stay that of the interface. */
    @Test
    public void testOrderOfPlansIsTheDefaultOfTheInterface() throws Throwable
    {
        writeRows();
        Index.QueryPlan plan = reads.queryPlanFor(command("{}").rowFilter(), false);
        long estimate = plan.getEstimatedResultRows();
        assertThat(estimate).isPositive();
        Method compareTo = Index.QueryPlan.class.getMethod("compareTo", Index.QueryPlan.class);
        // calls the default on the plan, which overrides it
        MethodHandle ofInterface = MethodHandles.privateLookupIn(Index.QueryPlan.class, MethodHandles.lookup())
                                                .unreflectSpecial(compareTo, Index.QueryPlan.class);
        Set<Integer> signs = new HashSet<>();
        for (long rows : new long[]{ 0, estimate - 1, estimate, estimate + 1, Long.MAX_VALUE })
        {
            for (int indexes = 0; indexes <= 3; indexes++)
            {
                Set<Index> others = new HashSet<>();
                for (int i = 0; i < indexes; i++)
                    others.add(Mockito.mock(Index.class));
                Index.QueryPlan other = Mockito.mock(Index.QueryPlan.class);
                Mockito.when(other.getEstimatedResultRows()).thenReturn(rows);
                Mockito.when(other.getIndexes()).thenReturn(others);
                int expected = Integer.signum((int) ofInterface.invokeExact(plan, other));
                assertThat(Integer.signum(plan.compareTo(other))).as("%s rows, %s indexes", rows, indexes)
                                                                 .isEqualTo(expected);
                signs.add(expected);
            }
        }
        assertThat(signs).containsExactlyInAnyOrder(-1, 0, 1);
    }

    @Test
    public void testEstimate() throws Exception
    {
        writeRows();
        String filter = "{\"filter\": {\"name\": \"n1\"}}";
        PartitionRangeReadCommand command = command(filter);
        JsonExpression expression = (JsonExpression) expressionOf(command);
        long local = 0;
        QueryBuilder.PreparedQuery query = new QueryBuilder(documents).prepare(expression.ids().expression().filter(),
                                                                               expression.ids());
        for (IndexShard shard : shards)
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                local += reader.estimateMatches(query.bind(shard.dedicatedPaths()));
            }
        }
        assertThat(local).isPositive();
        estimates.set(0);

        assertThat(reads.queryPlanFor(command.rowFilter(), false).getEstimatedResultRows()).isEqualTo(local);
        assertThat(estimates).hasValue(shards.size());
        // the next pages of the query share it
        assertThat(reads.queryPlanFor(command(filter).rowFilter(), false).getEstimatedResultRows()).isEqualTo(local);
        assertThat(estimates).hasValue(shards.size());
        // a replica does not estimate, nor does a node without shards
        assertThat(reads.queryPlanFor(received(command).rowFilter(), false).getEstimatedResultRows()).isZero();
        shardsOpen = false;
        assertThat(reads.queryPlanFor(command("{}").rowFilter(), false).getEstimatedResultRows()).isZero();
        assertThat(estimates).hasValue(shards.size());
        assertThat(openReaders).hasValue(0);
    }

    /**
     * An estimate asks the shards until it is known how many ranges a read starts with. The two shards have about half
     * of the documents each.
     */
    @Test
    public void testEstimateAsksNoMoreShardsThanItNeeds() throws Exception
    {
        int rows = 500;
        for (int k = 0; k < rows; k++)
            indexDocument(k, "{\"n\": " + k + ", \"half\": " + k % 2 + ", \"tenth\": " + k % 10 + '}');
        refresh();

        // few rows, or none: less than a page, whichever shard has them
        assertThat(oneRound("{\"filter\": {\"n\": 7}}", 20, 1)).isTrue();
        assertThat(oneRound("{\"filter\": {\"n\": -1}}", 1, 1)).isTrue();
        assertThat(oneRound("{\"filter\": {\"n\": {\"$in\": [1, 2, 3, 4, 5, 6, 7, 8]}}}", 20, 1)).isTrue();
        // one shard has enough matches to tell how many there are
        assertThat(oneRound("{\"filter\": {\"half\": 0}}", 20, 1)).isFalse();
        // it has not here, and the number is above the page
        assertThat(oneRound("{\"filter\": {\"tenth\": 0}}", 20, 2)).isFalse();

        String half = "{\"filter\": {\"half\": 1}}";
        assertThat(plan(half).getEstimatedResultRows()).isBetween(rows / 3L, 2L * rows / 3);
        assertThat(plan("{\"filter\": {\"tenth\": 1}}").getEstimatedResultRows()).isEqualTo(rows / 10);

        // "few" for a page is kept, but does not answer for a smaller one, nor when the number is wanted
        String five = "{\"filter\": {\"n\": {\"$in\": [11, 12, 13, 14, 15]}}}";
        assertThat(oneRound(five, 100, 1)).isTrue();
        assertThat(oneRound(five, 100, 0)).isTrue();
        assertThat(oneRound(five, 1, 2)).isFalse();
        assertThat(oneRound(five, 100, 0)).isTrue();
        assertThat(plan(five).getEstimatedResultRows()).isEqualTo(5);
        assertThat(openReaders).hasValue(0);
    }

    private Index.QueryPlan plan(String expression)
    {
        return reads.queryPlanFor(command(expression).rowFilter(), false);
    }

    /** @param asked the shards that the estimate asks */
    private boolean oneRound(String expression, int limit, int asked)
    {
        PartitionRangeReadCommand command = command(expression).withUpdatedLimit(DataLimits.cqlLimits(limit));
        estimates.set(0);
        boolean oneRound = reads.queryPlanFor(command.rowFilter(), false).runsInOneRound(command);
        assertThat(estimates).as(expression).hasValue(asked);
        return oneRound;
    }

    /**
     * A read whose filter does not fit in the bytes of a read runs in reduced mode; when its timeout passes in the
     * middle, it ends as timed out, releases its readers, and the shards go on serving. The second filter has no
     * candidate, so that only the searches of the engine stop it.
     */
    @Test
    public void testReadInReducedModeThatTimesOut() throws Exception
    {
        writeRows();
        String[] filters = { "{\"filter\": {\"$or\": [{\"name\": \"n1\"}, {\"age\": {\"$gte\": 40}}, " +
                             "{\"tags\": \"t2\"}], \"address.zip\": {\"$gt\": 1001}}}",
                             "{\"filter\": {\"$or\": [{\"name\": \"n9\"}, {\"age\": {\"$gte\": 4000}}, " +
                             "{\"tags\": \"t9\"}], \"address.zip\": {\"$gt\": 1001}}}" };
        for (String filter : filters)
        {
            readBytes = 1;
            readsInReducedMode.set(0);
            AtomicLong questions = new AtomicLong();
            clock = () -> {
                questions.incrementAndGet();
                return approxTime.now();
            };
            List<Integer> expected = expected(command(filter));
            assertThat(search(monitored(filter))).as(filter).isEqualTo(expected);
            assertThat(readsInReducedMode).as(filter).hasValue(shards.size());
            long asked = questions.get();
            assertThat(asked).as(filter).isGreaterThan(10);

            // the timeout passes in the middle of the read
            readsInReducedMode.set(0);
            AtomicLong half = new AtomicLong();
            clock = () -> approxTime.now() + (half.incrementAndGet() > asked / 2 ? 2 * HOUR : 0);
            PartitionRangeReadCommand timedOut = monitored(filter);
            assertThatThrownBy(() -> search(timedOut)).as(filter).isInstanceOf(QueryCancelledException.class);
            assertThat(timedOut.isAborted()).isTrue();
            assertThat(half.get()).as(filter).isEqualTo(asked / 2 + 1);
            assertThat(readsInReducedMode.get()).as("a read that stopped in reduced mode").isPositive();
            assertThat(openReaders).hasValue(0);

            // the shards serve the next read
            clock = approxTime::now;
            readBytes = 64L << 20;
            assertThat(search(monitored(filter))).as(filter).isEqualTo(expected);
            assertThat(openReaders).hasValue(0);
        }
    }

    /**
     * Candidates whose rows are gone reach neither the matcher nor, once the engine holds them, the engine: the read
     * still asks at each of them whether it must stop.
     */
    @Test
    public void testReadOfDeletedRowsThatTimesOut() throws Exception
    {
        writeRows();
        for (int k = 0; k < ROWS; k++)
            execute("DELETE FROM %s WHERE k = ?", k);
        AtomicLong questions = new AtomicLong();
        clock = () -> {
            questions.incrementAndGet();
            return approxTime.now();
        };
        assertThat(search(monitored("{}"))).isEmpty();
        long asked = questions.get();
        assertThat(asked).isGreaterThan(ROWS);

        AtomicLong half = new AtomicLong();
        clock = () -> approxTime.now() + (half.incrementAndGet() > asked / 2 ? 2 * HOUR : 0);
        assertThatThrownBy(() -> search(monitored("{}"))).isInstanceOf(QueryCancelledException.class);
        assertThat(half.get()).isEqualTo(asked / 2 + 1);
        assertThat(openReaders).hasValue(0);
    }

    /**
     * @return the command of a replica, with a timeout of an hour from now
     */
    private PartitionRangeReadCommand monitored(String filter) throws IOException
    {
        PartitionRangeReadCommand command = received(command(filter));
        command.setMonitoringTime(approxTime.now(), false, HOUR, HOUR);
        return command;
    }
}
