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
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

import com.github.benmanes.caffeine.cache.Cache;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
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
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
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
import org.apache.cassandra.index.json.journal.FormatVersion;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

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
    private volatile long readBytes = 64L << 20;
    private volatile LongSupplier clock = approxTime::now;
    /** The name of the method of the engine that fails with an I/O error. */
    private volatile String failing;
    private final AtomicInteger readsInReducedMode = new AtomicInteger();
    private final AtomicInteger openReaders = new AtomicInteger();
    private final AtomicInteger estimates = new AtomicInteger();
    private final List<Integer> windows = new CopyOnWriteArrayList<>();
    private IndexReads reads;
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
            ShardCommitData first = new ShardCommitData(view.nonce(), FormatVersion.V1_0, 0, Map.of(), id, List.of(),
                                                        ShardRole.SERVING, slices.get(id), 200, List.of(), 1, 0);
            shards.add(IndexShard.create(factory, directory, first, PARTITIONER, 100));
        }
        reads = new IndexReads(index, index.lifecycle()::view, this::openShards, () -> clock.getAsLong());
    }

    @After
    public void closeShards() throws IOException
    {
        try
        {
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
            public DocumentSettings documentSettings()
            {
                return documents;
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
            if (method.getName().equals(failing))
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
        DecoratedKey key = decorated(k);
        long token = key.getToken().getLongValue();
        ByteBuffer value = UTF8Type.instance.decompose(json);
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, Long.MAX_VALUE, 0, Long.MAX_VALUE, value), 0,
                                                false);
        DocumentUpdate update = DocumentUpdate.replace(new DocumentBuilder(documents, shard.dedicatedPaths())
                                                       .document(DocumentBuilder.key(key.getKey(), token), stamp, value,
                                                                 false, PathIndexer.NONE));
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

    private PartitionRangeReadCommand command(String expression)
    {
        return (PartitionRangeReadCommand) parseReadCommand(select(expression));
    }

    /** The command as a replica reads it from a message. */
    private static <T extends ReadCommand> T received(T command) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, MessagingService.current_version);
            @SuppressWarnings("unchecked")
            T read = (T) ReadCommand.serializer.deserialize(new DataInputBuffer(out.toByteArray()),
                                                            MessagingService.current_version);
            return read;
        }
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
        Index.QueryPlan plan = reads.queryPlanFor(command.rowFilter(), false);
        assertThat(plan).isNotNull();
        List<Integer> keys = new ArrayList<>();
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = plan.searcherFor(command).search(controller))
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

    /**
     * Shards whose slices overlap would give keys out of order: the read fails rather than return them.
     */
    @Test
    public void testShardsWhoseSlicesOverlap() throws Exception
    {
        IndexView view = index.lifecycle().view();
        Path directory = ShardPaths.shardDirectory(folder.getRoot().toPath(), view.nonce(), 0, 2);
        ShardCommitData first = new ShardCommitData(view.nonce(), FormatVersion.V1_0, 0, Map.of(), 2, List.of(),
                                                    ShardRole.SERVING, new Range<>(MIN, MIN), 200, List.of(), 1, 0);
        IndexShard whole = IndexShard.create(factory, directory, first, PARTITIONER, 100);
        shards.add(whole);
        writeRows();
        for (int k = 0; k < ROWS; k++)
            indexDocument(whole, k, document(k));
        whole.engine().refresh();
        assertThatThrownBy(() -> search(received(command("{}")))).isInstanceOf(IllegalStateException.class)
                                                                 .hasMessageContaining("their slices overlap");
        assertThat(openReaders).hasValue(0);
    }

    @Test
    public void testEstimatesKeptAreBounded()
    {
        Cache<ByteBuffer, Long> kept = reads.estimates();
        for (int i = 0; i < 2 * IndexReads.ESTIMATES_MAX_ENTRIES; i++)
            reads.keep(text("{\"filter\": {\"a\": " + i + "}}"), i);
        kept.cleanUp();
        assertThat(kept.estimatedSize()).isPositive().isLessThanOrEqualTo(IndexReads.ESTIMATES_MAX_ENTRIES);

        int longest = IndexReads.ESTIMATE_MAX_TEXT_BYTES;
        for (int i = 0; i < 64; i++)
            reads.keep(text(i + "x".repeat(longest - String.valueOf(i).length())), i);
        kept.cleanUp();
        assertThat(kept.policy().eviction().get().weightedSize().getAsLong())
        .isLessThanOrEqualTo(IndexReads.ESTIMATES_MAX_BYTES);

        // a longer text is not kept; the key is a copy, so the text of the caller does not move
        IndexReads empty = new IndexReads(index, index.lifecycle()::view, this::openShards, approxTime::now);
        ByteBuffer atLimit = text("y".repeat(longest));
        ByteBuffer above = text("y".repeat(longest + 1));
        empty.keep(atLimit, 7);
        empty.keep(above, 8);
        assertThat(empty.estimates().getIfPresent(atLimit)).isEqualTo(7);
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

        // short-read protection makes a single-partition command with the plan of a range read
        Index.QueryPlan plan = reads.queryPlanFor(command(matching).rowFilter(), false);
        for (int k : new int[]{ 3, 4 })
        {
            SinglePartitionReadCommand command =
            SinglePartitionReadCommand.create(currentTableMetadata(), FBUtilities.nowInSeconds(),
                                              ColumnFilter.all(currentTableMetadata()), point.rowFilter(),
                                              DataLimits.NONE, decorated(k),
                                              new ClusteringIndexSliceFilter(Slices.ALL, false), plan);
            assertThat(search(command)).isEqualTo(k == 3 ? List.of(3) : List.of());
        }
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
     * @return the command of a replica, with a timeout of an hour from now
     */
    private PartitionRangeReadCommand monitored(String filter) throws IOException
    {
        PartitionRangeReadCommand command = received(command(filter));
        command.setMonitoringTime(approxTime.now(), false, HOUR, HOUR);
        return command;
    }
}
