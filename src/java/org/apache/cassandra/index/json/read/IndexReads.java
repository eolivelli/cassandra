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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.math.LongMath;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.lifecycle.TableIndexes;
import org.apache.cassandra.index.json.metrics.ReadMetrics;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.FilterLimits;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.QuerySort;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The queries of a JSON index: its custom expressions, built from the text of a statement on the coordinator and
 * from the value of a message on a replica, and the plan of a range read with one, which searches the shards of the
 * document index on this node. A single-partition read has no plan: the expression evaluates its row. The keys that a
 * filter names by {@code _id} are given to the statement, for single-partition reads.
 * <p>
 * A replica fails a read with {@code INDEX_NOT_AVAILABLE} when it cannot evaluate the expression: the index is not
 * the document index here, the nonce of the expression is not that of the index, the value cannot be read, or no
 * shard is open. Another replica may serve the read.
 */
public final class IndexReads
{
    private static final Logger logger = LoggerFactory.getLogger(IndexReads.class);

    /** For how long the estimate of a filter is kept, so that the pages of a query share it. */
    @VisibleForTesting
    static final long ESTIMATE_LIFETIME_SECONDS = 10;

    /** The weight of the estimates kept: each weighs the bytes of its text and {@link #ESTIMATE_ENTRY_BYTES}. */
    @VisibleForTesting
    static final long ESTIMATES_MAX_BYTES = 1 << 20;

    /** What an entry of the estimates takes beside its text. */
    @VisibleForTesting
    static final int ESTIMATE_ENTRY_BYTES = 64;

    /** The most estimates kept, a consequence of their weight. */
    @VisibleForTesting
    static final long ESTIMATES_MAX_ENTRIES = ESTIMATES_MAX_BYTES / ESTIMATE_ENTRY_BYTES;

    /** The estimate of a longer text is not kept, so that one filter cannot evict all the others. */
    @VisibleForTesting
    static final int ESTIMATE_MAX_TEXT_BYTES = (int) (ESTIMATES_MAX_BYTES / 16);

    /**
     * The matches after which an estimate asks no other shard: the scaled number is then within about a third of
     * the one of all the shards, two standard deviations, when the matches are spread over the ring.
     */
    @VisibleForTesting
    static final int ESTIMATE_ENOUGH_MATCHES = 32;

    private final Index index;
    private final Supplier<IndexView> view;
    private final Supplier<ReadShards> shards;
    private volatile LongSupplier clock;
    private final RunningQueries queries;
    private final ReplicatedTokens replicated = new ReplicatedTokens();
    /** By the text of the filter. */
    private final Cache<ByteBuffer, Estimate> estimates;
    private final ReadMetrics metrics = new ReadMetrics();

    /**
     * @param view the index as the schema of its table says now
     * @param shards the open shards of the document index, null when none is open
     */
    public IndexReads(Index index, Supplier<IndexView> view, Supplier<ReadShards> shards)
    {
        this(index, view, shards, approxTime::now, RunningQueries.node());
    }

    /**
     * @param clock the approximate clock in nanoseconds against which the reads measure their timeout
     * @param queries where the reads register while they run
     */
    @VisibleForTesting
    IndexReads(Index index,
               Supplier<IndexView> view,
               Supplier<ReadShards> shards,
               LongSupplier clock,
               RunningQueries queries)
    {
        this.queries = queries;
        this.index = index;
        this.view = view;
        this.shards = shards;
        this.clock = clock;
        this.estimates = Caffeine.newBuilder()
                                 .expireAfterWrite(ESTIMATE_LIFETIME_SECONDS, TimeUnit.SECONDS)
                                 .maximumWeight(ESTIMATES_MAX_BYTES)
                                 .weigher((ByteBuffer text, Estimate estimate) ->
                                          text.remaining() + ESTIMATE_ENTRY_BYTES)
                                 .executor(ImmediateExecutor.INSTANCE)
                                 .build();
    }

    /** @return what the reads of this index measure */
    public ReadMetrics metrics()
    {
        return metrics;
    }

    /** @see Index#supportsExpression(RowFilter.Expression) */
    public boolean supportsExpression(RowFilter.Expression expression)
    {
        return false;
    }

    /** @see Index#supportsExpression(ColumnMetadata, Operator) */
    public boolean supportsExpression(ColumnMetadata column, Operator operator)
    {
        return false;
    }

    /** @see Index#filtersMultipleContains() */
    public boolean filtersMultipleContains()
    {
        return true;
    }

    /** The expression is a JSON text. @see Index#customExpressionValueType() */
    public AbstractType<?> customExpressionValueType()
    {
        return UTF8Type.instance;
    }

    /**
     * Parses and checks the text of a statement with the settings of this node, and puts the nonce of the document
     * index before it for the replicas.
     *
     * @throws InvalidRequestException if the expression is not valid, or if the index is not a document index
     * @see Index#customExpressionFor(TableMetadata, ByteBuffer)
     */
    public RowFilter.CustomExpression customExpressionFor(TableMetadata table, ByteBuffer value)
    {
        IndexView current = view.get();
        String name = current.metadata().name;
        if (value == null)
            throw new InvalidRequestException("The expression of the JSON index " + name + " is null");
        if (value == ByteBufferUtil.UNSET_BYTE_BUFFER)
            throw new InvalidRequestException("The expression of the JSON index " + name + " is unset");
        if (!value.hasRemaining())
            throw new InvalidRequestException("The expression of the JSON index " + name + " is empty");
        if (current.role() == IndexView.Role.PATH)
            throw new InvalidRequestException("The JSON index " + name + " is a path index: an expression names the " +
                                              "document index of the table");
        if (!current.handlesDocuments())
            throw new InvalidRequestException("The JSON index " + name + " cannot be queried: " + current.failure());
        try
        {
            QueryExpression expression = QueryExpressionParser.parseStatement(value,
                                                                              current.limits().maxNumberLength,
                                                                              current.vectorPaths(),
                                                                              current.options().indexedPaths(),
                                                                              current.textIndexes(),
                                                                              filterLimits());
            IdConditions ids = new IdConditions(expression, idType(table, current));
            QuerySort sort = querySort(expression, table, current);
            if (sort != null)
                checkValuePaths(expression.filter(), current);
            List<String> pathIndexNonces = pathIndexNonces(expression, sort, current.nonce());
            ByteBuffer encoded = ReplicaExpression.encode(current.nonce(), pathIndexNonces, value);
            ByteBuffer text = encoded.duplicate();
            text.position(text.limit() - value.remaining());
            return new JsonExpression(table, current.metadata(), encoded, text.slice(), current.nonce(),
                                      pathIndexNonces, ids, current.column(), sort, metrics);
        }
        catch (InvalidExpressionException e)
        {
            throw new InvalidRequestException("The expression of the JSON index " + name + ": " + e.getMessage());
        }
    }

    @Nullable
    private static QuerySort querySort(QueryExpression expression, TableMetadata table, IndexView view)
    throws InvalidExpressionException
    {
        return QuerySort.of(expression, table, view.sortPaths(), view.options().number(IndexOptions.SORT_KEY_BYTES),
                            view.options().idFormat());
    }

    /**
     * @return the nonces of the path indexes that declare the paths of the sort or analyze a text of the filter, in
     * ascending order
     */
    private static List<String> pathIndexNonces(QueryExpression expression,
                                                @Nullable QuerySort sort,
                                                String documentIndexNonce)
    {
        SortedSet<String> nonces = new TreeSet<>(expression.textIndexes());
        if (sort != null)
            nonces.addAll(sort.nonces());
        nonces.remove(documentIndexNonce);
        return new ArrayList<>(nonces);
    }

    private static FilterLimits filterLimits()
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        return FilterLimits.builder()
                           .maxInValues(settings.max_in_values)
                           .maxProperties(settings.max_filter_properties)
                           .maxObjects(settings.max_filter_objects)
                           .maxDepth(settings.max_filter_depth)
                           .maxPatterns(settings.max_filter_patterns)
                           .maxPatternBytes(settings.max_pattern_bytes)
                           .maxSortWords(settings.search_max_sort_words)
                           .build();
    }

    /**
     * @return the type of {@code _id}, null when the partition key has several columns
     */
    @Nullable
    private static IdType idType(TableMetadata table, IndexView view)
    {
        if (table.partitionKeyColumns().size() != 1)
            return null;
        return new IdType(table.partitionKeyColumns().get(0).type, view.limits().maxNumberLength,
                          view.options().idFormat());
    }

    /**
     * Parses the value of a message as this node's document index reads it. It depends on nothing that the drop of
     * the index releases, since the reads in flight call it afterwards.
     *
     * @throws IndexExpressionUnavailableException if this node cannot evaluate the expression
     * @see Index#customExpressionForReplica(TableMetadata, ByteBuffer)
     */
    public RowFilter.CustomExpression customExpressionForReplica(TableMetadata table, ByteBuffer value)
    {
        IndexView current = view.get();
        String name = current.metadata().name;
        if (!current.handlesDocuments())
            throw unavailable(table, "the index " + name + " is not the document index of the table here");
        ReplicaExpression received = value == null ? null : ReplicaExpression.decode(value);
        if (received == null)
            throw unavailable(table, "the expression of the index " + name + " does not start with a known layout");
        // the nonces stand for definitions; a range read checks them again against the shards it reads
        if (!received.documentIndexNonce().equals(current.nonce())
            || !pathIndexNonces(table).containsAll(received.pathIndexNonces()))
            throw unavailable(table, "the expression uses another definition of the index " + name);
        try
        {
            QueryExpression expression = QueryExpressionParser.parseReplica(received, current.limits().maxNumberLength,
                                                                            current.options().indexedPaths(),
                                                                            current.textIndexes());
            IdConditions ids = new IdConditions(expression, idType(table, current));
            QuerySort sort = querySort(expression, table, current);
            if (!received.pathIndexNonces().containsAll(pathIndexNonces(expression, sort, current.nonce())))
                throw unavailable(table, "the expression has a path that another index declares here");
            return new JsonExpression(table, current.metadata(), value, received.text(), received.documentIndexNonce(),
                                      received.pathIndexNonces(), ids, current.column(), sort, metrics);
        }
        catch (InvalidExpressionException e)
        {
            throw unavailable(table, "the expression of the index " + name + " cannot be read here: " +
                                     e.getMessage());
        }
    }

    /**
     * @return the nonces of the path indexes of the table in the schema
     */
    private static Set<String> pathIndexNonces(TableMetadata table)
    {
        Set<String> nonces = new HashSet<>();
        for (IndexMetadata path : TableIndexes.of(table).pathIndexes())
            nonces.add(path.options.get(IndexOptions.NONCE));
        return nonces;
    }

    /**
     * @return the failure of a read that the index cannot serve. The table may have been dropped meanwhile, which closes
     * the index: the read then fails as one that comes after the drop.
     */
    public static RuntimeException unavailable(TableMetadata table, String reason)
    {
        if (storeOf(table) == null)
            return new TableNotFoundException(table.id);
        return new IndexExpressionUnavailableException("A read of " + table + " cannot be served: " + reason);
    }

    /**
     * @return the failure of a read whose patterns have too many terms to read in a shard: another replica has about
     * the same
     */
    static RuntimeException tooManyTerms(TableMetadata table, JsonExpression expression)
    {
        return new IndexResultTooLargeException("A read of " + table + " with the JSON index " +
                                                expression.getTargetIndex().name + " failed: " +
                                                ExpensiveQuery.tooManyTerms("on this node"));
    }

    /**
     * Never opens the keyspace of the table, unlike {@link ColumnFamilyStore#getIfExists(TableMetadata)}, which waits
     * for the end of the drop of the keyspace and then throws.
     *
     * @return the store of the table, null when the table or its keyspace is dropped
     */
    @Nullable
    static ColumnFamilyStore storeOf(TableMetadata table)
    {
        Keyspace keyspace = Schema.instance.getKeyspaceInstance(table.keyspace);
        return keyspace == null ? null : keyspace.getIfExists(table.id);
    }

    /**
     * @return the column of the documents, which the matcher reads
     * @see Index#customExpressionColumns()
     */
    public Set<ColumnMetadata> customExpressionColumns()
    {
        ColumnMetadata column = view.get().column();
        return column == null ? Collections.emptySet() : Collections.singleton(column);
    }

    /**
     * The replicas build the expression of a message with {@link #customExpressionForReplica}.
     *
     * @see Index#evaluatesCustomExpressions()
     */
    public boolean evaluatesCustomExpressions()
    {
        return true;
    }

    /**
     * The keys of the equalities and {@code $in} on {@code _id} that every matching row satisfies, intersected when
     * there are several. The whole expression still applies to the rows of these keys. A sort reads no keys: the
     * statement would return their rows in token order.
     *
     * @param expression of a statement, made by {@link #customExpressionFor}
     * @return the serialized keys, each once, in the order the filter writes them; empty when no row can match;
     * {@code null} when the filter does not name its rows
     * @see Index#partitionKeysFor(RowFilter.CustomExpression)
     */
    @Nullable
    public List<ByteBuffer> partitionKeysFor(RowFilter.CustomExpression expression)
    {
        JsonExpression statement = statementExpression(expression);
        Set<ByteBuffer> restriction = statement.sort() == null ? statement.ids().restriction() : null;
        if (restriction == null)
            return null;
        List<ByteBuffer> keys = new ArrayList<>(restriction.size());
        // the expression keeps its keys, whose positions the caller may move
        for (ByteBuffer key : restriction)
            keys.add(key.duplicate());
        return keys;
    }

    private JsonExpression statementExpression(RowFilter.CustomExpression expression)
    {
        if (!(expression instanceof JsonExpression))
            throw new IllegalArgumentException("Not the expression of a statement on the JSON index " +
                                               index.getIndexMetadata().name + ": " +
                                               expression.getClass().getSimpleName());
        return (JsonExpression) expression;
    }

    /**
     * @return {@code fetch_window}, read when the statement is executed
     * @see Index#partitionKeysReadWindow()
     */
    public int partitionKeysReadWindow()
    {
        return DatabaseDescriptor.getRawConfig().json_index.fetch_window;
    }

    /**
     * @return the bound of {@code count_max_rows}, read when the statement is executed
     * @see Index#aggregateBound()
     */
    public Index.AggregateBound aggregateBound()
    {
        int maxRows = DatabaseDescriptor.getRawConfig().json_index.count_max_rows;
        return new Index.AggregateBound(maxRows, "The aggregates read more than " + maxRows + " rows that match the " +
                                                 "expression of the JSON index " + index.getIndexMetadata().name +
                                                 " (count_max_rows). Restrict the filter; in place of count(*), " +
                                                 "json_index_count counts any number of rows, approximately; a " +
                                                 "GROUP BY without OFFSET can also read smaller pages, since the " +
                                                 "bound holds for each page");
    }

    /**
     * @return {@code logged_expression_max_bytes}, read when a statement is logged
     * @see Index#loggedExpressionMaxBytes()
     */
    public int loggedExpressionMaxBytes()
    {
        return DatabaseDescriptor.getRawConfig().json_index.logged_expression_max_bytes;
    }

    /**
     * @param expression of a statement, made by {@link #customExpressionFor}
     * @return whether its filter has an operator on {@code _id} as it is written, wherever it is, or it sorts by it
     * @see Index#expressionUsesPartitionKey(RowFilter.CustomExpression)
     */
    public boolean expressionUsesPartitionKey(RowFilter.CustomExpression expression)
    {
        JsonExpression statement = statementExpression(expression);
        return statement.ids().expression().usesId() || statement.sort() != null && statement.sort().usesId();
    }

    /**
     * @param expression of a statement, made by {@link #customExpressionFor}
     * @see Index#ordersRows(RowFilter.CustomExpression)
     */
    public boolean ordersRows(RowFilter.CustomExpression expression)
    {
        return statementExpression(expression).sort() != null;
    }

    /**
     * @param expression of a statement, made by {@link #customExpressionFor}
     * @see Index#scoresRows(RowFilter.CustomExpression)
     */
    public boolean scoresRows(RowFilter.CustomExpression expression)
    {
        QuerySort sort = statementExpression(expression).sort();
        return sort != null && sort.text() != null;
    }

    /**
     * @param expression of a statement, made by {@link #customExpressionFor}, with a sort
     * @throws InvalidRequestException if the statement has no limit or one too large, or its cursor is not supported
     * @see Index#orderedQuery(RowFilter.CustomExpression, PartitionRangeReadQuery)
     */
    public ReadQuery orderedQuery(RowFilter.CustomExpression expression, PartitionRangeReadQuery range)
    {
        return new SortedQuery(range, statementExpression(expression),
                               () -> view.get().documentSettings(range.metadata()));
    }

    /**
     * @param expression of a statement, made by {@link #customExpressionFor}, without a sort
     * @see Index#countRows
     */
    public long countRows(RowFilter.CustomExpression expression, PartitionRangeReadQuery range,
                          ConsistencyLevel consistency, Dispatcher.RequestTime requestTime)
    {
        JsonExpression statement = statementExpression(expression);
        checkValuePaths(statement.ids().expression().filter(), view.get());
        return new CountCoordinator(range, statement, consistency, requestTime,
                                    NodeSearches.node()).count();
    }

    /** @see Index#isAnalyzed() */
    public boolean isAnalyzed()
    {
        return false;
    }

    /** @see Index#getAnalyzer(ByteBuffer) */
    public Optional<Index.Analyzer> getAnalyzer(ByteBuffer queriedValue)
    {
        return Optional.empty();
    }

    /** @see Index#getPostIndexQueryFilter(RowFilter) */
    public RowFilter getPostIndexQueryFilter(RowFilter filter)
    {
        return filter;
    }

    /** @see Index#getEstimatedResultRows() */
    public long getEstimatedResultRows()
    {
        return 0;
    }

    /** @see Index#validate(ReadCommand) */
    public void validate(ReadCommand command)
    {
    }

    /** @see Index#supportsReplicaFilteringProtection(RowFilter) */
    public boolean supportsReplicaFilteringProtection(RowFilter filter)
    {
        return true;
    }

    /** @see Index#searcherFor(ReadCommand) */
    @Nullable
    public Index.Searcher searcherFor(ReadCommand command)
    {
        return null;
    }

    /**
     * Does not parse the expression, since a replica calls it while it reads the message.
     *
     * @return the plan of a range read whose filter has a custom expression of this index at its first level, null
     * otherwise and for a single-partition read
     * @throws InvalidRequestException for a range read with an expression of this index under an {@code OR}: the
     * index would select the rows of one branch only
     * @see Index.Group#queryPlanFor(RowFilter, boolean)
     */
    @Nullable
    public Index.QueryPlan queryPlanFor(RowFilter filter, boolean singlePartition)
    {
        if (singlePartition)
            return null;
        if (hasExpressionUnderOr(filter.root(), false))
            throw new InvalidRequestException("An expression of the JSON index " + index.getIndexMetadata().name +
                                              " cannot be under an OR");
        for (RowFilter.Expression expression : filter.root().expressions())
        {
            if (isOfThisIndex(expression))
                return new JsonQueryPlan(this, index, filter, (RowFilter.CustomExpression) expression);
        }
        return null;
    }

    private boolean hasExpressionUnderOr(RowFilter.FilterElement element, boolean parentUnderOr)
    {
        boolean underOr = parentUnderOr || element.isDisjunction();
        if (underOr)
        {
            for (RowFilter.Expression expression : element.expressions())
            {
                if (isOfThisIndex(expression))
                    return true;
            }
        }
        for (RowFilter.FilterElement child : element.children())
        {
            if (hasExpressionUnderOr(child, underOr))
                return true;
        }
        return false;
    }

    private boolean isOfThisIndex(RowFilter.Expression expression)
    {
        if (!expression.isCustom())
            return false;
        IndexMetadata target = ((RowFilter.CustomExpression) expression).getTargetIndex();
        return target != null && target.name.equals(index.getIndexMetadata().name);
    }

    /** @see Index.Group#supportsMultipleContains() */
    public boolean supportsMultipleContains()
    {
        return false;
    }

    /** @see Index.Group#supportsDisjunction() */
    public boolean supportsDisjunction()
    {
        return false;
    }

    /**
     * @param expression of the filter of the command, the one of the plan
     * @param postIndexFilter the rest of the filter of the command
     * @param request what the coordinator asked of this replica, or {@code null}
     * @throws IndexExpressionUnavailableException if this node cannot evaluate the expression, or has no shard open
     * @throws IllegalStateException if the command is a single-partition read
     */
    Index.Searcher searcherFor(ReadCommand command,
                               RowFilter.CustomExpression expression,
                               RowFilter postIndexFilter,
                               @Nullable IndexReadRequest request)
    {
        // the plan is made for range reads only, and short-read protection, which copies it into the commands for more
        // rows of a partition, never asks a table without clustering columns for them
        if (command instanceof SinglePartitionReadCommand)
            throw new IllegalStateException("The JSON index " + index.getIndexMetadata().name + " has no plan for " +
                                            "a single-partition read of " + command.metadata());
        TableMetadata table = command.metadata();
        return new JsonSearcher(command, parsed(table, expression), postIndexFilter, openShards(table), request, queries,
                                clock);
    }

    /**
     * @return the expression of a statement on its coordinator, else the value of a message
     * @throws IndexExpressionUnavailableException if this node cannot evaluate the expression, or if it has a sort
     */
    JsonExpression parsed(TableMetadata table, RowFilter.CustomExpression expression)
    {
        JsonExpression parsed = expression instanceof JsonExpression
                                ? (JsonExpression) expression
                                : (JsonExpression) customExpressionForReplica(table, expression.getValue());
        if (parsed.sort() != null)
            throw unavailable(table, "the index " + index.getIndexMetadata().name + " cannot sort");
        return parsed;
    }

    private ReadShards openShards(TableMetadata table)
    {
        ReadShards open = shards.get();
        if (open == null)
            throw unavailable(table, "the index " + index.getIndexMetadata().name + " has no shard open");
        return open;
    }

    /**
     * @return what a range read waits for, so that it sees the writes that reached its shards before this call;
     * {@code null} when it does not wait
     * @throws RuntimeException which is an {@link org.apache.cassandra.exceptions.ExpectedReadFailure}, when the read
     * is refused
     */
    @Nullable
    Future<?> readiness(ReadCommand command, JsonExpression expression)
    {
        if (!expression.ids().expression().waitsForRefresh())
            return null;
        ReadRanges ranges = ReadRanges.of(command);
        return openShards(command.metadata()).awaitVisible(shard -> ranges.intersect(shard.lastCommit().slice()),
                                                           nanoTime(),
                                                           command.creationTimeNanos() + command.timeoutNanos());
    }

    /**
     * As {@link #readiness}, for a sort or a count: it waits for the writes that reached the shards before the
     * statement started, as far as this node can tell. Only the first request to a replica waits: what it saw, the
     * next ones see too.
     *
     * @param table of this index
     * @param deadlineNanos of the request
     * @throws IndexExpressionUnavailableException if this node cannot evaluate the expression, or if no shard is open
     * @throws RuntimeException which is an {@link org.apache.cassandra.exceptions.ExpectedReadFailure}, when the index
     * is not queryable on this node: the search does not wait to be refused
     */
    @Nullable
    Future<?> readiness(ColumnFamilyStore table, SortRequest request, long deadlineNanos)
    {
        if (request.continueAfter != null)
            return null;
        TableMetadata metadata = table.metadata();
        JsonExpression expression = (JsonExpression) customExpressionForReplica(metadata, request.expression);
        if (!expression.ids().expression().waitsForRefresh())
            return null;
        checkQueryability(table, expression);
        TokenIntervals tokens = request.tokens;
        return openShards(metadata).awaitVisible(shard -> ReadRanges.intersect(shard.lastCommit().slice(), tokens),
                                              nanoTime() - request.elapsedNanos,
                                              deadlineNanos);
    }

    /**
     * @param table of this index
     * @param awaitsHints whether this node waits for hints
     * @param stopped whether the request was cancelled or its time is over
     * @throws IndexExpressionUnavailableException if this node cannot evaluate the expression, or if no shard is open
     * @throws RuntimeException which is an {@link org.apache.cassandra.exceptions.ExpectedReadFailure}, when the index
     * is not queryable on this node
     */
    CountSearch countSearch(ColumnFamilyStore table, SortRequest request, boolean awaitsHints, BooleanSupplier stopped)
    {
        TableMetadata metadata = table.metadata();
        JsonExpression expression = (JsonExpression) customExpressionForReplica(metadata, request.expression);
        TokenIntervals tokens = replicatedAndQueryable(table, expression);
        return new CountSearch(table, request, expression, openShards(metadata), tokens, awaitsHints, queries, stopped);
    }

    /**
     * What the index lacks is looked at after the tokens, and before the readers: a node can get some tokens before it
     * has indexed their rows.
     *
     * @return the tokens of the table that this node replicates
     */
    private TokenIntervals replicatedAndQueryable(ColumnFamilyStore table, JsonExpression expression)
    {
        TokenIntervals tokens = replicated.get(table.keyspace);
        checkQueryability(table, expression);
        return tokens;
    }

    /**
     * @param table of this index
     * @param awaitsHints whether this node waits for hints
     * @param space for the memory of the entries
     * @param maxTasks how many tasks of the search run at once at most
     * @param stopped whether the request was cancelled or its time is over
     * @throws IndexExpressionUnavailableException if this node cannot evaluate the expression or sort by its paths, or
     * if no shard is open
     * @throws RuntimeException which is an {@link org.apache.cassandra.exceptions.ExpectedReadFailure}, when the index
     * is not queryable on this node
     */
    ReplicaSearch sortSearch(ColumnFamilyStore table,
                             SortRequest request,
                             boolean awaitsHints,
                             SearchSpace space,
                             int maxTasks,
                             BooleanSupplier stopped)
    {
        TableMetadata metadata = table.metadata();
        JsonExpression expression = (JsonExpression) customExpressionForReplica(metadata, request.expression);
        if (expression.sort() == null)
            throw unavailable(metadata, "the expression of the index " + index.getIndexMetadata().name +
                                        " has no sort");
        TokenIntervals tokens = replicatedAndQueryable(table, expression);
        ReadShards open = openShards(metadata);
        if (expression.sort().text() != null)
            return new ScoreSearch(table, request, expression, open, tokens, awaitsHints, queries, space, stopped);
        DocumentSort sort = new DocumentSort(open.documentSettings(), expression.sort());
        return new SortSearch(table, request, expression, sort, open, tokens, awaitsHints, queries, space, maxTasks,
                              stopped);
    }

    /**
     * @throws RuntimeException which is an {@link org.apache.cassandra.exceptions.ExpectedReadFailure}, when this index
     * or a path index that the expression uses is not queryable on this node
     */
    private void checkQueryability(ColumnFamilyStore table, JsonExpression expression)
    {
        for (Index used : indexesOf(table, expression))
            table.indexManager.checkQueryability(used);
    }

    /**
     * @return this index, and the path indexes that the expression uses which the table still has
     */
    Set<Index> indexesOf(JsonExpression expression)
    {
        ColumnFamilyStore table = expression.pathIndexNonces().isEmpty() ? null : storeOf(expression.table());
        return table == null ? Collections.singleton(index) : indexesOf(table, expression);
    }

    private Set<Index> indexesOf(ColumnFamilyStore table, JsonExpression expression)
    {
        Set<Index> used = new LinkedHashSet<>();
        used.add(index);
        for (Index other : table.indexManager.listIndexes())
        {
            if (expression.pathIndexNonces().contains(other.getIndexMetadata().options.get(IndexOptions.NONCE)))
                used.add(other);
        }
        return used;
    }

    /**
     * @throws IndexExpressionUnavailableException if the documents of the shard are not those of the index that the
     * expression names
     */
    static void checkDefinition(TableMetadata table,
                                JsonExpression expression,
                                IndexShard shard,
                                ShardCommitData commit)
    {
        RuntimeException failure = definitionFailure(table, expression, shard, commit);
        if (failure != null)
            throw failure;
    }

    /**
     * @return what {@link #checkDefinition} throws, null for nothing
     */
    @Nullable
    static RuntimeException definitionFailure(TableMetadata table,
                                              JsonExpression expression,
                                              IndexShard shard,
                                              ShardCommitData commit)
    {
        if (commit.nonce().equals(expression.documentIndexNonce())
            && shard.pathIndexes().values().containsAll(expression.pathIndexNonces()))
            return null;
        return unavailable(table, "the expression uses another definition of the index " +
                                     expression.getTargetIndex().name + " than the shard " + shard);
    }

    /**
     * @return a reader of the shard, whose documents all have the fields of the path indexes that the expression uses
     */
    static ShardReader acquireReader(TableMetadata table, JsonExpression expression, IndexShard shard)
    throws IOException
    {
        ShardReader reader;
        try
        {
            reader = shard.engine().acquireReader();
        }
        catch (IllegalStateException e)
        {
            throw unavailable(table, "the shard " + shard + " is closed");
        }
        // the shard does not name a dropped index any more before the first document without its fields
        RuntimeException failure = definitionFailure(table, expression, shard, shard.lastCommit());
        if (failure == null)
            return reader;
        reader.close();
        throw failure;
    }

    /**
     * As {@link #acquireReader}, from the views of a search, which close the reader.
     */
    static ShardReader readerOf(TableMetadata table, JsonExpression expression, SearchViews views, IndexShard shard)
    throws IOException
    {
        ShardReader reader = views.reader(shard);
        if (reader == null)
            throw unavailable(table, "the shard " + shard + " does not serve any more");
        // its views stay, but are not refreshed any more
        EngineFailedException broken = shard.engine().failure();
        if (broken != null)
            throw broken;
        checkDefinition(table, expression, shard, shard.lastCommit());
        return reader;
    }

    /**
     * @param clock against which the reads that start from now on measure their timeout
     */
    @VisibleForTesting
    void useClock(LongSupplier clock)
    {
        this.clock = clock;
    }

    /**
     * How many rows of this node match a filter, about.
     */
    static final class Estimate
    {
        /** That of a node which has no shard open, or whose shards cannot tell. */
        static final Estimate NONE = new Estimate(0, true);

        final long rows;
        /** Whether it counts every shard, or enough matches: otherwise it only tells that they are few. */
        private final boolean isPrecise;

        @VisibleForTesting
        Estimate(long rows, boolean isPrecise)
        {
            this.rows = rows;
            this.isPrecise = isPrecise;
        }

        /** @param limit as in {@link #estimate} */
        boolean answers(long limit)
        {
            return isPrecise || rows < limit;
        }
    }

    /**
     * The matches of the expression on this node, from the cost of its lead clause in its shards, as
     * {@link ShardReader#estimateMatches} gives it. A shard has the rows of a slice of the ring, so those of the shards
     * asked so far, the largest first, are scaled to the documents of all of them. No other shard is asked once the
     * scaled number is below the limit, or {@link #ESTIMATE_ENOUGH_MATCHES} are found. Kept for
     * {@link #ESTIMATE_LIFETIME_SECONDS} by the text of the filter. A filter with a pattern has none.
     *
     * @param limit the rows wanted, below which how many match makes no difference; 0 when it does
     */
    Estimate estimate(JsonExpression expression, long limit)
    {
        ReadShards open = shards.get();
        if (open == null)
            return Estimate.NONE;
        Filter filter = expression.ids().expression().filter();
        // the strings that match are not known before all are read, and each round of the read reads them again
        if (hasPattern(filter))
            return Estimate.NONE;
        Estimate kept = estimates.getIfPresent(expression.text());
        if (kept != null && kept.answers(limit))
            return kept;
        QueryBuilder.PreparedQuery query = new QueryBuilder(open.documentSettings()).prepare(filter, expression.ids());
        Map<IndexShard, Long> documents = new IdentityHashMap<>();
        long total = 0;
        for (IndexShard shard : open.shards())
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                documents.put(shard, reader.documents());
            }
            catch (IOException | IllegalStateException e)
            {
                return cannotEstimate(shard, e);
            }
            total += documents.get(shard);
        }
        List<IndexShard> largestFirst = new ArrayList<>(documents.keySet());
        largestFirst.sort(Comparator.comparing(documents::get, Comparator.reverseOrder()));
        long asked = 0;
        long matches = 0;
        Estimate estimate = Estimate.NONE;
        for (IndexShard shard : largestFirst)
        {
            if (asked == total)
                break;
            try (ShardReader reader = shard.engine().acquireReader())
            {
                matches = LongMath.saturatedAdd(matches, reader.estimateMatches(query.bind(shard.dedicatedPaths())));
            }
            catch (IOException | IllegalStateException e)
            {
                return cannotEstimate(shard, e);
            }
            asked += documents.get(shard);
            if (asked == total)
                estimate = new Estimate(matches, true);
            else
                estimate = new Estimate(Math.round((double) matches * total / asked),
                                        matches >= ESTIMATE_ENOUGH_MATCHES);
            if (estimate.answers(limit))
                break;
        }
        keep(expression.text(), estimate);
        return estimate;
    }

    /**
     * For a query whose matches are not verified on their rows.
     *
     * @throws InvalidRequestException if the filter asks for a value of the members of an object that is not at a value
     * path, which only the rows can tell
     */
    private static void checkValuePaths(Filter filter, IndexView view)
    {
        if (filter instanceof Filter.Group)
        {
            for (Filter member : ((Filter.Group) filter).members())
                checkValuePaths(member, view);
        }
        else if (filter instanceof Filter.Condition)
        {
            Filter.Condition condition = (Filter.Condition) filter;
            if (condition.operator().isHasValue() && !view.options().valuePaths().escaped().contains(condition.path()))
                throw new InvalidRequestException(String.format("The expression of the JSON index %s: $hasValue on " +
                                                                "the path %s, with a sort or in json_index_count, " +
                                                                "needs the path in the option %s of the index",
                                                                view.metadata().name,
                                                                EscapedPaths.quote(condition.path()),
                                                                IndexOptions.VALUE_PATHS));
        }
    }

    private static boolean hasPattern(Filter filter)
    {
        if (filter instanceof Filter.Group)
        {
            for (Filter member : ((Filter.Group) filter).members())
            {
                if (hasPattern(member))
                    return true;
            }
            return false;
        }
        return filter instanceof Filter.Condition && ((Filter.Condition) filter).operator().isPattern();
    }

    /** The shard failed or was closed meanwhile. */
    private Estimate cannotEstimate(IndexShard shard, Exception failure)
    {
        NoSpamLogger.log(logger, NoSpamLogger.Level.INFO, 1, TimeUnit.MINUTES,
                         "The shard {} of the JSON index {} cannot estimate the matches of a query: {}",
                         shard, index.getIndexMetadata().name, failure.toString());
        return Estimate.NONE;
    }

    @VisibleForTesting
    void keep(ByteBuffer text, Estimate estimate)
    {
        if (text.remaining() <= ESTIMATE_MAX_TEXT_BYTES)
            estimates.put(ByteBufferUtil.clone(text), estimate);
    }

    @VisibleForTesting
    Cache<ByteBuffer, Estimate> estimates()
    {
        return estimates;
    }
}
