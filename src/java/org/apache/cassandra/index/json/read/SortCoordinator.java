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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher.RequestTime;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Reads one page of a sorted query: {@link SortMerge} decides what to ask, {@link SortReplicas} which replica to ask,
 * and {@link ReplicaRequests} asks it.
 * <p>
 * The rows are read by key at the consistency level of the statement and matched here, so a page has no row that a read
 * at that level would not give. The keys are those that the index of one replica of each range has: the page lacks,
 * without a sign, a row that this replica did not receive or has not shown yet. A replica that waits for hints after it
 * was down is searched only when no other is left, and then with a warning. With {@code sort_searches_quorum} as many
 * replicas are searched as the level reads, so each row written at a level that overlaps it is on one of them.
 */
final class SortCoordinator implements SortReplicas.Transport, SortMerge.Rows<FilteredPartition>
{
    /** With one of these, the rows read are those of the last writes at the same level. */
    private static final Set<ConsistencyLevel> MAJORITIES = EnumSet.of(ConsistencyLevel.QUORUM,
                                                                       ConsistencyLevel.LOCAL_QUORUM,
                                                                       ConsistencyLevel.EACH_QUORUM,
                                                                       ConsistencyLevel.ALL);

    private final TableMetadata table;
    private final PartitionRangeReadQuery range;
    private final JsonExpression expression;
    private final SortOrder order;
    /** Gives the positions of the rows; null for a sort by score, whose rows have those of their entries. */
    @Nullable
    private final DocumentSort sort;
    private final ConsistencyLevel consistency;
    private final ClientState state;
    private final RequestTime requestTime;
    private final JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
    private final ReplicaRequests requests;
    private long largestRow;
    /** Of the page being read. */
    private SortMemory memory;
    @Nullable
    private SortPosition pageStart;

    /**
     * @param range the read of all the rows that match the expression, whose rows have the document
     */
    SortCoordinator(PartitionRangeReadQuery range,
                    JsonExpression expression,
                    DocumentSettings documents,
                    ConsistencyLevel consistency,
                    ClientState state,
                    RequestTime requestTime,
                    ReplicaRequests.Searches searches)
    {
        this.table = range.metadata();
        this.range = range;
        this.expression = expression;
        this.sort = expression.sort().text() == null ? new DocumentSort(documents, expression.sort()) : null;
        this.order = sort == null ? SortOrder.byScore() : sort.order();
        this.consistency = consistency;
        this.state = state;
        this.requestTime = requestTime;
        this.requests = new ReplicaRequests(range, expression, consistency, searches);
    }

    /**
     * @param pageStart only the rows after it are returned, null for all
     * @param skip how many rows are passed over first
     * @param wanted the rows of the page, at least 1
     */
    SortMerge.Page<FilteredPartition> page(@Nullable SortPosition pageStart, long skip, int wanted)
    {
        this.pageStart = pageStart;
        SortMerge.Page<FilteredPartition> page =
            requests.search(order, settings.sort_searches_quorum, this, deadline(),
                            replicas -> page(replicas, pageStart, skip, wanted));
        if (page.lacksEntries)
            expression.warnTooFewEntries(settings.search_max_limit);
        if (page.cutTexts > 0)
            expression.warnCutTexts(page.cutTexts);
        return page;
    }

    /**
     * @throws InvalidRequestException if a range has several replicas and the level does not read most of them
     */
    private void refuseOneOfSeveralReplicas()
    {
        if (MAJORITIES.contains(consistency))
            return;
        AbstractReplicationStrategy strategy = Keyspace.open(table.keyspace).getReplicationStrategy();
        for (Range<Token> part : requests.ringParts())
        {
            // the replicas that are down count: one of them may have rows that the others do not
            if (strategy.getNaturalReplicas(part.right).size() > 1)
                throw SortedQuery.refused(expression, "this release supports it only at QUORUM, LOCAL_QUORUM, " +
                                                      "EACH_QUORUM and ALL when the rows of the keyspace " +
                                                      table.keyspace + " have several replicas, not at " + consistency);
        }
    }

    private SortMerge.Page<FilteredPartition> page(SortReplicas replicas, @Nullable SortPosition pageStart, long skip,
                                                   int wanted)
    {
        refuseOneOfSeveralReplicas();
        if (sort == null && expression.sort().text().words().isEmpty())
            return SortMerge.Page.empty();
        try (SortMemory memory = new SortMemory(SearchSpace.node()))
        {
            this.memory = memory;
            return new SortMerge<>(order, replicas, this, replicas.start(), pageStart, skip, wanted,
                                   settings.fetch_window, settings.search_max_limit,
                                   settings.max_rejected_candidates, memory).run();
        }
        catch (IndexResultTooLargeException e)
        {
            throw ExpensiveQuery.refused(expression, e.getMessage(), e);
        }
        catch (SortMerge.TooManyUndecidedException e)
        {
            // the client is told to change the query, the operator that a replica can be behind
            String reason = "A sort of " + table + " by its JSON index " + expression.getTargetIndex().name +
                            ", searched on " + replicas.searched() + ", was refused: " + e.getMessage() +
                            ". Old versions of rows on these replicas have the same effect";
            ExpectedReadFailure.logAtLimitedRate(new IndexResultTooLargeException(reason));
            throw ExpensiveQuery.refused(expression, e.getMessage(), e);
        }
        catch (SortMerge.OldRowsException e)
        {
            RuntimeException refusal =
                IndexReads.unavailable(table, "a sort by its JSON index " + expression.getTargetIndex().name + ' ' +
                                              e.getMessage() + ", searched on " + replicas.searched());
            ExpectedReadFailure.logAtLimitedRate(refusal);
            throw failure((ExpectedReadFailure) refusal);
        }
        catch (IndexOverloadedException e)
        {
            throw failure(e);
        }
    }

    /** @return the read failure for a refusal of this node */
    private ReadFailureException failure(ExpectedReadFailure refusal)
    {
        return new ReadFailureException(consistency, 0, 1, false,
                                        Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(),
                                                                 refusal.getReason()));
    }

    private long deadline()
    {
        return requestTime.computeDeadline(Verb.JSON_INDEX_SEARCH_REQ.expiresAfterNanos());
    }

    @Override
    public List<SortReplicas.Answer> search(List<SortReplicas.Request> asked,
                                            SortReplicas.Replacements replacements)
    {
        return requests.send(asked, this::message, replacements, deadline(), null);
    }

    private SortRequest message(SortReplicas.Request request, int parts)
    {
        // half of what is left, for the rows of the entries
        long maxBytes = Math.max(1, memory.free() / 2 / parts);
        // a search by paths takes what it expects by itself, and goes on after what did not fit
        if (sort == null && !request.takesAllBytes)
            maxBytes = Math.min(maxBytes, SortSearch.expectedBytes(request.maxEntries));
        long elapsedNanos = Math.max(0, preciseTime.now() - requestTime.startedAtNanos());
        return new SortRequest(TimeUUID.Generator.nextTimeUUID(), table.id, expression.getValue().duplicate(),
                               request.tokens, pageStart, request.continueAfter, request.maxEntries, maxBytes,
                               request.acceptIncomplete, range.nowInSec(), elapsedNanos);
    }

    /**
     * Reads the rows at the level of the statement, and leaves out those that do not match. The filter is not given to
     * the replicas: one with an old version of a row could hide the new one.
     */
    @Override
    public Map<SortPosition, FilteredPartition> read(List<SortPosition> entries)
    {
        if (preciseTime.now() >= deadline())
            throw new ReadTimeoutException(consistency, 0, 1, false);
        List<SinglePartitionReadCommand> commands = new ArrayList<>(entries.size());
        Map<ByteBuffer, SortPosition> scored = new HashMap<>();
        for (SortPosition entry : entries)
        {
            DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(entry.key().array()));
            if (sort == null)
                scored.put(key.getKey(), entry);
            commands.add(SinglePartitionReadCommand.create(table, range.nowInSec(), range.columnFilter(),
                                                           RowFilter.none(), DataLimits.NONE, key,
                                                           SortSearch.WHOLE_PARTITION));
        }
        Map<SortPosition, FilteredPartition> rows = new HashMap<>();
        // the time of a read by key counts from its start, that of the statement is checked before each window
        try (PartitionIterator read = SinglePartitionReadCommand.Group.create(commands, DataLimits.NONE)
                                                                      .execute(consistency, state,
                                                                               RequestTime.forImmediateExecution()))
        {
            while (read.hasNext())
            {
                try (RowIterator partition = read.next())
                {
                    FilteredPartition row = FilteredPartition.create(partition);
                    largestRow = Math.max(largestRow, size(row));
                    SortPosition entry = scored.get(row.partitionKey().getKey());
                    SortPosition position = position(row, entry);
                    if (position != null)
                        rows.put(position, entry == null ? row : withScore(row, entry.score()));
                }
            }
        }
        return rows;
    }

    @Override
    public long size(FilteredPartition partition)
    {
        Row row = partition.getRow(Clustering.EMPTY);
        return partition.partitionKey().getKey().remaining() + (row == null ? 0 : row.dataSize());
    }

    @Override
    public long largest()
    {
        return largestRow;
    }

    /**
     * @return the row with its score beside its cells, for the selection of the statement
     */
    private FilteredPartition withScore(FilteredPartition partition, float score)
    {
        ColumnMetadata column = ColumnMetadata.syntheticScoreColumn(expression.documentColumn(), FloatType.instance);
        Cell<?> cell = BufferCell.live(column, 0, FloatType.instance.decompose(score));
        return FilteredPartition.create(Transformation.apply(partition.rowIterator(), new Transformation<RowIterator>()
        {
            @Override
            protected Row applyToRow(Row row)
            {
                Row.Builder scored = BTreeRow.unsortedBuilder();
                scored.newRow(row.clustering());
                scored.addPrimaryKeyLivenessInfo(row.primaryKeyLivenessInfo());
                row.cells().forEach(scored::addCell);
                scored.addCell(cell);
                return scored.build();
            }
        }));
    }

    /**
     * @param entry of a sort by score, else null
     * @return where the row is now, null when it does not match. One on which the filter or the sort fails is left out,
     * as in a query without a sort
     */
    @Nullable
    private SortPosition position(FilteredPartition partition, @Nullable SortPosition entry)
    {
        ByteBuffer document = expression.document(partition.getRow(Clustering.EMPTY), range.nowInSec());
        DecoratedKey key = partition.partitionKey();
        long deadline = deadline();
        try
        {
            if (document == null || !expression.matches(key, document, () -> preciseTime.now() >= deadline))
                return null;
        }
        catch (OperationStoppedException e)
        {
            throw new ReadTimeoutException(consistency, 0, 1, false);
        }
        return entry != null ? entry : expression.position(sort, key, document);
    }
}
