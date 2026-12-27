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

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.service.reads.range.RangeCommandIterator;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.config.CassandraRelevantProperties.RANGE_READ_ENDPOINT_GROUPING_ENABLED;

/**
 * The plan of a range read with the custom expression of a JSON index: the searcher of the shards of this node, which
 * evaluates every row it returns with the matcher, so that the filter applied after it leaves the expression out. It
 * parses nothing, since a replica makes it while it reads the message. It accepts every index read result: their
 * tokens are Murmur3 by construction, and the index exists only on tables with that partitioner.
 * <p>
 * The coordinator continues each replica from the position where it stopped, and asks another replica for the ranges
 * of one that fails, is slow or has not indexed them. It uses the answer of a replica whose index is incomplete, and
 * warns the client.
 */
final class JsonQueryPlan implements Index.QueryPlan
{
    private final IndexReads reads;
    private final Index index;
    private final RowFilter.CustomExpression expression;
    private final RowFilter postIndexFilter;
    /** The index, and the path indexes that the expression of a statement uses. */
    private final Set<Index> indexes;
    /** Null until computed; a race computes it twice. */
    @Nullable
    private volatile IndexReads.Estimate estimate;
    /** The expression as {@link #readiness} parsed it, for the searcher; null before. */
    @Nullable
    private volatile JsonExpression parsed;
    /** Whether a replica reported an incomplete range: the threads that receive the answers set it. */
    private volatile boolean hasIncomplete;
    /** Whether the client was warned: the plan is the one of all the pages that an aggregation reads. */
    private boolean isWarned;

    /**
     * @param expression of the index, at the first level of {@code filter}, which is a conjunction
     */
    JsonQueryPlan(IndexReads reads, Index index, RowFilter filter, RowFilter.CustomExpression expression)
    {
        this.reads = reads;
        this.index = index;
        this.expression = expression;
        this.indexes = expression instanceof JsonExpression ? reads.indexesOf((JsonExpression) expression)
                                                            : Collections.singleton(index);
        this.postIndexFilter = filter.restrictFirstLevel(e -> e != expression);
    }

    @Override
    public Set<Index> getIndexes()
    {
        return indexes;
    }

    @Override
    public Index getFirst()
    {
        return index;
    }

    /**
     * @return the matches on this node, which only the coordinator of a statement knows: 0 on a replica
     */
    @Override
    public long getEstimatedResultRows()
    {
        return estimatedRows(0);
    }

    /** @param limit as in {@link IndexReads#estimate} */
    private long estimatedRows(long limit)
    {
        if (!(expression instanceof JsonExpression))
            return 0;
        IndexReads.Estimate known = estimate;
        if (known == null || !known.answers(limit))
        {
            known = reads.estimate((JsonExpression) expression, limit);
            estimate = known;
        }
        return known.rows;
    }

    /**
     * Not for a query that waits for the writes before it: these are not visible yet, so they are missing from the
     * estimate, and each further round would wait again.
     */
    @Override
    public boolean shouldEstimateInitialConcurrency()
    {
        return !waitsForRefresh();
    }

    /** @return whether the statement of this coordinator waits; false on a replica */
    private boolean waitsForRefresh()
    {
        return expression instanceof JsonExpression
               && ((JsonExpression) expression).ids().expression().waitsForRefresh();
    }

    /**
     * Fewer estimated results first, then fewer indexes, in the order of the default.
     */
    @Override
    public int compareTo(Index.QueryPlan other)
    {
        int results = Long.compare(getEstimatedResultRows(), other.getEstimatedResultRows());
        return results != 0 ? results : Integer.compare(1, other.getIndexes().size());
    }

    /**
     * @throws InvalidRequestException if this node does not group range reads by replica: only then the replicas are
     * continued from where they stopped, and each request searches all the ranges of a replica
     */
    @Override
    public void validate(ReadCommand command)
    {
        if (!RangeCommandIterator.isEndpointGroupingEnabled())
        {
            String cause = DseCompat.enabled()
                           ? "it is in DSE compatibility mode"
                           : "the system property " + RANGE_READ_ENDPOINT_GROUPING_ENABLED.getKey() + " is false";
            throw new InvalidRequestException("The JSON index " + index.getIndexMetadata().name + " cannot serve a " +
                                              "range read on this node, which does not group range reads by replica: " +
                                              cause);
        }
        index.validate(command);
    }

    @Override
    public Index.Searcher searcherFor(ReadCommand command)
    {
        return searcherFor(command, null);
    }

    @Override
    public Index.Searcher searcherFor(ReadCommand command, @Nullable IndexReadRequest request)
    {
        JsonExpression known = parsed;
        return reads.searcherFor(command, known == null ? expression : known, postIndexFilter, request);
    }

    @Override
    @Nullable
    public RequestFailureReason onReadResult(InetAddressAndPort endpoint, IndexReadResult result)
    {
        if (!result.incomplete.isEmpty())
            hasIncomplete = true;
        return null;
    }

    @Override
    public boolean usesStopPositions()
    {
        return true;
    }

    @Override
    @Nullable
    public Index.RowSpace rowSpace()
    {
        return SearchSpace.node();
    }

    @Override
    public boolean runsInOneRound(ReadCommand command)
    {
        // each node may hold less than a page, or nothing at all when this one has no shard to estimate from
        int limit = command.limits().count();
        return estimatedRows(limit) < limit;
    }

    @Override
    public boolean retriesPerRange()
    {
        return true;
    }

    @Override
    public boolean batchesCompletionReads()
    {
        return true;
    }

    @Override
    @Nullable
    public Future<?> readiness(ReadCommand command)
    {
        JsonExpression known = reads.parsed(command.metadata(), expression);
        parsed = known;
        return reads.readiness(command, known);
    }

    @Override
    public long maxReadinessWaitNanos()
    {
        if (!waitsForRefresh())
            return 0;
        return TimeUnit.MILLISECONDS.toNanos(DatabaseDescriptor.getRawConfig().json_index.refresh_max_interval_ms);
    }

    @Override
    public EndpointsForRange filterReplicas(Keyspace keyspace,
                                            ConsistencyLevel consistencyLevel,
                                            AbstractBounds<PartitionPosition> range,
                                            EndpointsForRange endpoints)
    {
        // the ranges that replicas report as not indexed are not remembered yet
        return endpoints;
    }

    @Override
    public boolean allowsDegradedReads()
    {
        return false;
    }

    /**
     * On the thread of the statement: once the rows are read, warns the client if the index can lack some, and gives
     * the failure of a pattern with too many terms the message that says what to do, as a replica sends only a reason.
     */
    @Override
    public Function<PartitionIterator, PartitionIterator> postProcessor(ReadCommand command)
    {
        return partitions -> new PartitionIterator()
        {
            @Override
            public boolean hasNext()
            {
                try
                {
                    return partitions.hasNext();
                }
                catch (ReadFailureException e)
                {
                    throw TooManyTermsFailure.of(e);
                }
            }

            @Override
            public RowIterator next()
            {
                try
                {
                    return partitions.next();
                }
                catch (ReadFailureException e)
                {
                    throw TooManyTermsFailure.of(e);
                }
            }

            @Override
            public void close()
            {
                try
                {
                    partitions.close();
                }
                finally
                {
                    warnIfIncomplete();
                }
            }
        };
    }

    private void warnIfIncomplete()
    {
        if (!hasIncomplete || isWarned)
            return;
        isWarned = true;
        // the coordinator has parsed it
        ((JsonExpression) expression).warnIncomplete(true, 0);
    }

    @Override
    public RowFilter postIndexQueryFilter()
    {
        return postIndexFilter;
    }

    @Override
    public boolean supportsReplicaFilteringProtection(RowFilter rowFilter)
    {
        return reads.supportsReplicaFilteringProtection(rowFilter);
    }

    @Override
    public boolean isTopK()
    {
        return false;
    }

    @Override
    public boolean isBM25()
    {
        return false;
    }

    @Override
    public boolean usesIndexFiltering()
    {
        return true;
    }

    @Override
    public boolean supportsMultiRangeReadCommand()
    {
        return true;
    }

    @Override
    public int maxMovedAttempts()
    {
        return DatabaseDescriptor.getRawConfig().json_index.search_max_moved;
    }
}
