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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.metrics.ClientRangeRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.transport.Dispatcher.RequestTime;
import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Counts the rows that match an expression from the indexes, without reading them. Whatever the consistency level, one
 * answer is used for each token: that of the replica first asked, or those of the ones that took its place. The count
 * ends once it has the maximum of the expression, whatever the other replicas answer.
 */
final class CountCoordinator implements SortReplicas.Transport
{
    private final PartitionRangeReadQuery range;
    private final JsonExpression expression;
    private final ConsistencyLevel consistency;
    private final RequestTime requestTime;
    private final JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
    private final long deadline;
    private final ReplicaRequests requests;
    /** By the answers used so far. */
    private long counted;
    /** The part of it that is not an estimate. */
    private long certain;
    /** How many documents the estimates are for. */
    private long undecided;

    /**
     * @param range the read of all the rows that match the expression
     */
    CountCoordinator(PartitionRangeReadQuery range,
                     JsonExpression expression,
                     ConsistencyLevel consistency,
                     RequestTime requestTime,
                     ReplicaRequests.Searches searches)
    {
        this.range = range;
        this.expression = expression;
        this.consistency = consistency;
        this.requestTime = requestTime;
        // not computeDeadline, which native_transport_timeout shortens
        this.deadline = requestTime.baseTimeNanos() + settings.aggregation_timeout.to(TimeUnit.NANOSECONDS);
        this.requests = new ReplicaRequests(range, expression, consistency, searches);
    }

    /**
     * @return the number of rows, at most the maximum of the expression
     */
    long count()
    {
        ClientRangeRequestMetrics metrics =
            ClientRequestsMetricsProvider.instance.metrics(range.metadata().keyspace).rangeMetrics;
        try (Closeable statement = SortStatements.counts().start())
        {
            long count = requests.search(null, false, this, deadline, this::count);
            // a maximum that is reached without them is certain
            if (undecided > 0 && certain < expression.maxCount())
                expression.warnUndecided(undecided);
            return count;
        }
        catch (UnavailableException e)
        {
            metrics.unavailables.mark();
            throw e;
        }
        catch (ReadTimeoutException e)
        {
            metrics.timeouts.mark();
            // else a replica failed, and no other one is left
            if (preciseTime.now() >= deadline)
                throw new CountTimeoutException(e, settings.aggregation_timeout.toString());
            throw e;
        }
        catch (ReadFailureException | OverloadedException e)
        {
            metrics.failures.mark();
            throw e;
        }
        finally
        {
            long latency = nanoTime() - requestTime.startedAtNanos();
            metrics.executionTimeMetrics.addNano(latency);
            metrics.serviceTimeMetrics.addNano(latency);
        }
    }

    private long count(SortReplicas replicas)
    {
        counted = 0;
        certain = 0;
        undecided = 0;
        int asked = 0;
        int known = replicas.start().size();
        while (asked < known)
        {
            List<SortMerge.Request> next = new ArrayList<>(known - asked);
            for (; asked < known; asked++)
                next.add(SortMerge.Request.whole(asked));
            SortMerge.Answers received = replicas.search(next);
            if (received == null)
                return expression.maxCount();
            add(received.answers);
            known += received.added.size();
        }
        return Math.min(counted, expression.maxCount());
    }

    private void add(List<SortAnswer> answers)
    {
        for (SortAnswer answer : answers)
        {
            if (answer == null)
                continue;
            counted += answer.count;
            certain += answer.count - answer.notes.getOrDefault(SortAnswer.Note.ESTIMATED_MATCHES, 0L);
            undecided += answer.notes.getOrDefault(SortAnswer.Note.UNDECIDED_DOCUMENTS, 0L);
        }
    }

    /** Uses the answers so far when they have the maximum, whatever the others would say. */
    private boolean isMaximumReached(List<SortAnswer> answers)
    {
        long count = counted;
        for (SortAnswer answer : answers)
            count += answer.count;
        if (count < expression.maxCount())
            return false;
        add(answers);
        return true;
    }

    @Override
    @Nullable
    public List<SortReplicas.Answer> search(List<SortReplicas.Request> asked,
                                            SortReplicas.Replacements replacements)
    {
        return requests.send(asked, this::message, replacements, deadline, this::isMaximumReached);
    }

    private SortRequest message(SortReplicas.Request request, int parts)
    {
        long elapsedNanos = Math.max(0, preciseTime.now() - requestTime.startedAtNanos());
        return SortRequest.count(TimeUUID.Generator.nextTimeUUID(), range.metadata().id,
                                 expression.getValue().duplicate(), request.tokens, request.acceptIncomplete,
                                 range.nowInSec(), elapsedNanos, !request.isCopy);
    }

    /** Says how the statement can have more time. */
    private static final class CountTimeoutException extends ReadTimeoutException
    {
        CountTimeoutException(ReadTimeoutException cause, String timeout)
        {
            super("The count did not end in json_index.aggregation_timeout (" + timeout + "). Restrict the filter, " +
                  "give it a max_count, or raise this timeout and the request timeout of the client",
                  cause.consistency, cause.received, cause.blockFor, cause.dataPresent);
            initCause(cause);
        }
    }
}
