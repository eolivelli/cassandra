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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The queries of the JSON indexes that run on this node: one entry from the start of a search to its end, with what
 * an operator sees of it. Ending the queries of a table makes each of them stop at its next question of the stop
 * signal and fail with {@code INDEX_NOT_AVAILABLE}, so that the coordinator can ask another replica; queries that
 * start afterwards are not affected, unless the table is {@link #refuse refused}.
 */
public final class RunningQueries
{
    private static final RunningQueries NODE = new RunningQueries(approxTime::now,
                                                                  () -> DatabaseDescriptor.getRawConfig()
                                                                                          .json_index
                                                                                          .logged_expression_max_bytes);

    private final Set<Query> queries = ConcurrentHashMap.newKeySet();
    /** Why the queries of a table are refused, by its id. */
    private final Map<TableId, String> refused = new ConcurrentHashMap<>();
    private final LongSupplier clock;
    private final IntSupplier maxExpressionBytes;

    /**
     * @param clock in nanoseconds, for the age of the queries
     * @param maxExpressionBytes the most bytes of an expression that an entry keeps
     */
    @VisibleForTesting
    RunningQueries(LongSupplier clock, IntSupplier maxExpressionBytes)
    {
        this.clock = clock;
        this.maxExpressionBytes = maxExpressionBytes;
    }

    public static RunningQueries node()
    {
        return NODE;
    }

    /**
     * @param text of the expression, which is cut to the bytes that the settings allow
     * @return the entry of the query, which the caller closes when the query ends
     * @throws RuntimeException the failure of a read that the index cannot serve, while the table is refused
     */
    Query register(TableMetadata table, String kind, ByteBuffer text)
    {
        Query query = new Query(table, kind, cut(text, maxExpressionBytes.getAsInt()), clock.getAsLong());
        queries.add(query);
        // after the entry is there: either this finds the refusal, or the refusal finds the entry
        String refusal = refused.get(table.id);
        if (refusal == null)
            return query;
        query.close();
        throw IndexReads.unavailable(table, refusal);
    }

    /**
     * @return the queries that run now, in any order
     */
    public List<Query> running()
    {
        return new ArrayList<>(queries);
    }

    /**
     * Refuses new queries of the table until {@link #accept}, then ends those that run.
     *
     * @param reason why, in the error of each query
     */
    public void refuse(TableId table, String reason)
    {
        refused.put(table, reason);
        end(table, reason);
    }

    /** Ends the refusal of the queries of the table, if any. */
    public void accept(TableId table)
    {
        refused.remove(table);
    }

    /**
     * Ends the queries of the table that run now. The caller refuses new queries of the table first: a query registered
     * after this call is not ended.
     *
     * @param reason why, in the error of each query
     * @return how many were running
     */
    public int end(TableId table, String reason)
    {
        int ended = 0;
        for (Query query : queries)
        {
            if (query.table.id.equals(table))
            {
                query.end(reason);
                ended++;
            }
        }
        return ended;
    }

    /**
     * @return the longest prefix of the UTF-8 text in at most {@code maxBytes} bytes that does not split a character
     */
    @VisibleForTesting
    static String cut(ByteBuffer text, int maxBytes)
    {
        int length = Math.min(text.remaining(), maxBytes);
        // a byte 10xxxxxx continues a character
        while (length < text.remaining() && length > 0 && (text.get(text.position() + length) & 0xC0) == 0x80)
            length--;
        ByteBuffer prefix = text.duplicate();
        prefix.limit(prefix.position() + length);
        return StandardCharsets.UTF_8.decode(prefix).toString();
    }

    /**
     * The phase of a query.
     */
    public enum Phase
    {
        /** The index gives the next candidate. */
        SEARCHING,
        /** The row of a candidate is read and matched. */
        READING
    }

    /**
     * A query running on this node. Its fields are written by the thread of the query and read by any thread.
     */
    public final class Query implements AutoCloseable
    {
        private final TimeUUID id = TimeUUID.Generator.nextTimeUUID();
        private final TableMetadata table;
        private final String kind;
        private final String expression;
        private final long startNanos;
        private volatile Phase phase = Phase.SEARCHING;
        /** Published without a fence, since only its thread writes it and readers may see it late. */
        private final AtomicLong documentsVisited = new AtomicLong();
        /** The count of the thread of the query. */
        private long visited;
        @Nullable
        private volatile String endedBecause;
        @Nullable
        private Runnable onEnd;

        private Query(TableMetadata table, String kind, String expression, long startNanos)
        {
            this.table = table;
            this.kind = kind;
            this.expression = expression;
            this.startNanos = startNanos;
        }

        public TimeUUID id()
        {
            return id;
        }

        public TableMetadata table()
        {
            return table;
        }

        public String kind()
        {
            return kind;
        }

        /** The text of the expression, cut. */
        public String expression()
        {
            return expression;
        }

        public long ageNanos()
        {
            return Math.max(0, clock.getAsLong() - startNanos);
        }

        public Phase phase()
        {
            return phase;
        }

        /** The candidates that the index gave. */
        public long documentsVisited()
        {
            return documentsVisited.get();
        }

        void phase(Phase phase)
        {
            if (this.phase != phase)
                this.phase = phase;
        }

        void visited()
        {
            documentsVisited.lazySet(++visited);
        }

        /**
         * For a query of several threads, which does not call {@link #visited()}.
         */
        void visited(long documents)
        {
            documentsVisited.addAndGet(documents);
        }

        private void end(String reason)
        {
            Runnable action;
            synchronized (this)
            {
                endedBecause = reason;
                action = onEnd;
            }
            if (action != null)
                action.run();
        }

        /**
         * @param action for a query that waits without looking at {@link #endedBecause()}: runs when the query is
         * ended, at once if it was already
         */
        void onEnd(Runnable action)
        {
            boolean isEnded;
            synchronized (this)
            {
                onEnd = action;
                isEnded = endedBecause != null;
            }
            if (isEnded)
                action.run();
        }

        /**
         * @return why the query was ended, or {@code null} if it was not
         */
        @Nullable
        String endedBecause()
        {
            return endedBecause;
        }

        @Override
        public void close()
        {
            queries.remove(this);
        }
    }
}
