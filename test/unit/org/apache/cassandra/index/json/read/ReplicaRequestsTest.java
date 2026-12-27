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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_NOT_AVAILABLE;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_OVERLOADED;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Searches of simulated nodes that are slow, fail, go down, or lack some tokens. Whatever they do, the answers used
 * have each token of the ring once.
 */
public class ReplicaRequestsTest extends CQLTester
{
    private static final InetAddressAndPort A = SortReplicasTest.endpoint(1);
    private static final InetAddressAndPort B = SortReplicasTest.endpoint(2);
    private static final InetAddressAndPort C = SortReplicasTest.endpoint(3);
    private static final InetAddressAndPort D = SortReplicasTest.endpoint(4);
    private static final TokenIntervals LOW = TokenIntervals.of(Long.MIN_VALUE, -1);
    private static final TokenIntervals HIGH = TokenIntervals.of(0, Long.MAX_VALUE);
    private static final int NEVER = -1;

    private final Map<InetAddressAndPort, Node> nodes = new HashMap<>();
    private final List<SortReplicas.Request> sent = new CopyOnWriteArrayList<>();
    private final Set<InetAddressAndPort> cancelled = ConcurrentHashMap.newKeySet();
    private ScheduledExecutorService executor;
    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private DurationSpec.LongMillisecondsBound moveAfter;
    private PartitionRangeReadCommand range;
    private JsonExpression expression;

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        requireNetwork();
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    @Before
    public void createTableAndIndex() throws Exception
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        settings().allow_create = true;
        moveAfter = settings().search_move_after;
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("150ms");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String name = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        TableMetadata table = currentTableMetadata();
        expression = (JsonExpression) index.reads().customExpressionFor(table, ByteBufferUtil.bytes("{}"));
        range = PartitionRangeReadCommand.create(table, FBUtilities.nowInSeconds(), ColumnFilter.all(table),
                                                 RowFilter.builder(false).add(expression).build(), DataLimits.NONE,
                                                 DataRange.allData(table.partitioner));
        for (InetAddressAndPort endpoint : List.of(A, B, C, D))
            nodes.put(endpoint, new Node());
        executor = Executors.newScheduledThreadPool(2);
    }

    @After
    public void restore() throws Exception
    {
        executor.shutdownNow();
        assertThat(executor.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
        settings().search_move_after = moveAfter;
        settings().allow_create = allowCreate;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private static final class Node
    {
        int millis;
        @Nullable
        RequestFailureReason failure;
        TokenIntervals lacking = TokenIntervals.NONE;
        volatile boolean isDown;

        SortReplicas.Answer answer()
        {
            if (failure != null)
                return new SortReplicas.Answer(null, failure);
            List<SortAnswer.Report> excluded = lacking.intervals().isEmpty()
                                               ? List.of()
                                               : List.of(new SortAnswer.Report(lacking, SortAnswer.Reason.NOT_INDEXED,
                                                                               SortAnswer.Scope.ALL_QUERIES));
            return new SortReplicas.Answer(SortReplicasTest.answer(List.of(), null, excluded, List.of()), null);
        }
    }

    /** One statement, which searches every token of the ring once. */
    private final class Statement implements ReplicaRequests.Nodes, SortReplicas.Transport
    {
        final ReplicaRequests requests = new ReplicaRequests(range, expression, ConsistencyLevel.ONE, this);
        final long deadline;
        final Map<TimeUUID, SortReplicas.Request> byId = new ConcurrentHashMap<>();
        /** The tokens that each answer has. */
        final Map<SortAnswer, TokenIntervals> tokens = Collections.synchronizedMap(new HashMap<>());
        @Nullable
        Predicate<List<SortAnswer>> isEnough;

        Statement(long millis)
        {
            deadline = preciseTime.now() + TimeUnit.MILLISECONDS.toNanos(millis);
        }

        private SortRequest message(SortReplicas.Request request, int parts)
        {
            SortRequest message = new SortRequest(TimeUUID.Generator.nextTimeUUID(), range.metadata().id,
                                                  expression.getValue(), request.tokens, null, null, 1, 1, false, 1, 0);
            byId.put(message.id, request);
            return message;
        }

        @Override
        public List<SortReplicas.Answer> search(List<SortReplicas.Request> asked,
                                                SortReplicas.Replacements replacements)
        {
            return requests.send(asked, this::message, replacements, deadline, isEnough);
        }

        @Override
        public void search(InetAddressAndPort endpoint, SortRequest request, long deadline, NodeSearches.Reply reply)
        {
            sent.add(byId.get(request.id));
            Node node = nodes.get(endpoint);
            if (node.millis == NEVER)
                return;
            SortReplicas.Answer answer = node.answer();
            Runnable send = () -> {
                if (answer.failure != null)
                {
                    reply.failure(answer.failure);
                    return;
                }
                tokens.put(answer.answer, ReadRanges.difference(request.tokens, node.lacking));
                reply.answer(answer.answer);
            };
            if (node.millis == 0)
                send.run();
            else
                executor.schedule(send, node.millis, TimeUnit.MILLISECONDS);
        }

        @Override
        public void cancel(InetAddressAndPort endpoint, TimeUUID id)
        {
            cancelled.add(endpoint);
        }

        @Override
        public boolean isAlive(InetAddressAndPort endpoint)
        {
            return !nodes.get(endpoint).isDown;
        }

        /** Searches until every token has an answer, as a count does. */
        void run(SortReplicas.RingRange... ring)
        {
            SortReplicas replicas = new SortReplicas(List.of(ring), null, ConsistencyLevel.ONE, A, e -> true, this);
            int known = replicas.start().size();
            TokenIntervals answered = TokenIntervals.NONE;
            for (int asked = 0; asked < known; )
            {
                List<SortMerge.Request> next = new ArrayList<>();
                for (; asked < known; asked++)
                    next.add(SortMerge.Request.whole(asked));
                SortMerge.Answers received = replicas.search(next);
                if (received == null)
                    return;
                known += received.added.size();
                for (SortAnswer answer : received.answers)
                {
                    if (answer == null)
                        continue;
                    assertThat(ReadRanges.intersection(answered, tokens.get(answer)).intervals()).isEmpty();
                    answered = SortReplicas.union(answered, tokens.get(answer));
                }
            }
            assertThat(answered).isEqualTo(TokenIntervals.ALL);
        }
    }

    private static SortReplicas.RingRange range(TokenIntervals tokens, InetAddressAndPort... candidates)
    {
        return new SortReplicas.RingRange(tokens, List.of(candidates), 1);
    }

    private List<InetAddressAndPort> asked()
    {
        List<InetAddressAndPort> endpoints = new ArrayList<>();
        for (SortReplicas.Request request : sent)
            endpoints.add(request.endpoint);
        return endpoints;
    }

    private long millisOf(Runnable statement)
    {
        long start = preciseTime.now();
        statement.run();
        return TimeUnit.NANOSECONDS.toMillis(preciseTime.now() - start);
    }

    /** It keeps what it has done, though another one, as slow, took its place. */
    @Test
    public void replicaThatNeedsMostOfTheTime()
    {
        nodes.values().forEach(node -> node.millis = 1300);
        long millis = millisOf(() -> new Statement(2000).run(range(TokenIntervals.ALL, A, B, C)));
        assertThat(millis).isBetween(1290L, 1900L);
        assertThat(asked()).startsWith(A, B);
        assertThat(cancelled).contains(B).doesNotContain(A);
    }

    @Test
    public void silentReplicaIsReplacedSoon()
    {
        nodes.get(A).millis = NEVER;
        assertThat(millisOf(() -> new Statement(60_000).run(range(TokenIntervals.ALL, A, B, C))))
        .isBetween(150L, 5000L);
        assertThat(asked()).containsExactly(A, B);
        assertThat(cancelled).containsExactly(A);

        // the others say how long an answer takes
        sent.clear();
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("30s");
        assertThat(millisOf(() -> new Statement(60_000).run(range(LOW, A, B), range(HIGH, C, D)))).isLessThan(10_000);
        assertThat(asked()).containsExactly(A, C, B);
    }

    /** So is the one that takes its place, after a third of the time. */
    @Test
    public void twoSilentReplicas()
    {
        nodes.get(A).millis = NEVER;
        nodes.get(B).millis = NEVER;
        new Statement(3000).run(range(TokenIntervals.ALL, A, B, C));
        assertThat(asked()).containsExactly(A, B, C);
    }

    /** All may be busy: more searches would not help. */
    @Test
    public void manySlowReplicasAreNotReplaced()
    {
        for (InetAddressAndPort endpoint : List.of(A, B, C))
            nodes.get(endpoint).millis = 600;
        long middle = 1L << 62;
        Runnable search = () -> new Statement(5000).run(range(LOW, A, D), range(TokenIntervals.of(0, middle - 1), B, D),
                                                        range(TokenIntervals.of(middle, Long.MAX_VALUE), C, D));
        search.run();
        assertThat(asked()).containsExactly(A, B, C);

        int max = settings().search_max_moved;
        settings().search_max_moved = 3;
        try
        {
            sent.clear();
            search.run();
            assertThat(asked()).hasSizeGreaterThan(3).contains(D);
        }
        finally
        {
            settings().search_max_moved = max;
        }
    }

    /** Its tokens are searched while the others go on, not after them. */
    @Test
    public void failureWhileAnotherReplicaIsSlow()
    {
        nodes.get(A).failure = INDEX_NOT_AVAILABLE;
        nodes.get(B).lacking = TokenIntervals.of(5, 9);
        nodes.get(C).millis = 1200;
        nodes.get(D).millis = 1200;
        // D has the tokens of A, and C those that B lacks
        long millis = millisOf(() -> new Statement(2000).run(range(LOW, A, D), range(HIGH, B, C)));
        assertThat(millis).isLessThan(1900);
        assertThat(asked()).startsWith(A, B).contains(C, D);
    }

    @Test
    public void nodeThatGoesDown()
    {
        nodes.get(A).millis = NEVER;
        nodes.get(A).isDown = true;
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("60s");
        new Statement(60_000).run(range(TokenIntervals.ALL, A, B));
        assertThat(asked()).containsExactly(A, B);
    }

    /** What takes the place of a slow replica fails: the slow one is still waited for. */
    @Test
    public void slowReplicaWhoseSubstitutesFail()
    {
        nodes.get(A).millis = 800;
        nodes.get(B).failure = INDEX_NOT_AVAILABLE;
        nodes.get(C).lacking = HIGH;
        new Statement(10_000).run(range(TokenIntervals.ALL, A, B, C));
        assertThat(asked()).containsExactly(A, B, C);
        nodes.get(A).millis = NEVER;
        assertThatThrownBy(() -> new Statement(1000).run(range(TokenIntervals.ALL, A, B, C)))
        .isInstanceOf(ReadTimeoutException.class);
    }

    /** The refusals of several replicas at the same time are known before their tokens move. */
    @Test
    public void overloadedReplicas()
    {
        nodes.get(A).failure = INDEX_OVERLOADED;
        nodes.get(B).failure = INDEX_OVERLOADED;
        nodes.get(B).millis = 50;
        new Statement(10_000).run(range(LOW, A, B, C), range(HIGH, B, D));
        assertThat(asked()).startsWith(A, B).hasSize(4).contains(C, D);

        // a second one means that the cluster has no room
        assertThatThrownBy(() -> new Statement(10_000).run(range(TokenIntervals.ALL, A, B, C)))
        .isInstanceOf(ReadFailureException.class);
    }

    @Test
    public void enoughAnswersEndTheSearch()
    {
        nodes.get(C).millis = NEVER;
        Statement statement = new Statement(60_000);
        statement.isEnough = answers -> answers.size() == 1;
        assertThat(millisOf(() -> statement.run(range(LOW, A), range(HIGH, C)))).isLessThan(10_000);
        assertThat(cancelled).containsExactly(C);
    }

    /** Every token once, or an error when no replica of some token can answer. */
    @Test
    public void randomNodes()
    {
        Random random = new Random(1);
        List<InetAddressAndPort> endpoints = new ArrayList<>(List.of(A, B, C, D));
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("20ms");
        int complete = 0;
        for (int i = 0; i < 150; i++)
        {
            for (Node node : nodes.values())
            {
                node.millis = random.nextInt(8) == 0 ? NEVER : random.nextInt(3) == 0 ? random.nextInt(250) : 0;
                node.failure = random.nextInt(5) == 0 ? INDEX_NOT_AVAILABLE : null;
                long first = random.nextLong();
                node.lacking = random.nextInt(3) == 0
                               ? TokenIntervals.of(first, first + (Long.MAX_VALUE - Math.max(0, first)) / 2)
                               : TokenIntervals.NONE;
            }
            SortReplicas.RingRange[] ring = new SortReplicas.RingRange[4];
            boolean[] canAnswer = new boolean[]{ true };
            for (int r = 0; r < ring.length; r++)
            {
                Collections.shuffle(endpoints, random);
                TokenIntervals tokens = TokenIntervals.of(Long.MIN_VALUE + (r * (1L << 62)),
                                                          Long.MIN_VALUE + (r * (1L << 62)) + (1L << 62) - 1);
                List<InetAddressAndPort> candidates = new ArrayList<>(endpoints.subList(0, 3));
                ring[r] = new SortReplicas.RingRange(tokens, candidates, 1);
                TokenIntervals left = tokens;
                for (InetAddressAndPort candidate : candidates)
                {
                    Node node = nodes.get(candidate);
                    if (node.failure == null && node.millis != NEVER)
                        left = ReadRanges.intersection(left, node.lacking);
                }
                canAnswer[0] &= left.intervals().isEmpty();
            }
            try
            {
                new Statement(1500).run(ring);
                complete++;
                assertThat(canAnswer[0]).as("run %d", i).isTrue();
            }
            catch (ReadFailureException | ReadTimeoutException e)
            {
                boolean isBlocked = nodes.values().stream().filter(node -> node.millis == NEVER).count() > 0;
                assertThat(!canAnswer[0] || isBlocked).as("run %d", i).isTrue();
            }
        }
        assertThat(complete).isGreaterThan(60);
    }
}
