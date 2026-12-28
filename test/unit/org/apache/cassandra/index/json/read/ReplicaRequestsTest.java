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

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.WeakHashMap;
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

import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_BUILD_IN_PROGRESS;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_NOT_AVAILABLE;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_OVERLOADED;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_RESULT_TOO_LARGE;
import static org.apache.cassandra.exceptions.RequestFailureReason.READ_TOO_MANY_TOMBSTONES;
import static org.apache.cassandra.exceptions.RequestFailureReason.TIMEOUT;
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
    private final Map<InetAddressAndPort, Long> cancelledAt = new ConcurrentHashMap<>();
    /** The last answer of each node. */
    private final Map<InetAddressAndPort, WeakReference<SortAnswer>> answers = new ConcurrentHashMap<>();
    private ScheduledExecutorService executor;
    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private int maxMoved;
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
        maxMoved = settings().search_max_moved;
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
        settings().search_max_moved = maxMoved;
        settings().allow_create = allowCreate;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private static final class Node
    {
        volatile int millis;
        @Nullable
        RequestFailureReason failure;
        TokenIntervals lacking = TokenIntervals.NONE;
        SortAnswer.Reason reason = SortAnswer.Reason.NOT_INDEXED;
        volatile boolean refusesCopies;
        volatile boolean isDown;
        /** Its answer comes when this one is asked, just before the answer of that one. */
        @Nullable
        InetAddressAndPort answersBefore;
        @Nullable
        Runnable delayed;

        @Override
        public String toString()
        {
            return "after " + millis + " ms, failure " + failure + ", without " + lacking.intervals() + ' ' + reason +
                   (refusesCopies ? ", refuses copies" : "");
        }

        SortReplicas.Answer answer(SortReplicas.Request request)
        {
            if (failure != null)
                return new SortReplicas.Answer(null, failure);
            if (refusesCopies && request.isCopy)
                return new SortReplicas.Answer(null, INDEX_OVERLOADED);
            List<SortAnswer.Report> reports = lacking.intervals().isEmpty()
                                              ? List.of()
                                              : List.of(new SortAnswer.Report(lacking, reason,
                                                                              SortAnswer.Scope.ALL_QUERIES));
            boolean accepts = request.acceptIncomplete && reason == SortAnswer.Reason.INCOMPLETE;
            return new SortReplicas.Answer(SortReplicasTest.answer(List.of(), null, accepts ? List.of() : reports,
                                                                   accepts ? reports : List.of()), null);
        }
    }

    /** One statement, which searches every token of the ring once. */
    private final class Statement implements ReplicaRequests.Nodes, SortReplicas.Transport
    {
        final ReplicaRequests requests = new ReplicaRequests(range, expression, ConsistencyLevel.ONE, this);
        final long deadline;
        final Map<TimeUUID, SortReplicas.Request> byId = new ConcurrentHashMap<>();
        /** The tokens that each answer has. */
        final Map<SortAnswer, TokenIntervals> tokens = Collections.synchronizedMap(new WeakHashMap<>());
        @Nullable
        Predicate<List<SortAnswer>> isEnough;
        /** Of each request. */
        final List<Integer> partsOfMemory = new ArrayList<>();
        /** Whether the client is warned. */
        boolean lacksRows;

        Statement(long millis)
        {
            deadline = preciseTime.now() + TimeUnit.MILLISECONDS.toNanos(millis);
        }

        private SortRequest message(SortReplicas.Request request, int parts)
        {
            SortRequest message = new SortRequest(TimeUUID.Generator.nextTimeUUID(), range.metadata().id,
                                                  expression.getValue(), request.tokens, null, null, 1, 1, false, 1, 0);
            byId.put(message.id, request);
            partsOfMemory.add(parts);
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
            SortReplicas.Request asked = byId.get(request.id);
            sent.add(asked);
            Node node = nodes.get(endpoint);
            for (Node other : nodes.values())
            {
                if (endpoint.equals(other.answersBefore))
                    other.delayed.run();
            }
            if (node.answersBefore != null)
            {
                SortAnswer late = node.answer(asked).answer;
                node.delayed = () -> {
                    tokens.put(late, request.tokens);
                    reply.answer(late);
                };
            }
            if (node.millis == NEVER)
                return;
            SortReplicas.Answer answer = node.answer(asked);
            Runnable send = () -> {
                if (answer.failure != null)
                {
                    reply.failure(answer.failure);
                    return;
                }
                tokens.put(answer.answer, answer.answer.excluded.isEmpty()
                                          ? request.tokens
                                          : TokenIntervals.difference(request.tokens, node.lacking));
                answers.put(endpoint, new WeakReference<>(answer.answer));
                reply.answer(answer.answer);
            };
            if (node.millis == 0 || answer.failure == INDEX_OVERLOADED && node.refusesCopies)
                send.run();
            else
                executor.schedule(send, node.millis, TimeUnit.MILLISECONDS);
        }

        @Override
        public void cancel(InetAddressAndPort endpoint, TimeUUID id)
        {
            cancelled.add(endpoint);
            cancelledAt.putIfAbsent(endpoint, preciseTime.now());
        }

        @Override
        public boolean isAlive(InetAddressAndPort endpoint)
        {
            return !nodes.get(endpoint).isDown;
        }

        /** Searches until every token has an answer, as a count does. */
        void run(SortReplicas.RingRange... ring)
        {
            run(1, ring);
        }

        /**
         * @param copies how many replicas search each token
         */
        void run(int copies, SortReplicas.RingRange... ring)
        {
            SortReplicas replicas = new SortReplicas(List.of(ring), null, ConsistencyLevel.ONE, A, e -> true, this);
            int known = replicas.start().size();
            // the tokens that have one answer, those that have two...
            TokenIntervals[] answered = new TokenIntervals[copies];
            Arrays.fill(answered, TokenIntervals.NONE);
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
                    TokenIntervals more = tokens.get(answer);
                    for (int copy = 0; copy < copies; copy++)
                    {
                        TokenIntervals before = answered[copy];
                        answered[copy] = TokenIntervals.union(before, more);
                        more = TokenIntervals.intersection(before, more);
                    }
                    assertThat(more.intervals()).isEmpty();
                }
            }
            assertThat(answered).containsOnly(TokenIntervals.ALL);
            lacksRows = replicas.lacksReceivedRows();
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
        Statement statement = new Statement(2000);
        long millis = millisOf(() -> statement.run(range(TokenIntervals.ALL, A, B, C)));
        assertThat(millis).isBetween(1290L, 1900L);
        assertThat(asked()).startsWith(A, B);
        // both answers can be held at once
        assertThat(statement.partsOfMemory).startsWith(1, 2);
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

        settings().search_max_moved = 3;
        sent.clear();
        search.run();
        assertThat(asked()).hasSizeGreaterThan(3).contains(D);
    }

    /** Its tokens are searched while the others go on, not after them. */
    @Test
    public void failureWhileAnotherReplicaIsSlow()
    {
        nodes.get(B).lacking = TokenIntervals.of(5, 9);
        nodes.get(C).millis = 1200;
        nodes.get(D).millis = 1200;
        for (RequestFailureReason reason : List.of(INDEX_NOT_AVAILABLE, INDEX_BUILD_IN_PROGRESS))
        {
            sent.clear();
            nodes.get(A).failure = reason;
            // D has the tokens of A, and C those that B lacks
            long millis = millisOf(() -> new Statement(2000).run(range(LOW, A, D), range(HIGH, B, C)));
            assertThat(millis).isLessThan(1900);
            assertThat(asked()).startsWith(A, B).contains(C, D);
        }
    }

    @Test
    public void nodeThatGoesDown()
    {
        nodes.get(A).millis = NEVER;
        nodes.get(A).isDown = true;
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("60s");
        Statement statement = new Statement(60_000);
        statement.run(range(TokenIntervals.ALL, A, B));
        assertThat(statement.partsOfMemory).containsExactly(1, 1);
        assertThat(asked()).containsExactly(A, B);
    }

    /**
     * Two replicas search each token, and one of them goes down once the third one has been asked in place of the
     * other, which is only slow. The two that are left can answer.
     */
    @Test
    public void nodeThatGoesDownWhileAnotherIsSlow()
    {
        nodes.get(B).millis = 1200;
        nodes.get(C).millis = NEVER;
        for (int millis : new int[]{ 900, 250 })
        {
            sent.clear();
            nodes.get(C).isDown = false;
            nodes.get(D).millis = millis;
            executor.schedule(() -> nodes.get(C).isDown = true, 600, TimeUnit.MILLISECONDS);
            new Statement(60_000).run(2, new SortReplicas.RingRange(TokenIntervals.ALL, List.of(B, C, D), 2));
            // the third one takes the place of the one that is down, or the slow one when the third was faster
            assertThat(asked()).containsExactly(B, C, D, millis == 900 ? D : B);
        }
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
        // more than that A is silent
        nodes.get(A).millis = NEVER;
        assertThatThrownBy(() -> new Statement(1000).run(range(TokenIntervals.ALL, A, B, C)))
        .isInstanceOfSatisfying(ReadFailureException.class, failure -> assertThat(failure.failureReasonByEndpoint)
        .isEqualTo(Map.of(A, TIMEOUT, B, INDEX_NOT_AVAILABLE, C, INDEX_NOT_AVAILABLE)));
        for (InetAddressAndPort endpoint : List.of(B, C))
        {
            nodes.get(endpoint).millis = NEVER;
            nodes.get(endpoint).failure = null;
        }
        assertThatThrownBy(() -> new Statement(1000).run(range(TokenIntervals.ALL, A, B, C)))
        .isInstanceOf(ReadTimeoutException.class);
    }

    /** No other replica could answer: no one is asked or waited for any more. */
    @Test
    public void queryThatIsTooExpensive()
    {
        // for the one that takes the place of a slow replica
        nodes.get(A).millis = 30_000;
        nodes.get(B).failure = INDEX_RESULT_TOO_LARGE;
        assertTooExpensive(range(TokenIntervals.ALL, A, B, C));
        assertThat(asked()).containsExactly(A, B);
        assertThat(cancelled).containsExactly(A);

        // beside one that nobody can replace
        sent.clear();
        nodes.get(C).failure = INDEX_OVERLOADED;
        assertTooExpensive(range(LOW, B), range(HIGH, C));
        assertTooExpensive(range(LOW, C), range(HIGH, B));
        assertThat(asked()).containsExactlyInAnyOrder(B, C, B, C);

        // the answers received are enough
        Statement statement = new Statement(60_000);
        statement.isEnough = answers -> !answers.isEmpty();
        statement.run(range(LOW, B), range(HIGH, D));
    }

    /** A slow replica answers for everything just before the one that was to help it refuses. */
    @Test
    public void completeAnswerBesideAQueryThatIsTooExpensive()
    {
        nodes.get(A).millis = NEVER;
        nodes.get(A).answersBefore = B;
        nodes.get(B).failure = INDEX_RESULT_TOO_LARGE;
        new Statement(60_000).run(range(TokenIntervals.ALL, A, B, C));
        assertThat(asked()).containsExactly(A, B);
    }

    private void assertTooExpensive(SortReplicas.RingRange... ring)
    {
        assertThat(millisOf(() -> assertThatThrownBy(() -> new Statement(60_000).run(ring))
                                  .isInstanceOfSatisfying(ReadFailureException.class, e ->
                                      assertThat(e.failureReasonByEndpoint).containsEntry(B, INDEX_RESULT_TOO_LARGE))))
        .isLessThan(20_000);
    }

    /** What it lacks is searched again only when the ones that took its place cannot answer for everything. */
    @Test
    public void slowReplicaThatLeavesOutTokens()
    {
        nodes.get(A).millis = 1000;
        nodes.get(A).lacking = TokenIntervals.of(0, 100);
        nodes.get(B).millis = 1200;
        new Statement(2000).run(range(TokenIntervals.ALL, A, B));
        assertThat(asked()).containsExactly(A, B);

        sent.clear();
        nodes.get(A).millis = 300;
        nodes.get(B).millis = 600;
        nodes.get(B).failure = INDEX_NOT_AVAILABLE;
        new Statement(5000).run(range(TokenIntervals.ALL, A, B, C));
        // C is asked for all that B had, or for the few tokens that A lacks once it was dropped
        assertThat(asked()).containsExactly(A, B, C);

        sent.clear();
        nodes.get(C).failure = INDEX_NOT_AVAILABLE;
        nodes.get(C).millis = 100;
        new Statement(5000).run(range(TokenIntervals.ALL, A, B, C, D));
        assertThat(asked()).startsWith(A, B, C).contains(D);
    }

    /** The replica that took its place is at work: it is not asked again because nobody can help it. */
    @Test
    public void slowReplicaThatLeavesOutTokensBesideOneThatNobodyCanHelp()
    {
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("3s");
        nodes.get(A).millis = 250;
        nodes.get(A).lacking = TokenIntervals.of(Long.MIN_VALUE, Long.MIN_VALUE / 2);
        nodes.get(B).millis = 900;
        nodes.get(C).refusesCopies = true;
        new Statement(60_000).run(range(LOW, A, B, C), range(HIGH, D));
        assertThat(asked()).containsExactlyInAnyOrder(A, D, B, C);

        sent.clear();
        nodes.get(C).refusesCopies = false;
        nodes.get(C).lacking = TokenIntervals.ALL;
        nodes.get(C).reason = SortAnswer.Reason.INCOMPLETE;
        Statement statement = new Statement(60_000);
        statement.run(range(LOW, A, B, C), range(HIGH, D));
        assertThat(asked()).containsExactlyInAnyOrder(A, D, B, C);
        assertThat(statement.lacksRows).isFalse();
    }

    /** The answer lacks rows, and the client is warned: better than none. */
    @Test
    public void silentReplicaBesideIncompleteOnes()
    {
        nodes.get(A).millis = NEVER;
        for (InetAddressAndPort endpoint : List.of(B, C))
        {
            nodes.get(endpoint).lacking = TokenIntervals.of(0, 100);
            nodes.get(endpoint).reason = SortAnswer.Reason.INCOMPLETE;
        }
        for (SortReplicas.RingRange ring : List.of(range(TokenIntervals.ALL, A, B, C), range(TokenIntervals.ALL, B, A)))
        {
            sent.clear();
            Statement statement = new Statement(30_000);
            assertThat(millisOf(() -> statement.run(ring))).isLessThan(20_000);
            assertThat(statement.lacksRows).isTrue();
        }

        // it is waited for when it is not slow
        nodes.get(A).millis = 200;
        nodes.get(B).millis = 100;
        nodes.get(C).millis = 100;
        Statement statement = new Statement(30_000);
        statement.run(range(TokenIntervals.ALL, B, A, C));
        assertThat(statement.lacksRows).isFalse();
    }

    /** It does not hide behind the silence of another replica. */
    @Test
    public void failureOfTheLastReplica()
    {
        nodes.get(B).millis = NEVER;
        for (RequestFailureReason reason : List.of(READ_TOO_MANY_TOMBSTONES, INDEX_NOT_AVAILABLE, INDEX_OVERLOADED))
        {
            nodes.get(A).failure = reason;
            SortReplicas.RingRange[] ring = reason == READ_TOO_MANY_TOMBSTONES
                                            ? new SortReplicas.RingRange[]{ range(LOW, A, C), range(HIGH, B) }
                                            : new SortReplicas.RingRange[]{ range(LOW, A), range(HIGH, B) };
            assertThat(millisOf(() -> assertThatThrownBy(() -> new Statement(60_000).run(ring))
                                      .isInstanceOfSatisfying(ReadFailureException.class,
                                                              e -> assertThat(e.failureReasonByEndpoint)
                                                                   .isEqualTo(Map.of(A, reason)))))
            .isLessThan(10_000);
        }
    }

    /** One that leaves out all its tokens at once does not say how long a search takes. */
    @Test
    public void answerWithoutTokensIsNoMeasure()
    {
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("3s");
        nodes.get(A).lacking = TokenIntervals.ALL;
        nodes.get(B).millis = 700;
        nodes.get(C).millis = 700;
        new Statement(20_000).run(range(LOW, A, C), range(HIGH, B, D));
        assertThat(asked()).containsExactly(A, B, C);
    }

    /** It has its place on the replica for as long as it is not cancelled. */
    @Test
    public void slowerSideIsCancelledAtOnce()
    {
        nodes.get(A).millis = NEVER;
        nodes.get(C).millis = 1500;
        for (InetAddressAndPort loser : List.of(A, B))
        {
            cancelledAt.clear();
            sent.clear();
            settings().search_max_moved = 3;
            new Statement(60_000).run(range(LOW, A, B), range(HIGH, C));
            assertThat(asked()).containsExactly(A, C, B);
            assertThat(preciseTime.now() - cancelledAt.get(loser)).isGreaterThan(TimeUnit.MILLISECONDS.toNanos(500));
            // the first one is faster in the second round
            nodes.get(A).millis = 400;
            nodes.get(B).millis = NEVER;
        }
    }

    /** They run where there is room, and are asked again once they are needed. */
    @Test
    public void copiesThatAreRefused()
    {
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("600ms");
        nodes.get(A).millis = 900;
        nodes.get(B).refusesCopies = true;
        nodes.get(C).refusesCopies = true;
        new Statement(10_000).run(range(TokenIntervals.ALL, A, B, C));
        assertThat(asked()).containsExactly(A, B, C);
        assertThat(sent).extracting(request -> request.isCopy).containsExactly(false, true, true);

        sent.clear();
        nodes.get(A).failure = INDEX_NOT_AVAILABLE;
        new Statement(10_000).run(range(TokenIntervals.ALL, A, B, C));
        assertThat(asked()).containsExactly(A, B, C, B);
        assertThat(sent.get(3).isCopy).isFalse();
    }

    /** Another one that may refuse too is not asked, unless it does not answer soon. */
    @Test
    public void overloadedReplicaBesideOthers()
    {
        nodes.get(A).failure = INDEX_OVERLOADED;
        nodes.get(B).millis = 1200;
        nodes.get(C).millis = 1200;
        long millis = millisOf(() -> new Statement(2000).run(range(LOW, A, B, C), range(HIGH, B)));
        assertThat(millis).isLessThan(1900);
        assertThat(asked()).startsWith(A, B, C);

        sent.clear();
        nodes.get(B).millis = 600;
        new Statement(10_000).run(range(LOW, A, B), range(HIGH, B));
        assertThat(asked()).containsExactly(A, B, B);
    }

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

    /** Nobody can help the silent copy: the answer that lacks some tokens is used, and only those are asked again. */
    @Test
    public void answerWithoutSomeTokensBesideASilentCopy()
    {
        nodes.get(A).millis = 300;
        nodes.get(A).lacking = TokenIntervals.of(0, 100);
        nodes.get(B).millis = NEVER;
        nodes.get(C).lacking = TokenIntervals.of(-100, -1);
        assertThat(millisOf(() -> new Statement(6000).run(range(TokenIntervals.ALL, A, B, C)))).isLessThan(5000);
        assertThat(asked()).startsWith(A, B, C).endsWith(C);
        assertThat(sent.get(sent.size() - 1).tokens).isEqualTo(TokenIntervals.of(0, 100));
    }

    /** They had no room for a moment: once the first one is late, they are asked again and wait for a place. */
    @Test
    public void silentReplicaBesideOnesThatRefuseCopies()
    {
        nodes.get(A).millis = NEVER;
        nodes.get(B).refusesCopies = true;
        nodes.get(C).refusesCopies = true;
        assertThat(millisOf(() -> new Statement(6000).run(range(TokenIntervals.ALL, A, B, C)))).isLessThan(5000);
        assertThat(asked()).containsExactly(A, B, C, B);
        assertThat(sent.get(3).isCopy).isFalse();

        // the one that lets it wait does not answer: another one gets a copy, then a request that waits
        sent.clear();
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("1s");
        executor.schedule(() -> nodes.get(B).millis = NEVER, 1500, TimeUnit.MILLISECONDS);
        new Statement(9000).run(range(TokenIntervals.ALL, A, B, C));
        assertThat(asked()).containsExactly(A, B, C, B, C, C);
        assertThat(sent).extracting(request -> request.isCopy).containsExactly(false, true, true, false, true, false);
    }

    /** It answers soon: the others are too busy for a copy, and nothing takes a place in their queues. */
    @Test
    public void replicaThatIsALittleSlowBesideOnesThatRefuseCopies()
    {
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("3s");
        nodes.get(A).millis = 600;
        nodes.get(B).refusesCopies = true;
        nodes.get(C).refusesCopies = true;
        new Statement(60_000).run(range(LOW, A, B, C), range(HIGH, D));
        assertThat(asked()).containsExactlyInAnyOrder(A, D, B, C);
        assertThat(sent.stream().filter(request -> request.isCopy)).hasSize(2);
    }

    /** The rows of the last one are searched while there is time for it. */
    @Test
    public void twoSilentReplicasBesideAnIncompleteOne()
    {
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("3s");
        nodes.get(A).millis = NEVER;
        nodes.get(B).millis = NEVER;
        nodes.get(C).lacking = TokenIntervals.ALL;
        nodes.get(C).reason = SortAnswer.Reason.INCOMPLETE;
        Statement statement = new Statement(6000);
        assertThat(millisOf(() -> statement.run(range(TokenIntervals.ALL, A, B, C)))).isBetween(3900L, 5000L);
        assertThat(statement.lacksRows).isTrue();
    }

    /** By the time of the answer the silent one would be slow when it is too late to ask another one. */
    @Test
    public void silentReplicaBesideOneThatNeedsMuchOfTheTime()
    {
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("3s");
        nodes.get(A).millis = NEVER;
        nodes.get(B).millis = 2000;
        nodes.get(D).millis = 1500;
        assertThat(millisOf(() -> new Statement(6000).run(range(LOW, A, B), range(HIGH, D)))).isLessThan(5000);
        assertThat(asked()).containsExactlyInAnyOrder(A, D, B);
    }

    /** Its rows are complete, those of the other one are not. */
    @Test
    public void refusedCopyBesideAnIncompleteReplica()
    {
        nodes.get(A).millis = NEVER;
        nodes.get(B).refusesCopies = true;
        nodes.get(C).lacking = TokenIntervals.of(0, 100);
        nodes.get(C).reason = SortAnswer.Reason.INCOMPLETE;
        Statement statement = new Statement(6000);
        statement.run(range(TokenIntervals.ALL, A, B, C));
        assertThat(statement.lacksRows).isFalse();
        assertThat(asked()).containsExactly(A, B, C, B);
    }

    /** By the time of the other answers it is slow at once, but it is worth the wait: the client gets no warning. */
    @Test
    public void slowReplicaBesideAnIncompleteOne()
    {
        nodes.get(A).millis = 600;
        nodes.get(B).lacking = TokenIntervals.of(-100, -1);
        nodes.get(B).reason = SortAnswer.Reason.INCOMPLETE;
        Statement statement = new Statement(9000);
        assertThat(millisOf(() -> statement.run(range(LOW, A, B), range(HIGH, D)))).isLessThan(3000);
        assertThat(statement.lacksRows).isFalse();
        assertThat(asked()).containsExactly(A, D, B);
    }

    private static SortReplicas.RingRange twice(TokenIntervals tokens, InetAddressAndPort... candidates)
    {
        return new SortReplicas.RingRange(tokens, List.of(candidates), 2);
    }

    /**
     * The one that is left helps a replica whose answer lacks some tokens, which is used then. Two replicas search each
     * token.
     */
    @Test
    public void nodeThatGoesDownBesideAnAnswerWithoutSomeTokens()
    {
        nodes.get(B).millis = 500;
        nodes.get(B).lacking = TokenIntervals.of(-100, -1);
        nodes.get(C).millis = NEVER;
        nodes.get(D).millis = 1200;
        for (SortAnswer.Reason reason : List.of(SortAnswer.Reason.INCOMPLETE, SortAnswer.Reason.NOT_INDEXED))
        {
            sent.clear();
            nodes.get(B).reason = reason;
            nodes.get(C).isDown = false;
            executor.schedule(() -> nodes.get(C).isDown = true, 800, TimeUnit.MILLISECONDS);
            Statement statement = new Statement(60_000);
            if (reason == SortAnswer.Reason.INCOMPLETE)
                statement.run(2, twice(TokenIntervals.ALL, B, C, D));
            else
                statement.run(2, twice(LOW, B, C, D, A), twice(HIGH, B, C, D));
            assertThat(statement.lacksRows).isEqualTo(reason == SortAnswer.Reason.INCOMPLETE);
        }
    }

    /** The slow one that lost against its copy can still answer in place of the one that is silent. */
    @Test
    public void silentReplicaBesideABeatenOne()
    {
        nodes.get(B).millis = 250;
        nodes.get(C).millis = NEVER;
        assertThat(millisOf(() -> new Statement(6000).run(2, twice(TokenIntervals.ALL, B, C, D)))).isLessThan(5000);
        assertThat(asked()).containsExactly(B, C, D, B);
    }

    @Test
    public void nodeThatGoesDownAfterTheRequestThatAnotherOneLost()
    {
        nodes.get(B).millis = 1000;
        SortReplicas replicas = new SortReplicas(List.of(twice(TokenIntervals.ALL, B, C, D)), null,
                                                 ConsistencyLevel.ONE, A, e -> true, new Statement(60_000));
        assertThat(replicas.start()).hasSize(2);
        assertThat(replicas.search(List.of(SortMerge.Request.whole(0), SortMerge.Request.whole(1))).added).hasSize(1);
        assertThat(replicas.search(List.of(SortMerge.Request.whole(2))).answers.get(0)).isNotNull();
        assertThat(asked()).containsExactly(B, C, D);
        nodes.get(C).isDown = true;
        nodes.get(C).millis = NEVER;
        assertThat(replicas.search(List.of(SortMerge.Request.whole(1))).added).hasSize(1);
        assertThat(asked()).containsExactly(B, C, D, C, B);
    }

    @Test
    public void answerThatIsNotUsedIsFreed() throws Exception
    {
        nodes.get(A).millis = 400;
        nodes.get(A).lacking = TokenIntervals.of(-100, -1);
        nodes.get(B).millis = 700;
        nodes.get(C).millis = NEVER;
        settings().search_max_moved = 3;
        List<InetAddressAndPort> freed = new CopyOnWriteArrayList<>();
        Statement statement = new Statement(60_000);
        // the search goes on until the answer of A is freed
        statement.isEnough = received -> {
            if (received.isEmpty() || !answers.containsKey(B))
                return false;
            System.gc();
            for (InetAddressAndPort endpoint : List.of(A, B))
            {
                if (answers.get(endpoint).get() == null)
                    freed.add(endpoint);
            }
            return !freed.isEmpty();
        };
        assertThat(millisOf(() -> statement.run(range(LOW, A, B), range(HIGH, C)))).isLessThan(30_000);
        assertThat(asked()).startsWith(A, C, B);
        assertThat(freed).containsExactly(A);
    }

    /**
     * Every token as often as it is asked for when the nodes that answer have it, one of them silent or none, and an
     * error otherwise.
     */
    @Test
    public void randomNodes()
    {
        settings().search_move_after = new DurationSpec.LongMillisecondsBound("20ms");
        for (int copies = 1; copies <= 2; copies++)
        {
            Random random = new Random(copies);
            int complete = 0;
            for (int i = 0; i < 50; i++)
                complete += isComplete(random, copies, i) ? 1 : 0;
            assertThat(complete).isBetween(10, 48);
        }
    }

    private boolean isComplete(Random random, int copies, int run)
    {
        List<InetAddressAndPort> endpoints = new ArrayList<>(List.of(A, B, C, D));
        for (Node node : nodes.values())
        {
            node.millis = random.nextInt(3) == 0 ? random.nextInt(250) : 0;
            node.failure = random.nextInt(6) == 0 ? INDEX_NOT_AVAILABLE : null;
            long first = random.nextLong();
            node.lacking = random.nextInt(3) == 0
                           ? TokenIntervals.of(first, first + (Long.MAX_VALUE - Math.max(0, first)) / 2)
                           : TokenIntervals.NONE;
            node.reason = random.nextBoolean() ? SortAnswer.Reason.NOT_INDEXED : SortAnswer.Reason.INCOMPLETE;
            node.refusesCopies = random.nextInt(4) == 0;
        }
        if (random.nextInt(3) == 0)
            nodes.get(endpoints.get(random.nextInt(4))).millis = NEVER;
        SortReplicas.RingRange[] ring = new SortReplicas.RingRange[4];
        boolean canAnswer = true;
        for (int r = 0; r < ring.length; r++)
        {
            Collections.shuffle(endpoints, random);
            TokenIntervals tokens = TokenIntervals.of(Long.MIN_VALUE + (r * (1L << 62)),
                                                      Long.MIN_VALUE + (r * (1L << 62)) + (1L << 62) - 1);
            List<InetAddressAndPort> candidates = new ArrayList<>(endpoints.subList(0, 3));
            ring[r] = new SortReplicas.RingRange(tokens, candidates, copies);
            // the tokens that one of them has, those that two have
            TokenIntervals[] had = new TokenIntervals[copies];
            Arrays.fill(had, TokenIntervals.NONE);
            for (InetAddressAndPort candidate : candidates)
            {
                Node node = nodes.get(candidate);
                if (node.failure != null || node.millis == NEVER)
                    continue;
                TokenIntervals more = node.reason == SortAnswer.Reason.INCOMPLETE
                                      ? tokens
                                      : TokenIntervals.difference(tokens, node.lacking);
                for (int copy = 0; copy < copies; copy++)
                {
                    TokenIntervals before = had[copy];
                    had[copy] = TokenIntervals.union(before, more);
                    more = TokenIntervals.intersection(before, more);
                }
            }
            canAnswer &= TokenIntervals.difference(tokens, had[copies - 1]).intervals().isEmpty();
        }
        boolean isComplete;
        try
        {
            new Statement(3000).run(copies, ring);
            isComplete = true;
        }
        catch (ReadFailureException | ReadTimeoutException e)
        {
            isComplete = false;
        }
        assertThat(isComplete).as("run %d with %d copies: %s", run, copies, nodes).isEqualTo(canAnswer);
        return isComplete;
    }
}
