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

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_BUILD_IN_PROGRESS;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_NOT_AVAILABLE;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_OVERLOADED;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_RANGE_INCOMPLETE;
import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_RESULT_TOO_LARGE;
import static org.apache.cassandra.exceptions.RequestFailureReason.READ_TOO_MANY_TOMBSTONES;
import static org.apache.cassandra.exceptions.RequestFailureReason.TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The choice of the replicas of a sorted query, and whole queries over simulated replicas that fail, that have not
 * indexed some ranges, and whose indexes are behind.
 */
public class SortReplicasTest
{
    private static final SortOrder ORDER = SortOrder.of(List.of(SortOrder.Field.ascending(Fields.ID_SORT_KEY)));
    private static final InetAddressAndPort A = endpoint(1);
    private static final InetAddressAndPort B = endpoint(2);
    private static final InetAddressAndPort C = endpoint(3);
    private static final InetAddressAndPort D = endpoint(4);
    private static final InetAddressAndPort E = endpoint(5);

    static InetAddressAndPort endpoint(int number)
    {
        try
        {
            return InetAddressAndPort.getByName("127.0.0." + number);
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    private static SortReplicas.RingRange range(long first, long last, int copies, InetAddressAndPort... candidates)
    {
        return new SortReplicas.RingRange(TokenIntervals.of(first, last), List.of(candidates), copies);
    }

    /** The requests of each call. */
    private final List<List<SortReplicas.Request>> sent = new ArrayList<>();
    /** Of the last call. */
    private SortReplicas.Replacements replacements;

    /** The replicas answer with this, without any entry when it gives null. */
    private SortReplicas replicas(List<SortReplicas.RingRange> ranges,
                                  Function<SortReplicas.Request, SortReplicas.Answer> answers)
    {
        return replicas(ranges, ORDER, answers);
    }

    private SortReplicas replicas(List<SortReplicas.RingRange> ranges, SortOrder order,
                                  Function<SortReplicas.Request, SortReplicas.Answer> answers)
    {
        return new SortReplicas(ranges, order, ConsistencyLevel.QUORUM, A, endpoint -> true, (requests, slow) -> {
            sent.add(requests);
            replacements = slow;
            List<SortReplicas.Answer> result = new ArrayList<>();
            for (SortReplicas.Request request : requests)
            {
                SortReplicas.Answer answer = answers.apply(request);
                result.add(answer == null ? indexed(TokenIntervals.NONE) : answer);
            }
            return result;
        });
    }

    private static SortReplicas.Answer failed(RequestFailureReason reason)
    {
        return new SortReplicas.Answer(null, reason);
    }

    private static SortReplicas.Answer indexed(TokenIntervals notIndexed)
    {
        return excluded(notIndexed, SortAnswer.Reason.NOT_INDEXED);
    }

    private static SortReplicas.Answer excluded(TokenIntervals tokens, SortAnswer.Reason reason)
    {
        return new SortReplicas.Answer(answer(List.of(), null, reports(tokens, reason), List.of()), null);
    }

    private static List<SortAnswer.Report> reports(TokenIntervals tokens, SortAnswer.Reason reason)
    {
        return tokens.intervals().isEmpty()
               ? List.of()
               : List.of(new SortAnswer.Report(tokens, reason, SortAnswer.Scope.ALL_QUERIES));
    }

    static SortAnswer answer(List<SortAnswer.Entry> entries, @Nullable SortPosition bound,
                             List<SortAnswer.Report> excluded, List<SortAnswer.Report> incomplete)
    {
        return new SortAnswer(entries, bound, excluded, incomplete, Map.of(), SortAnswer.Counters.NONE);
    }

    private static void run(SortReplicas replicas)
    {
        run(replicas, ORDER);
    }

    private static void run(SortReplicas replicas, SortOrder order)
    {
        try (SortMemory memory = memory())
        {
            new SortMerge<>(order, replicas, new Database(), replicas.start(), null, 0, 10, 128, 1000, 1000,
                            memory).run();
        }
    }

    private static SortMemory memory()
    {
        return new SortMemory(new SortMemoryTest.Space(1L << 40, 1L << 40));
    }

    private Map<InetAddressAndPort, TokenIntervals> sent(int call)
    {
        Map<InetAddressAndPort, TokenIntervals> tokens = new HashMap<>();
        for (SortReplicas.Request request : sent.get(call))
            assertThat(tokens.put(request.endpoint, request.tokens)).isNull();
        return tokens;
    }

    @Test
    public void thisNodeThenFewReplicas()
    {
        run(replicas(List.of(range(0, 9, 1, B, A), range(10, 19, 1, B, C), range(20, 29, 1, C, B)), request -> null));
        assertThat(sent).hasSize(1);
        assertThat(sent(0)).isEqualTo(Map.of(A, TokenIntervals.of(0, 9), B, TokenIntervals.of(10, 29)));
    }

    @Test
    public void severalReplicasOfEachRange()
    {
        run(replicas(List.of(range(0, 9, 2, C, B, A), range(10, 19, 2, B, C)), request -> null));
        assertThat(sent(0)).isEqualTo(Map.of(A, TokenIntervals.of(0, 9), C, TokenIntervals.of(0, 19),
                                             B, TokenIntervals.of(10, 19)));
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 9, 2, A)), request -> null)))
        .isInstanceOf(ReadFailureException.class);
    }

    @Test
    public void tokensOfAReplicaThatFailsGoToOthers()
    {
        run(replicas(List.of(range(0, 9, 1, A, B), range(10, 19, 1, A, C)),
                     request -> request.endpoint.equals(A) ? failed(INDEX_BUILD_IN_PROGRESS) : null));
        assertThat(sent).hasSize(2);
        assertThat(sent(1)).isEqualTo(Map.of(B, TokenIntervals.of(0, 9), C, TokenIntervals.of(10, 19)));
    }

    /** Only these, and never to a replica that had them. */
    @Test
    public void tokensNotIndexedGoToOthers()
    {
        run(replicas(List.of(range(0, 99, 1, A, B, C)), request -> {
            if (request.endpoint.equals(A))
                return indexed(TokenIntervals.of(20, 49));
            return request.endpoint.equals(B) ? indexed(TokenIntervals.of(30, 200)) : null;
        }));
        assertThat(sent).hasSize(3);
        assertThat(sent(1)).isEqualTo(Map.of(B, TokenIntervals.of(20, 49)));
        assertThat(sent(2)).isEqualTo(Map.of(C, TokenIntervals.of(30, 49)));
    }

    /** With two replicas of each token, the third one replaces both, each for other tokens. */
    @Test
    public void twoReplicasThatLackTokens()
    {
        List<SortReplicas.RingRange> ranges = List.of(range(0, 99, 2, A, B, C));
        run(replicas(ranges, request -> {
            if (request.endpoint.equals(A))
                return indexed(TokenIntervals.of(0, 9));
            return request.endpoint.equals(B) ? indexed(TokenIntervals.of(10, 19)) : null;
        }));
        assertThat(sent.get(1)).extracting(request -> request.endpoint).containsExactly(C, C);
        assertThat(sent.get(1)).extracting(request -> request.tokens)
                               .containsExactlyInAnyOrder(TokenIntervals.of(0, 9), TokenIntervals.of(10, 19));
        // the third one cannot be two copies of the same token
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 99, 2, A, B, C)),
                                              request -> request.endpoint.equals(C) ? null
                                                                                    : failed(INDEX_NOT_AVAILABLE))))
        .isInstanceOf(ReadFailureException.class);
    }

    @Test
    public void failureHasTheReasonOfEachReplica()
    {
        Map<InetAddressAndPort, RequestFailureReason> reasons = Map.of(A, INDEX_BUILD_IN_PROGRESS,
                                                                       B, INDEX_RANGE_INCOMPLETE);
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 9, 1, A, B)),
                                              request -> failed(reasons.get(request.endpoint)))))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.failureReasonByEndpoint).isEqualTo(reasons));
        assertThat(sent).hasSize(2);
    }

    @Test
    public void failureThatAnotherReplicaWouldRepeat()
    {
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 9, 1, A, B)),
                                              request -> failed(READ_TOO_MANY_TOMBSTONES))))
        .isInstanceOf(ReadFailureException.class);
        assertThat(sent).hasSize(1);
    }

    /** A second one means that the cluster has no room, not one replica. */
    @Test
    public void oneReplicaWithoutRoomIsReplacedOnce()
    {
        run(replicas(List.of(range(0, 9, 1, A, B, C)),
                     request -> request.endpoint.equals(A) ? failed(INDEX_OVERLOADED) : null));
        assertThat(sent).hasSize(2);
        sent.clear();
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 9, 1, A, B, C)),
                                              request -> request.endpoint.equals(C) ? null : failed(INDEX_OVERLOADED))))
        .isInstanceOf(ReadFailureException.class);
        assertThat(sent).hasSize(2);
    }

    /** The tokens of one do not go to the other, which has just refused. */
    @Test
    public void replicasThatFailTogether()
    {
        List<SortReplicas.RingRange> ranges = List.of(range(0, 9, 1, A, B, C), range(10, 19, 1, B, D, E));
        run(replicas(ranges, request -> request.endpoint.equals(A) || request.endpoint.equals(B)
                                        ? failed(INDEX_OVERLOADED)
                                        : null));
        assertThat(sent).hasSize(2);
        assertThat(sent(1)).isEqualTo(Map.of(C, TokenIntervals.of(0, 9), D, TokenIntervals.of(10, 19)));

        // one that failed for other tokens is better than none
        sent.clear();
        run(replicas(List.of(range(0, 9, 1, A, B), range(10, 19, 1, B, C)), request -> {
            if (sent.size() > 1)
                return null;
            return request.endpoint.equals(A) || request.endpoint.equals(B) ? failed(INDEX_NOT_AVAILABLE) : null;
        }));
        assertThat(sent(1)).isEqualTo(Map.of(B, TokenIntervals.of(0, 9), C, TokenIntervals.of(10, 19)));
    }

    private Map<InetAddressAndPort, TokenIntervals> replace(SortReplicas.Request request, TokenIntervals tokens,
                                                            RequestFailureReason reason)
    {
        List<SortReplicas.Request> requests = replacements.replace(request, tokens, reason, false, Set.of());
        if (requests == null)
            return null;
        Map<InetAddressAndPort, TokenIntervals> given = new HashMap<>();
        for (SortReplicas.Request substitute : requests)
        {
            assertThat(substitute.isSubstitute).isTrue();
            assertThat(substitute.continueAfter).isNull();
            assertThat(substitute.maxEntries).isEqualTo(request.maxEntries);
            given.put(substitute.endpoint, substitute.tokens);
        }
        return given;
    }

    /** Others, each once, as long as one is left for all the tokens. */
    @Test
    public void slowReplicaIsReplaced()
    {
        TokenIntervals tokens = TokenIntervals.of(0, 9);
        run(replicas(List.of(range(0, 9, 1, A, B, C), range(10, 19, 1, D)), request -> {
            if (request.endpoint.equals(D))
            {
                assertThat(replace(request, request.tokens, TIMEOUT)).isNull();
                return null;
            }
            assertThat(replace(request, tokens, TIMEOUT)).isEqualTo(Map.of(B, tokens));
            assertThat(replace(request, tokens, TIMEOUT)).isEqualTo(Map.of(C, tokens));
            assertThat(replace(request, tokens, TIMEOUT)).isNull();
            return null;
        }));
        // nobody has the last tokens: nothing is given
        run(replicas(List.of(range(0, 9, 1, A, B), range(10, 19, 1, A)), request -> {
            assertThat(replace(request, request.tokens, TIMEOUT)).isNull();
            assertThat(replace(request, tokens, TIMEOUT)).isEqualTo(Map.of(B, tokens));
            return null;
        }));
        // each for other tokens, and one that has just failed only when no other is left
        run(replicas(List.of(range(0, 9, 1, A, B, C), range(10, 19, 1, A, B)), request -> {
            replacements.failed(request, TIMEOUT);
            List<SortReplicas.Request> given = replacements.replace(request, tokens, TIMEOUT, false, Set.of());
            replacements.failed(given.get(0), INDEX_NOT_AVAILABLE);
            replacements.discard(given.get(0), TokenIntervals.NONE);
            assertThat(replace(request, request.tokens, TIMEOUT))
                .isEqualTo(Map.of(C, tokens, B, TokenIntervals.of(10, 19)));
            return null;
        }));
    }

    /** The third replica can take the place of one of the two others only, until it is not needed there. */
    @Test
    public void slowReplicasWithOneReplacement()
    {
        TokenIntervals tokens = TokenIntervals.of(0, 9);
        List<SortReplicas.Request> asked = new ArrayList<>();
        run(replicas(List.of(range(0, 9, 2, A, B, C)), request -> {
            asked.add(request);
            if (asked.size() == 2)
            {
                List<SortReplicas.Request> given = replacements.replace(asked.get(0), tokens, TIMEOUT, false, Set.of());
                assertThat(given).extracting(substitute -> substitute.endpoint).containsExactly(C);
                assertThat(replace(asked.get(1), tokens, TIMEOUT)).isNull();
                replacements.discard(given.get(0), tokens);
                assertThat(replace(asked.get(1), tokens, TIMEOUT)).isEqualTo(Map.of(C, tokens));
            }
            return null;
        }));
    }

    /** Which failures of a request, or of one that took its place, another replica may not have. */
    @Test
    public void failuresWithoutAReplacement()
    {
        run(replicas(List.of(range(0, 9, 1, A, B, C, D)), request -> {
            assertThat(replace(request, request.tokens, READ_TOO_MANY_TOMBSTONES)).isNull();
            // others that may refuse too are not asked
            assertThat(replacements.replace(request, request.tokens, INDEX_OVERLOADED, false, Set.of(B, C, D)))
            .isNull();
            SortReplicas.Request second =
                replacements.replace(request, request.tokens, TIMEOUT, false, Set.of()).get(0);
            SortReplicas.Request third =
                replacements.replace(second, second.tokens, INDEX_OVERLOADED, false, Set.of()).get(0);
            assertThat(replace(third, third.tokens, INDEX_OVERLOADED)).isNull();
            assertThat(replace(third, third.tokens, TIMEOUT)).isEqualTo(Map.of(D, request.tokens));
            return null;
        }));
        // a copy is refused by a replica that is only busy
        run(replicas(List.of(range(0, 9, 1, A, B, C, D)), request -> {
            SortReplicas.Request copy =
                replacements.replace(request, request.tokens, TIMEOUT, true, Set.of()).get(0);
            assertThat(copy.isCopy).isTrue();
            replacements.failed(copy, INDEX_OVERLOADED);
            SortReplicas.Request next =
                replacements.replace(copy, copy.tokens, INDEX_OVERLOADED, true, Set.of()).get(0);
            assertThat(next.endpoint).isEqualTo(C);
            assertThat(next.isAfterOverload).isFalse();
            // once it is needed it can be asked again, as the last one
            replacements.failed(next, INDEX_NOT_AVAILABLE);
            assertThat(replace(next, next.tokens, INDEX_NOT_AVAILABLE)).isEqualTo(Map.of(D, copy.tokens));
            assertThat(replace(next, next.tokens, INDEX_NOT_AVAILABLE)).isEqualTo(Map.of(B, copy.tokens));
            return null;
        }));
    }

    /** Only when no other replica has the tokens complete, and once. */
    @Test
    public void incompleteTokensOfSubstitutes()
    {
        TokenIntervals tokens = TokenIntervals.of(0, 9);
        TokenIntervals lacking = TokenIntervals.of(3, 5);
        SortAnswer incomplete = answer(List.of(), null, reports(lacking, SortAnswer.Reason.INCOMPLETE), List.of());
        run(replicas(List.of(range(0, 9, 1, A, B)), request -> {
            assertThat(replacements.replaceIncomplete(request, tokens, TIMEOUT))
            .extracting(other -> other.acceptIncomplete).containsExactly(false);
            replacements.answered(request, incomplete);
            replacements.answered(request, incomplete);
            assertThat(replacements.replace(request, lacking, INDEX_RANGE_INCOMPLETE, true, Set.of())).isNull();
            List<SortReplicas.Request> again =
                replacements.replaceIncomplete(request, lacking, INDEX_RANGE_INCOMPLETE);
            assertThat(again).hasSize(1);
            assertThat(again.get(0).endpoint).isEqualTo(A);
            assertThat(again.get(0).tokens).isEqualTo(lacking);
            assertThat(again.get(0).acceptIncomplete).isTrue();
            assertThat(replacements.replaceIncomplete(request, lacking, INDEX_RANGE_INCOMPLETE)).isNull();
            replacements.discard(again.get(0), lacking);
            assertThat(replacements.replaceIncomplete(request, lacking, INDEX_RANGE_INCOMPLETE)).hasSize(1);
            return null;
        }));
    }

    /** Their answers are used as if they had been asked now, what they leave out included. */
    @Test
    public void answersOfSubstitutes()
    {
        TokenIntervals tokens = TokenIntervals.of(0, 99);
        TokenIntervals lacking = TokenIntervals.of(20, 49);
        SortReplicas replicas = replicas(List.of(range(0, 99, 1, A, B, C, D)), request -> {
            if (request.endpoint.equals(D))
                return null;
            SortReplicas.Request second =
                replacements.replace(request, tokens, TIMEOUT, false, Set.of()).get(0);
            SortReplicas.Request third =
                replacements.replace(second, lacking, INDEX_NOT_AVAILABLE, false, Set.of()).get(0);
            assertThat(third.tokens).isEqualTo(lacking);
            SortReplicas.Substitute last = new SortReplicas.Substitute(third, failed(INDEX_BUILD_IN_PROGRESS));
            SortReplicas.Answer partial = new SortReplicas.Answer(indexed(lacking).answer, null, List.of(last));
            return new SortReplicas.Answer(null, TIMEOUT, List.of(new SortReplicas.Substitute(second, partial)));
        });
        run(replicas);
        assertThat(sent).hasSize(2);
        assertThat(sent(1)).isEqualTo(Map.of(D, lacking));
    }

    /** The last reason counts. */
    @Test
    public void reasonOfTheLastReplica()
    {
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 9, 1, A, B)), request ->
            failed(request.endpoint.equals(A) ? TIMEOUT : INDEX_NOT_AVAILABLE))))
        .isInstanceOf(ReadFailureException.class);
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 9, 1, A, B)), request ->
            failed(request.endpoint.equals(A) ? INDEX_NOT_AVAILABLE : TIMEOUT))))
        .isInstanceOf(ReadTimeoutException.class);
    }

    /** What is wrong with the query is said, whatever else a replica says before or after it. */
    @Test
    public void queryThatIsTooExpensive()
    {
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 9, 1, A), range(10, 19, 1, B, C)), request ->
            failed(request.endpoint.equals(A) ? INDEX_OVERLOADED : INDEX_RESULT_TOO_LARGE))))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.failureReasonByEndpoint)
                                     .isEqualTo(Map.of(A, INDEX_OVERLOADED, B, INDEX_RESULT_TOO_LARGE)));
        assertThat(sent).hasSize(1);
        SortReplicas.Request toB = sent.get(0).get(sent.get(0).get(0).endpoint.equals(B) ? 0 : 1);
        replacements.failed(toB, TIMEOUT);
        assertThat(replacements.failure(TIMEOUT))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.failureReasonByEndpoint).containsEntry(B, INDEX_RESULT_TOO_LARGE));
    }

    /** As many copies in each datacenter as the level reads there, whichever replica is near, also after a failure. */
    @Test
    public void copiesOfEachDatacenter()
    {
        InetAddressAndPort f = endpoint(6);
        TokenIntervals tokens = TokenIntervals.of(0, 9);
        List<InetAddressAndPort> candidates = List.of(A, B, C, D, E, f);
        List<SortReplicas.RingRange> ranges =
            SortReplicas.RingRange.ofDatacenters(tokens, candidates, List.of(A, B, D, E),
                                                 endpoint -> List.of(A, B, C).contains(endpoint) ? "near" : "far");
        run(replicas(ranges, request -> request.endpoint.equals(D) ? failed(INDEX_NOT_AVAILABLE) : null));
        assertThat(sent(0)).isEqualTo(Map.of(A, tokens, B, tokens, D, tokens, E, tokens));
        assertThat(sent(1)).isEqualTo(Map.of(f, tokens));

        // 3, 2 and 1 replicas: the only one of a datacenter has no replacement in the others
        Function<InetAddressAndPort, String> datacenterOf =
            endpoint -> List.of(A, B, C).contains(endpoint) ? "three" : endpoint.equals(f) ? "one" : "two";
        Supplier<List<SortReplicas.RingRange>> uneven = () ->
            SortReplicas.RingRange.ofDatacenters(tokens, candidates, List.of(A, B, D, E, f), datacenterOf);
        sent.clear();
        run(replicas(uneven.get(), request -> request.endpoint.equals(A) ? failed(INDEX_NOT_AVAILABLE) : null));
        assertThat(sent(0)).isEqualTo(Map.of(A, tokens, B, tokens, D, tokens, E, tokens, f, tokens));
        assertThat(sent(1)).isEqualTo(Map.of(C, tokens));
        assertThatThrownBy(() -> run(replicas(uneven.get(), request -> request.endpoint.equals(f)
                                                                       ? failed(INDEX_NOT_AVAILABLE)
                                                                       : null)))
        .isInstanceOf(ReadFailureException.class);
    }

    /**
     * A has the row 9 where it was, sends its entries up to 40, and fails. B has the row where it is now, before that:
     * it is asked from the start of the page.
     */
    @Test
    public void replacementStartsFromTheStartOfThePage()
    {
        Database database = new Database();
        List<SortPosition> old = new ArrayList<>();
        for (int key = 1; key <= 8; key++)
            old.add(position(10 * key, key));
        List<SortPosition> current = new ArrayList<>(old);
        current.add(2, position(20, 9));
        old.add(position(90, 9));
        current.forEach(row -> database.rows.put(row.key(), row));
        SortReplicas replicas = replicas(List.of(range(0, 9, 1, A, B)), request -> {
            boolean isFirst = request.endpoint.equals(A);
            if (isFirst && sent.size() > 1)
                return failed(INDEX_NOT_AVAILABLE);
            List<SortAnswer.Entry> entries = new ArrayList<>();
            for (SortPosition entry : isFirst ? old.subList(0, 4) : current)
            {
                if (request.continueAfter == null || ORDER.compare(entry, request.continueAfter) > 0)
                    entries.add(new SortAnswer.Entry(entry, false));
            }
            return new SortReplicas.Answer(answer(entries, isFirst ? position(40, 4) : null, List.of(), List.of()),
                                           null);
        });
        try (SortMemory memory = memory())
        {
            assertThat(new SortMerge<>(ORDER, replicas, database, replicas.start(), null, 0, 6, 128, 1000,
                                         1000, memory)
                       .run().rows).isEqualTo(current.subList(0, 6));
        }
    }

    private static SortPosition position(int sortKey, int key)
    {
        return new SortPosition(List.of(Bytes.wrap((byte) sortKey)), 5, Bytes.wrap((byte) key));
    }

    /** A replica that does not advance would be asked for ever. */
    @Test
    public void replicaThatStaysAtItsStartIsReplaced()
    {
        SortPosition stuck = new SortPosition(List.of(Bytes.wrap((byte) 1)), 5, Bytes.wrap((byte) 1));
        run(replicas(List.of(range(0, 9, 1, A, B)), request -> {
            SortAnswer answer = answer(List.of(), stuck, List.of(), List.of());
            return request.endpoint.equals(A) ? new SortReplicas.Answer(answer, null) : null;
        }));
        assertThat(sent.stream().map(requests -> requests.get(0).endpoint)).containsExactly(A, A, B);
    }

    /** By score each request starts again, and the last entry of its answer can be anywhere. */
    @Test
    public void searchByScoreStartsAgain()
    {
        for (float second : new float[]{ 5, 7 })
        {
            sent.clear();
            SortReplicas replicas = replicas(List.of(range(0, 9, 1, A, B)), SortOrder.byScore(), request -> {
                SortPosition bound = SortPosition.ofScore(sent.size() == 1 ? 5 : second, 5, Bytes.wrap((byte) 1));
                return new SortReplicas.Answer(answer(List.of(), sent.size() == 3 ? null : bound, List.of(),
                                                      List.of()), null);
            });
            run(replicas, SortOrder.byScore());
            assertThat(sent.stream().map(requests -> requests.get(0).endpoint)).containsExactly(A, A, A);
        }
    }

    /** A replica that has them complete is better; without one, one that left them out searches them. */
    @Test
    public void incompleteTokensAreSearchedLast()
    {
        SortReplicas replicas = replicas(List.of(range(0, 99, 1, A, B)), request -> {
            if (request.acceptIncomplete)
                return new SortReplicas.Answer(answer(List.of(), null, List.of(),
                                                      reports(request.tokens, SortAnswer.Reason.INCOMPLETE)), null);
            return excluded(request.endpoint.equals(A) ? TokenIntervals.of(20, 49) : TokenIntervals.of(30, 200),
                            SortAnswer.Reason.INCOMPLETE);
        });
        run(replicas);
        assertThat(sent).hasSize(3);
        assertThat(sent(1)).isEqualTo(Map.of(B, TokenIntervals.of(20, 49)));
        assertThat(sent(2)).isEqualTo(Map.of(A, TokenIntervals.of(30, 49)));
        assertThat(sent.get(2).get(0).acceptIncomplete).isTrue();
        assertThat(replicas.lacksReceivedRows()).isTrue();
    }

    /** It is asked when the others have failed. Rows are told as missing only where no other replica is searched. */
    @Test
    public void replicaThatAwaitsHints()
    {
        for (int copies : new int[]{ 1, 2 })
        {
            sent.clear();
            SortReplicas replicas = replicas(List.of(range(0, 99, copies, A, B, C)), request -> {
                if (!request.endpoint.equals(A))
                    return request.endpoint.equals(B) || copies == 1 ? failed(INDEX_NOT_AVAILABLE) : null;
                if (!request.acceptIncomplete)
                    return excluded(request.tokens, SortAnswer.Reason.AWAITS_HINTS);
                return new SortReplicas.Answer(answer(List.of(), null, List.of(),
                                                      reports(request.tokens, SortAnswer.Reason.AWAITS_HINTS)), null);
            });
            run(replicas);
            assertThat(sent.get(sent.size() - 1))
            .filteredOn(request -> request.endpoint.equals(A))
            .singleElement()
            .satisfies(request -> assertThat(request.acceptIncomplete).isTrue());
            assertThat(replicas.lacksHintedRows()).isEqualTo(copies == 1);
            assertThat(replicas.lacksReceivedRows()).isFalse();
        }
    }

    /** A replica that answers this unless it is to accept incomplete tokens. */
    private static SortReplicas.Answer lacking(SortReplicas.Request request, SortAnswer.Reason reason)
    {
        if (!request.acceptIncomplete)
            return excluded(request.tokens, reason);
        return new SortReplicas.Answer(answer(List.of(), null, List.of(), reports(request.tokens, reason)), null);
    }

    /** The others lack a few rows, and it lacks all those of the time when it was down. */
    @Test
    public void replicaThatAwaitsHintsComesAfterIncompleteOnes()
    {
        SortReplicas replicas = replicas(List.of(range(0, 99, 1, A, B, C)), request ->
            lacking(request, request.endpoint.equals(A) ? SortAnswer.Reason.AWAITS_HINTS
                                                        : SortAnswer.Reason.INCOMPLETE));
        run(replicas);
        assertThat(sent).extracting(requests -> requests.get(0).endpoint).containsExactly(A, B, C, B);
        assertThat(replicas.lacksReceivedRows()).isTrue();
        assertThat(replicas.lacksHintedRows()).isFalse();

        // the requests that replace one while others are waited for
        run(replicas(List.of(range(0, 99, 1, A, B)), request -> {
            replacements.answered(request, excluded(request.tokens, SortAnswer.Reason.AWAITS_HINTS).answer);
            List<SortReplicas.Request> other = replacements.replace(request, request.tokens, INDEX_RANGE_INCOMPLETE,
                                                                    false, Set.of());
            assertThat(other).extracting(r -> r.endpoint).containsExactly(B);
            replacements.answered(other.get(0), excluded(request.tokens, SortAnswer.Reason.INCOMPLETE).answer);
            assertThat(replacements.replaceIncomplete(other.get(0), request.tokens, INDEX_RANGE_INCOMPLETE))
            .extracting(r -> r.endpoint).containsExactly(B);
            return null;
        }));
    }

    /** As after a restart of all of them. */
    @Test
    public void allReplicasAwaitHints()
    {
        SortReplicas replicas = replicas(List.of(range(0, 99, 1, A, B, C)),
                                         request -> lacking(request, SortAnswer.Reason.AWAITS_HINTS));
        run(replicas);
        assertThat(sent).extracting(requests -> requests.get(0).endpoint).containsExactly(A, B, C, A);
        assertThat(replicas.lacksHintedRows()).isTrue();
    }

    /** The other datacenter is searched for the same tokens. */
    @Test
    public void replicaThatAwaitsHintsInItsDatacenter()
    {
        SortReplicas replicas = replicas(List.of(range(0, 99, 1, A), range(0, 99, 1, B)), request ->
            request.endpoint.equals(A) ? lacking(request, SortAnswer.Reason.AWAITS_HINTS) : null);
        run(replicas);
        assertThat(sent.get(1)).extracting(request -> request.endpoint).containsExactly(A);
        assertThat(replicas.lacksHintedRows()).isFalse();
    }

    /** A replica that waits for hints, or that lacks a few rows, is not busy. The busy ones are not asked again. */
    @Test
    public void secondOverloadBesideAnIncompleteReplica()
    {
        for (SortAnswer.Reason reason : List.of(SortAnswer.Reason.AWAITS_HINTS, SortAnswer.Reason.INCOMPLETE))
        {
            sent.clear();
            run(replicas(List.of(range(0, 99, 1, A, B, C, D)), request ->
                request.endpoint.equals(A) ? lacking(request, reason) : failed(INDEX_OVERLOADED)));
            assertThat(sent).extracting(requests -> requests.get(0).endpoint).containsExactly(A, B, C, A);
        }

        run(replicas(List.of(range(0, 99, 1, A, B, C, D)), request -> {
            replacements.answered(request, excluded(request.tokens, SortAnswer.Reason.AWAITS_HINTS).answer);
            SortReplicas.Request first = replacements.replace(request, request.tokens, INDEX_RANGE_INCOMPLETE, false,
                                                              Set.of()).get(0);
            replacements.failed(first, INDEX_OVERLOADED);
            SortReplicas.Request second = replacements.replace(first, request.tokens, INDEX_OVERLOADED, false,
                                                               Set.of()).get(0);
            replacements.failed(second, INDEX_OVERLOADED);
            assertThat(replacements.replace(second, request.tokens, INDEX_OVERLOADED, false, Set.of())).isNull();
            assertThat(replacements.replaceIncomplete(second, request.tokens, INDEX_OVERLOADED))
            .extracting(r -> r.endpoint).containsExactly(A);
            return null;
        }));
    }

    /** One that leaves them out again is not asked for ever. */
    @Test
    public void incompleteTokensThatAreRefusedAgain()
    {
        assertThatThrownBy(() -> run(replicas(List.of(range(0, 99, 1, A)),
                                              request -> excluded(request.tokens, SortAnswer.Reason.INCOMPLETE))))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.failureReasonByEndpoint)
                                     .isEqualTo(Map.of(A, INDEX_RANGE_INCOMPLETE)));
        assertThat(sent).hasSize(2);
    }

    /** Every answer of a replica counts them. */
    @Test
    public void documentsLeftOutAreCountedOnce()
    {
        SortReplicas replicas = replicas(List.of(range(0, 99, 1, A)), request -> {
            boolean isLast = request.continueAfter != null;
            return new SortReplicas.Answer(new SortAnswer(List.of(), isLast ? null : row(1, 5, new Random(1)), List.of(),
                                                          List.of(),
                                                          Map.of(SortAnswer.Note.UNSORTED_DOCUMENTS_LEFT_OUT, 7L),
                                                          SortAnswer.Counters.NONE), null);
        });
        run(replicas);
        assertThat(sent).hasSize(2);
        assertThat(replicas.leftOut()).isEqualTo(7);
    }

    // whole queries

    /** The rows that match, by key, and where they are. */
    private static final class Database implements SortMerge.Rows<SortPosition>
    {
        final Map<Bytes, SortPosition> rows = new HashMap<>();

        @Override
        public Map<SortPosition, SortPosition> read(List<SortPosition> entries)
        {
            Map<SortPosition, SortPosition> read = new HashMap<>();
            for (SortPosition entry : entries)
            {
                SortPosition row = rows.get(entry.key());
                if (row != null)
                    read.put(row, row);
            }
            return read;
        }

        @Override
        public long size(SortPosition row)
        {
            return 1;
        }

        @Override
        public long largest()
        {
            return 1;
        }

        List<SortPosition> sorted()
        {
            List<SortPosition> all = new ArrayList<>(rows.values());
            all.sort(ORDER);
            return all;
        }
    }

    private static final class Node
    {
        /** The entries of its index, one for each key. */
        final Map<Bytes, SortPosition> index = new HashMap<>();
        /** The keys that it gives apart. */
        final Set<Bytes> unsorted = new HashSet<>();
        TokenIntervals notIndexed = TokenIntervals.NONE;
        /** The answers without a word of those not indexed. */
        int answersBeforeExcluding;
        /** Those that it has left out: it must not be asked for them again. */
        TokenIntervals reported = TokenIntervals.NONE;
        TokenIntervals incomplete = TokenIntervals.NONE;
        @Nullable
        RequestFailureReason failure;
        /** The requests that it answers before it fails. */
        int answersBefore;
        /** The rows written since the last refresh are read: they leave fewer entries before the bound. */
        boolean isReadingRows;

        SortReplicas.Answer search(SortReplicas.Request request, @Nullable SortPosition pageStart, Database database,
                                   Random random)
        {
            if (failure != null && answersBefore-- <= 0)
                return failed(failure);
            assertThat(TokenIntervals.intersection(request.tokens, reported)).isEqualTo(TokenIntervals.NONE);
            TokenIntervals left = answersBeforeExcluding-- > 0
                                  ? TokenIntervals.NONE
                                  : TokenIntervals.intersection(request.tokens, notIndexed);
            reported = TokenIntervals.union(reported, left);
            TokenIntervals searched = TokenIntervals.difference(request.tokens, left);
            TokenIntervals lacking = TokenIntervals.intersection(searched, incomplete);
            if (!request.acceptIncomplete)
                searched = TokenIntervals.difference(searched, lacking);
            TreeMap<SortPosition, Boolean> sorted = new TreeMap<>(ORDER);
            TreeMap<SortPosition, Boolean> apart = new TreeMap<>(ORDER);
            for (SortPosition entry : index.values())
            {
                if (!searched.contains(entry.token()) || pageStart != null && ORDER.compare(entry, pageStart) <= 0)
                    continue;
                if (request.continueAfter != null && ORDER.compare(entry, request.continueAfter) <= 0)
                    continue;
                if (unsorted.contains(entry.key()))
                    apart.put(entry, true);
                else
                    sorted.put(entry, true);
            }
            // cut by its bytes
            int max = random.nextInt(3) == 0 ? 1 + random.nextInt(request.maxEntries) : request.maxEntries;
            List<SortAnswer.Entry> entries = new ArrayList<>();
            SortPosition last = null;
            int examined = 0;
            for (SortPosition entry : sorted.keySet())
            {
                if (examined == max)
                    break;
                examined++;
                last = entry;
                if (!isReadingRows)
                {
                    entries.add(new SortAnswer.Entry(entry, false));
                    continue;
                }
                SortPosition now = database.rows.get(entry.key());
                if (now != null && (pageStart == null || ORDER.compare(now, pageStart) > 0))
                    entries.add(new SortAnswer.Entry(now, !now.equals(entry)));
            }
            SortPosition bound = examined == sorted.size() ? null : last;
            apart.keySet().forEach(entry -> entries.add(new SortAnswer.Entry(entry, true)));
            List<SortAnswer.Report> excluded = new ArrayList<>(reports(left, SortAnswer.Reason.NOT_INDEXED));
            List<SortAnswer.Report> incompletes = reports(lacking, SortAnswer.Reason.INCOMPLETE);
            if (!request.acceptIncomplete)
                excluded.addAll(incompletes);
            return new SortReplicas.Answer(answer(entries, bound, excluded,
                                                  request.acceptIncomplete ? incompletes : List.of()), null);
        }
    }

    private static SortPosition row(int key, long token, Random random)
    {
        // many ties
        return new SortPosition(List.of(Bytes.wrap((byte) random.nextInt(20))), token,
                                Bytes.wrap((byte) (key >> 8), (byte) key));
    }

    /**
     * With one replica searched for each token, the indexes know every row, and rows that are gone. When all is in one
     * page each also has some rows at another place, which the next page would not find. With two of three, one
     * replica of each row can know anything of it. One node fails, or has ranges
     * that are not indexed or incomplete, which it says with any answer. Some nodes read the rows of their entries, so
     * their answers have fewer. The pages have the rows of a sort in memory.
     */
    @Test
    public void pagesAreThoseOfASortInMemory()
    {
        int replaced = 0;
        for (int seed = 0; seed < 4000; seed++)
        {
            Random random = new Random(seed);
            boolean isQuorum = random.nextBoolean();
            boolean isOnePage = random.nextInt(3) == 0;
            Database database = new Database();
            List<InetAddressAndPort> endpoints = new ArrayList<>();
            Map<InetAddressAndPort, Node> nodes = new HashMap<>();
            for (int i = 1; i <= 3 + random.nextInt(4); i++)
            {
                endpoints.add(endpoint(i));
                nodes.put(endpoint(i), new Node());
            }
            Map<TokenIntervals, List<InetAddressAndPort>> ring = ring(endpoints, random);
            int rows = random.nextInt(300);
            for (int key = 0; key < rows; key++)
                addRow(row(key, random.nextLong(), random), ring, nodes, database, isQuorum,
                       isOnePage, random);
            for (Node node : nodes.values())
                node.isReadingRows = random.nextInt(3) == 0;
            Node faulty = nodes.get(endpoints.get(random.nextInt(endpoints.size())));
            RequestFailureReason[] reasons = { INDEX_BUILD_IN_PROGRESS, INDEX_NOT_AVAILABLE, INDEX_OVERLOADED,
                                               INDEX_RANGE_INCOMPLETE, TIMEOUT };
            if (random.nextBoolean())
            {
                faulty.failure = reasons[random.nextInt(reasons.length)];
                faulty.answersBefore = random.nextInt(4);
            }
            else if (random.nextBoolean())
            {
                faulty.notIndexed = TokenIntervals.of(Math.min(0, random.nextLong()), Math.max(0, random.nextLong()));
                faulty.answersBeforeExcluding = random.nextInt(4);
            }
            if (random.nextInt(4) == 0)
            {
                // on one node, or on all
                TokenIntervals incomplete = TokenIntervals.of(Math.min(0, random.nextLong()),
                                                              Math.max(0, random.nextLong()));
                boolean isEverywhere = random.nextBoolean();
                for (Node node : nodes.values())
                {
                    if (isEverywhere || node == faulty)
                        node.incomplete = incomplete;
                }
            }
            replaced += checkPages(random, ring, nodes, database, isQuorum ? 2 : 1, isOnePage, endpoints.get(0),
                                   "seed " + seed);
        }
        // the test is of nothing without them
        assertThat(replaced).isGreaterThan(1000);
    }

    /** The ranges of a few tokens, with three replicas each. */
    private static Map<TokenIntervals, List<InetAddressAndPort>> ring(List<InetAddressAndPort> endpoints, Random random)
    {
        Map<TokenIntervals, List<InetAddressAndPort>> ring = new HashMap<>();
        long first = Long.MIN_VALUE;
        List<Long> ends = new ArrayList<>(List.of(Long.MAX_VALUE));
        for (int i = random.nextInt(8); i > 0; i--)
            ends.add(random.nextLong());
        Collections.sort(ends);
        for (long end : ends)
        {
            List<InetAddressAndPort> candidates = new ArrayList<>(endpoints);
            Collections.shuffle(candidates, random);
            ring.put(TokenIntervals.of(first, end), candidates.subList(0, 3));
            first = end + 1;
        }
        return ring;
    }

    private static void addRow(SortPosition row, Map<TokenIntervals, List<InetAddressAndPort>> ring,
                               Map<InetAddressAndPort, Node> nodes, Database database, boolean isQuorum,
                               boolean isOnePage, Random random)
    {
        List<InetAddressAndPort> replicas = null;
        for (Map.Entry<TokenIntervals, List<InetAddressAndPort>> range : ring.entrySet())
        {
            if (range.getKey().contains(row.token()))
                replicas = range.getValue();
        }
        SortPosition other = new SortPosition(List.of(Bytes.wrap((byte) random.nextInt(20))), row.token(), row.key());
        boolean isGone = random.nextInt(10) == 0;
        boolean isUnsorted = random.nextInt(40) == 0;
        boolean isBehind = random.nextInt(4) == 0;
        if (!isGone)
            database.rows.put(row.key(), row);
        for (int i = 0; i < 3; i++)
        {
            Node node = nodes.get(replicas.get(i));
            SortPosition entry = row;
            if (isQuorum && i == 0 && isBehind)
                entry = random.nextBoolean() ? null : other;
            else if (!isQuorum && isOnePage && random.nextInt(4) == 0)
                entry = new SortPosition(List.of(Bytes.wrap((byte) random.nextInt(20))), row.token(), row.key());
            else if (isQuorum && isBehind && isOnePage && ORDER.compare(other, row) < 0)
                entry = other;
            if (entry != null)
                node.index.put(row.key(), entry);
            if (isUnsorted && entry == row)
                node.unsorted.add(row.key());
        }
    }

    /** @return how many requests replaced a replica */
    private static int checkPages(Random random, Map<TokenIntervals, List<InetAddressAndPort>> ring,
                                  Map<InetAddressAndPort, Node> nodes, Database database, int copies,
                                  boolean isOnePage, InetAddressAndPort self, String description)
    {
        List<SortPosition> expected = database.sorted();
        int skip = random.nextInt(3) == 0 ? random.nextInt(50) : 0;
        List<SortPosition> found = new ArrayList<>();
        int replaced = 0;
        SortPosition pageStart = null;
        while (true)
        {
            List<SortReplicas.RingRange> ranges = new ArrayList<>();
            ring.forEach((tokens, candidates) -> ranges.add(new SortReplicas.RingRange(tokens, candidates, copies)));
            SortPosition start = pageStart;
            int[] requests = new int[1];
            nodes.values().forEach(node -> node.reported = TokenIntervals.NONE);
            SortReplicas replicas = new SortReplicas(ranges, ORDER, ConsistencyLevel.QUORUM, self, e -> true,
                                                     (asked, slow) -> {
                List<SortReplicas.Answer> answers = new ArrayList<>();
                for (SortReplicas.Request request : asked)
                {
                    requests[0] += request.continueAfter == null ? 1 : 0;
                    answers.add(nodes.get(request.endpoint).search(request, start, database, random));
                }
                return answers;
            });
            List<Double> shares = replicas.start();
            int size = isOnePage ? 400 : 1 + random.nextInt(random.nextBoolean() ? 5 : 100);
            SortMerge.Page<SortPosition> page;
            try (SortMemory memory = memory())
            {
                page = new SortMerge<>(ORDER, replicas, database, shares, pageStart, found.isEmpty() ? skip : 0, size,
                                       1 + random.nextInt(40), 1000, 1000, memory).run();
            }
            replaced += requests[0] - shares.size();
            found.addAll(page.rows);
            assertThat(page.isLast || page.rows.size() == size).as(description).isTrue();
            if (page.isLast)
                break;
            pageStart = page.end;
        }
        assertThat(found).as(description).isEqualTo(expected.subList(Math.min(skip, expected.size()), expected.size()));
        return replaced;
    }
}
