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
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.hints.HintsService.HeldHints;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.index.json.read.AwaitedHints.ASK_INTERVAL_MS;
import static org.apache.cassandra.index.json.read.AwaitedHints.MIN_QUIET_MS;
import static org.apache.cassandra.index.json.read.AwaitedHints.OLD_HINT_MS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * When a node that was down waits for its hints, on a clock of the test.
 */
public class AwaitedHintsTest
{
    private static final String KEYSPACE = "awaited_hints";
    private static final String ONE_REPLICA = "awaited_hints_one_replica";

    private static final class TestClock implements Clock
    {
        private long ms = TimeUnit.DAYS.toMillis(20_000);

        @Override
        public long nanoTime()
        {
            // not the same origin
            return TimeUnit.MILLISECONDS.toNanos(ms) - TimeUnit.DAYS.toNanos(20_001);
        }

        @Override
        public long currentTimeMillis()
        {
            return ms;
        }
    }

    /** Nodes that answer when the test says so. */
    private static final class TestHolders implements HintHolders
    {
        private final Map<InetAddressAndPort, Boolean> nodes = new HashMap<>();
        private final Map<InetAddressAndPort, List<Consumer<HeldHints>>> questions = new HashMap<>();

        @Override
        public Map<InetAddressAndPort, Boolean> others()
        {
            return nodes;
        }

        @Override
        public void ask(InetAddressAndPort holder, Consumer<HeldHints> answer)
        {
            assertThat(nodes.get(holder)).isTrue();
            questions.computeIfAbsent(holder, k -> new ArrayList<>()).add(answer);
        }

        /** @return the questions to the node that have no answer yet */
        private int open(InetAddressAndPort holder)
        {
            return questions.getOrDefault(holder, List.of()).size();
        }

        private void answer(InetAddressAndPort holder, HeldHints held)
        {
            List<Consumer<HeldHints>> open = questions.remove(holder);
            assertThat(open).hasSize(1);
            open.get(0).accept(held);
        }
    }

    private static final InetAddressAndPort DOWN = node("127.0.0.2");
    private static final InetAddressAndPort FIRST = node("127.0.0.3");
    private static final InetAddressAndPort SECOND = node("127.0.0.4");

    private static InetAddressAndPort node(String address)
    {
        try
        {
            return InetAddressAndPort.getByName(address);
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    private final TestClock clock = new TestClock();
    private boolean isUp = true;
    private final TestHolders holders = new TestHolders();
    private final AwaitedHints hints = new AwaitedHints(clock, () -> isUp, holders);
    private DurationSpec.LongMillisecondsBound limit;

    @BeforeClass
    public static void createKeyspaces()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(3));
        SchemaLoader.createKeyspace(ONE_REPLICA, KeyspaceParams.simple(1));
    }

    @Before
    public void saveLimit()
    {
        limit = settings().search_returning_node_after;
        assertThat(limit.toMilliseconds()).isEqualTo(TimeUnit.HOURS.toMillis(1));
        assertAwaits(false);
        holders.nodes.put(DOWN, false);
    }

    /** The other nodes are these, and can be asked. */
    private void askable(InetAddressAndPort... nodes)
    {
        holders.nodes.clear();
        for (InetAddressAndPort node : nodes)
            holders.nodes.put(node, true);
    }

    @After
    public void restoreLimit()
    {
        settings().search_returning_node_after = limit;
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private void pass(long ms)
    {
        clock.ms += ms;
        hints.check();
    }

    private void receiveHint(long ageMs)
    {
        hints.received(clock.ms - ageMs);
    }

    private void assertAwaits(boolean awaits)
    {
        assertThat(hints.isAwaited(Keyspace.open(KEYSPACE))).isEqualTo(awaits);
        assertThat(hints.isAwaited(Keyspace.open(ONE_REPLICA))).isFalse();
    }

    /** The wait ends as soon as the last node has said that it holds none. */
    @Test
    public void nodesWithoutHints()
    {
        askable(FIRST, SECOND);
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS - 1);
        assertThat(holders.questions).isEmpty();
        pass(1);
        holders.answer(FIRST, HeldHints.NONE);
        pass(0);
        assertAwaits(true);
        holders.answer(SECOND, HeldHints.NONE);
        pass(0);
        assertAwaits(false);
    }

    /** All are asked once more, and hold none, before the wait ends. */
    private void confirm(InetAddressAndPort... nodes)
    {
        pass(0);
        assertAwaits(true);
        for (InetAddressAndPort node : nodes)
            holders.answer(node, HeldHints.NONE);
        pass(0);
        assertAwaits(false);
    }

    /** It said that it holds none, and got the hints of a node that left the ring. */
    @Test
    public void nodeThatGetsHintsOfAnother()
    {
        askable(FIRST, SECOND);
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        holders.answer(SECOND, HeldHints.TO_DELIVER);
        holders.nodes.remove(SECOND);
        pass(0);
        assertAwaits(true);
        holders.answer(FIRST, HeldHints.TO_DELIVER);
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        confirm(FIRST);
    }

    /** The node with hints is asked again until it holds none, however long no hint comes. */
    @Test
    public void nodeWithHints()
    {
        askable(FIRST, SECOND);
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        for (int i = 0; i < 100; i++)
        {
            holders.answer(SECOND, HeldHints.TO_DELIVER);
            pass(ASK_INTERVAL_MS);
            assertThat(holders.open(FIRST)).isZero();
            assertAwaits(true);
        }
        holders.answer(SECOND, HeldHints.NONE);
        confirm(FIRST, SECOND);
    }

    /** It is up, so it may hold hints: only the limit ends the wait. */
    @Test
    public void nodeThatDoesNotAnswer()
    {
        askable(FIRST, SECOND);
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        // one question at a time
        pass(ASK_INTERVAL_MS);
        assertThat(holders.open(SECOND)).isEqualTo(1);
        holders.answer(SECOND, null);
        pass(2 * MIN_QUIET_MS);
        assertThat(holders.open(SECOND)).isEqualTo(1);
        assertAwaits(true);
        pass(limit.toMilliseconds());
        assertAwaits(false);
    }

    /** What was said, or asked, before an old hint came does not count: its node may have held it. */
    @Test
    public void answersBeforeAHint()
    {
        askable(FIRST, SECOND);
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        Consumer<HeldHints> before = holders.questions.remove(SECOND).get(0);
        receiveHint(OLD_HINT_MS);
        before.accept(HeldHints.NONE);
        pass(ASK_INTERVAL_MS - 1);
        assertThat(holders.questions).isEmpty();
        assertAwaits(true);
        pass(1);
        holders.answer(SECOND, HeldHints.NONE);
        pass(0);
        assertAwaits(true);
        // the hint of a write that timed out changes nothing
        receiveHint(OLD_HINT_MS - 1);
        holders.answer(FIRST, HeldHints.NONE);
        pass(0);
        assertAwaits(false);
    }

    /** It counts as one without hints after the quiet time, or at once when it has just said so. */
    @Test
    public void nodeThatGoesDown()
    {
        askable(FIRST, SECOND);
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        holders.answer(SECOND, null);
        holders.nodes.put(SECOND, false);
        pass(MIN_QUIET_MS - ASK_INTERVAL_MS - 1);
        assertAwaits(true);
        pass(ASK_INTERVAL_MS);
        assertAwaits(false);

        askable(FIRST, SECOND);
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        holders.nodes.put(FIRST, false);
        holders.answer(SECOND, HeldHints.NONE);
        pass(0);
        assertAwaits(false);
    }

    /** It still holds them, whether it delivered them before or not: only the limit, or its return, ends the wait. */
    @Test
    public void nodeWithHintsThatGoesDown()
    {
        for (HeldHints held : new HeldHints[]{ HeldHints.TO_DELIVER, HeldHints.PAUSED })
        {
            askable(FIRST, SECOND);
            hints.nodeStarts();
            pass(ASK_INTERVAL_MS);
            holders.answer(FIRST, HeldHints.NONE);
            holders.answer(SECOND, held);
            holders.nodes.put(SECOND, false);
            pass(10 * MIN_QUIET_MS);
            assertAwaits(true);
            assertThat(hints.down()).containsExactly(SECOND);
            assertThat(hints.paused()).isEmpty();
            // the hints of another one do not change that
            receiveHint(OLD_HINT_MS);
            pass(ASK_INTERVAL_MS);
            holders.answer(FIRST, HeldHints.NONE);
            pass(10 * MIN_QUIET_MS);
            assertAwaits(true);

            holders.nodes.put(SECOND, true);
            pass(ASK_INTERVAL_MS);
            assertThat(hints.down()).isEmpty();
            holders.answer(SECOND, HeldHints.NONE);
            confirm(FIRST, SECOND);
        }

        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        holders.answer(FIRST, HeldHints.NONE);
        holders.answer(SECOND, HeldHints.TO_DELIVER);
        holders.nodes.put(SECOND, false);
        pass(limit.toMilliseconds() - ASK_INTERVAL_MS - 1);
        assertAwaits(true);
        pass(1);
        assertAwaits(false);
    }

    /** As after the start, when all the others look down until gossip tells otherwise. */
    @Test
    public void nodeThatComesUp()
    {
        holders.nodes.put(FIRST, false);
        hints.nodeStarts();
        pass(MIN_QUIET_MS - 1);
        askable(DOWN, FIRST);
        pass(ASK_INTERVAL_MS);
        assertAwaits(true);
        holders.answer(DOWN, HeldHints.NONE);
        holders.answer(FIRST, HeldHints.NONE);
        pass(0);
        assertAwaits(false);
    }

    /** Its hints are missing, and nobody knows when they come: the others are searched until the limit. */
    @Test
    public void nodeWhoseDeliveryIsPaused()
    {
        ListAppender<ILoggingEvent> appender = appender();
        try
        {
            askable(FIRST, SECOND);
            hints.nodeStarts();
            pass(ASK_INTERVAL_MS);
            holders.answer(FIRST, HeldHints.NONE);
            for (int i = 0; i < 100; i++)
            {
                holders.answer(SECOND, HeldHints.PAUSED);
                pass(ASK_INTERVAL_MS);
                assertAwaits(true);
                assertThat(hints.paused()).containsExactly(SECOND);
            }
            assertThat(lines(appender)).hasSize(2);
            assertThat(lines(appender).get(1)).contains("paused", "resumehandoff", "127.0.0.4")
                                              .doesNotContain("127.0.0.3");
            holders.answer(SECOND, HeldHints.TO_DELIVER);
            pass(ASK_INTERVAL_MS);
            assertThat(hints.paused()).isEmpty();
            assertAwaits(true);
            holders.answer(SECOND, HeldHints.NONE);
            confirm(FIRST, SECOND);
            assertThat(lines(appender)).hasSize(3);
            assertThat(lines(appender).get(2)).contains("the other nodes hold no hints");
        }
        finally
        {
            ((Logger) LoggerFactory.getLogger(AwaitedHints.class)).detachAppender(appender);
        }
    }

    /** The others are asked neither when the rule is off nor after the limit. */
    @Test
    public void nobodyIsAskedInVain()
    {
        askable(FIRST);
        settings().search_returning_node_after = new DurationSpec.LongMillisecondsBound("0s");
        hints.nodeStarts();
        pass(ASK_INTERVAL_MS);
        assertAwaits(false);
        settings().search_returning_node_after = new DurationSpec.LongMillisecondsBound("10s");
        pass(8000);
        assertAwaits(false);
        assertThat(holders.questions).isEmpty();
    }

    /** They are part of the protocol: a node of another release sends them. */
    private static final Map<HeldHints, Integer> ORDINALS = Map.of(HeldHints.NONE, 0, HeldHints.TO_DELIVER, 1,
                                                                   HeldHints.PAUSED, 2);

    @Test
    public void answerOverTheNetwork() throws IOException
    {
        HintHolders.HeldHintsSerializer serializer = HintHolders.HeldHintsSerializer.instance;
        int version = MessagingService.current_version;
        for (HeldHints held : HeldHints.values())
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                serializer.serialize(held, out, version);
                assertThat(out.toByteArray()).containsExactly(ORDINALS.get(held));
                assertThat(serializer.serializedSize(held, version)).isEqualTo(1);
                assertThat(serializer.deserialize(new DataInputBuffer(out.toByteArray()), version)).isEqualTo(held);
            }
        }
        assertThatThrownBy(() -> serializer.deserialize(new DataInputBuffer(new byte[]{ 3 }), version))
        .isInstanceOf(IOException.class);
    }

    @Test
    public void startWithoutHints()
    {
        hints.nodeStarts();
        assertAwaits(true);
        pass(MIN_QUIET_MS - 1);
        assertAwaits(true);
        pass(ASK_INTERVAL_MS);
        assertAwaits(false);
    }

    /** The time before the others can reach the node counts neither for the quiet time nor for the limit. */
    @Test
    public void startThatTakesLong()
    {
        isUp = false;
        hints.nodeStarts();
        for (int i = 0; i < 3; i++)
        {
            pass(TimeUnit.HOURS.toMillis(1));
            assertAwaits(true);
        }
        isUp = true;
        pass(MIN_QUIET_MS - 1);
        assertAwaits(true);
        pass(ASK_INTERVAL_MS);
        assertAwaits(false);
    }

    @Test
    public void hintsDelayTheEnd()
    {
        hints.nodeStarts();
        for (int i = 0; i < 20; i++)
        {
            pass(MIN_QUIET_MS - 1);
            receiveHint(OLD_HINT_MS + i);
            assertAwaits(true);
        }
        pass(MIN_QUIET_MS);
        assertAwaits(false);
    }

    /** They are of writes that timed out, on a node that was up. */
    @Test
    public void youngHints()
    {
        receiveHint(OLD_HINT_MS - 1);
        assertAwaits(false);
        hints.nodeStarts();
        pass(MIN_QUIET_MS - 1);
        receiveHint(0);
        receiveHint(-1000);
        receiveHint(OLD_HINT_MS - 1);
        pass(ASK_INTERVAL_MS);
        assertAwaits(false);
    }

    /** The others could not reach the node, which did not stop. */
    @Test
    public void oldHintWithoutAStart()
    {
        receiveHint(OLD_HINT_MS);
        assertAwaits(true);
        pass(MIN_QUIET_MS);
        assertAwaits(false);
        receiveHint(OLD_HINT_MS);
        assertAwaits(true);
    }

    @Test
    public void limitOfTheWait()
    {
        settings().search_returning_node_after = new DurationSpec.LongMillisecondsBound("90s");
        hints.nodeStarts();
        pass(50_000);
        receiveHint(OLD_HINT_MS);
        pass(39_999);
        assertAwaits(true);
        pass(1);
        assertAwaits(false);
        // hints that still come do not start another wait
        receiveHint(OLD_HINT_MS);
        pass(MIN_QUIET_MS - 1);
        receiveHint(OLD_HINT_MS);
        assertAwaits(false);
        // but those of a later time do
        pass(MIN_QUIET_MS);
        receiveHint(OLD_HINT_MS);
        assertAwaits(true);
    }

    @Test
    public void limitThatChangesWhileTheNodeRuns()
    {
        settings().search_returning_node_after = new DurationSpec.LongMillisecondsBound("0s");
        hints.nodeStarts();
        assertAwaits(false);
        settings().search_returning_node_after = new DurationSpec.LongMillisecondsBound("10s");
        assertAwaits(true);
        pass(10_000);
        assertAwaits(false);
    }

    /** The log has the start and the end once, also when the setting turns the wait on or off. */
    @Test
    public void logOfTheWait()
    {
        ListAppender<ILoggingEvent> appender = appender();
        try
        {
            settings().search_returning_node_after = new DurationSpec.LongMillisecondsBound("0s");
            hints.nodeStarts();
            pass(1000);
            assertThat(appender.list).isEmpty();
            settings().search_returning_node_after = new DurationSpec.LongMillisecondsBound("10s");
            pass(1000);
            pass(1000);
            assertThat(lines(appender)).singleElement().asString()
                                       .contains("search other replicas than this node", "10s", "just started");
            pass(10_000);
            pass(1000);
            assertThat(lines(appender)).hasSize(2);
            assertThat(lines(appender).get(1)).contains("search_returning_node_after (10s) is over");
            settings().search_returning_node_after = limit;
            pass(1000);
            pass(MIN_QUIET_MS);
            pass(1000);
            assertThat(lines(appender)).hasSize(4);
            assertThat(lines(appender).get(3)).contains("no hint of an old write has come for 60 seconds",
                                                        "127.0.0.2");
        }
        finally
        {
            ((Logger) LoggerFactory.getLogger(AwaitedHints.class)).detachAppender(appender);
        }
    }

    private static ListAppender<ILoggingEvent> appender()
    {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        ((Logger) LoggerFactory.getLogger(AwaitedHints.class)).addAppender(appender);
        return appender;
    }

    private static List<String> lines(ListAppender<ILoggingEvent> appender)
    {
        List<String> lines = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
            lines.add(event.getFormattedMessage());
        return lines;
    }

    @Test
    public void quietTime()
    {
        assertThat(AwaitedHints.quietMs(1024, 1)).isEqualTo(MIN_QUIET_MS);
        assertThat(AwaitedHints.quietMs(1024, 3)).isEqualTo(MIN_QUIET_MS);
        assertThat(AwaitedHints.quietMs(0, 1000)).isEqualTo(MIN_QUIET_MS);
        // 512 KiB at 1024 KiB per second for 100 senders: 50 seconds
        assertThat(AwaitedHints.quietMs(1024, 101)).isEqualTo(100_000);
        assertThat(AwaitedHints.quietMs(1, 3)).isEqualTo(2_048_000);
    }
}
