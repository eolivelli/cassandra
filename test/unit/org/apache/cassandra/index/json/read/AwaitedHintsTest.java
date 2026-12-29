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
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.index.json.read.AwaitedHints.MIN_QUIET_MS;
import static org.apache.cassandra.index.json.read.AwaitedHints.OLD_HINT_MS;
import static org.assertj.core.api.Assertions.assertThat;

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

    private final TestClock clock = new TestClock();
    private boolean isUp = true;
    private final AwaitedHints hints = new AwaitedHints(clock, () -> isUp);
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

    @Test
    public void startWithoutHints()
    {
        hints.nodeStarts();
        assertAwaits(true);
        pass(MIN_QUIET_MS - 1);
        assertAwaits(true);
        pass(1);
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
        pass(1);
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
        pass(1);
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
        Logger logger = (Logger) LoggerFactory.getLogger(AwaitedHints.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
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
                                                        "nodetool listpendinghints");
        }
        finally
        {
            logger.detachAppender(appender);
        }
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
