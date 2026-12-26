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

package org.apache.cassandra.index;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import com.google.common.base.Strings;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.ReportedIndexStatusTest.ReportingIndex;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.gms.EndpointStateIndexStatusTest.parseAsHcd12;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the index statuses that a node gossips when its gossiper starts.
 */
public class InitialIndexStatusTest extends CQLTester
{
    private static final int MAX_GOSSIP_VALUE_LENGTH = 32767;

    @After
    public void dropIndexes()
    {
        // whether the node gossips depends on all the indexes
        dropTable("DROP TABLE %s");
    }

    @Test
    public void nothingWithoutAnIndexThatManagesItsStatus()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        Index index = manager().getIndexByName(createIndex("CREATE INDEX ON %s(v)"));
        assertThat(IndexStatusManager.instance.initialLocalIndexStatus()).isNull();

        try (Published published = new Published())
        {
            IndexStatusManager.instance.publishLocalIndexStatus();
            // publications run in order
            manager().makeIndexNonQueryable(index, Index.Status.BUILD_FAILED);
            published.awaitLast(index, Index.Status.BUILD_FAILED);
            assertThat(published.values).hasSize(1);
        }
    }

    @Test
    public void statusesOfAllTheIndexesInTheLegacyFormat() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        Index other = manager().getIndexByName(createIndex("CREATE INDEX ON %s(v)"));
        Index index = createReportingIndex();
        assertThat(parseAsHcd12(IndexStatusManager.instance.initialLocalIndexStatus().value))
            .containsEntry(key(other), Index.Status.BUILD_SUCCEEDED)
            .doesNotContainKey(key(index));

        manager().reportIndexBuilding(index);
        String value = IndexStatusManager.instance.initialLocalIndexStatus().value;
        assertThat(parseAsHcd12(value))
            .containsEntry(key(other), Index.Status.BUILD_SUCCEEDED)
            .containsEntry(key(index), Index.Status.FULL_REBUILD_STARTED);

        boolean forced = DatabaseDescriptor.getForceOptimizedIndexStatusFormat();
        DatabaseDescriptor.setForceOptimizedIndexStatusFormat(true);
        try
        {
            String compact = IndexStatusManager.instance.initialLocalIndexStatus().value;
            Map<String, Index.Status> statuses = IndexStatusFormat.fromSerializedFormat(value);
            assertThat(compact).isEqualTo(IndexStatusFormat.toSerializedFormat(statuses));
        }
        finally
        {
            DatabaseDescriptor.setForceOptimizedIndexStatusFormat(forced);
        }
    }

    /**
     * The index of a class that this node does not know manages its status, and never reports it: the peers forget the
     * status it had before.
     */
    @Test
    public void statusesWithANoopIndex() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        Index other = manager().getIndexByName(createIndex("CREATE INDEX ON %s(v)"));
        Index noop = manager().getIndexByName(createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(w) USING '%s'",
                                                                             NoopIndex.class.getName())));
        assertThat(parseAsHcd12(IndexStatusManager.instance.initialLocalIndexStatus().value))
            .containsEntry(key(other), Index.Status.BUILD_SUCCEEDED)
            .doesNotContainKey(key(noop));
    }

    @Test
    public void tooLongForTheFirstGossipState() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        Index index = createReportingIndex();
        manager().reportIndexBuilding(index);
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        Map<String, Index.Status> local = IndexStatusManager.instance.peerIndexStatus
                                                                     .computeIfAbsent(node, k -> new HashMap<>());
        String padding = "p.";
        local.put(padding, Index.Status.BUILD_SUCCEEDED);
        int length = IndexStatusManager.instance.initialLocalIndexStatus().value.length();
        local.remove(padding);

        Logger logger = (Logger) LoggerFactory.getLogger(IndexStatusManager.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            padding += Strings.repeat("i", MAX_GOSSIP_VALUE_LENGTH - length);
            local.put(padding, Index.Status.BUILD_SUCCEEDED);
            VersionedValue longest = IndexStatusManager.instance.initialLocalIndexStatus();
            assertThat(longest.value).hasSize(MAX_GOSSIP_VALUE_LENGTH);
            assertThat(roundTrip(longest).value).isEqualTo(longest.value);
            assertThat(appender.list).isEmpty();

            local.remove(padding);
            padding += 'i';
            local.put(padding, Index.Status.BUILD_SUCCEEDED);
            String tooLong = IndexStatusFormat.toLegacySerializedFormat(local);
            assertThat(tooLong).hasSize(MAX_GOSSIP_VALUE_LENGTH + 1);
            assertThat(IndexStatusManager.instance.initialLocalIndexStatus()).isNull();
            assertThat(messages(appender, Level.ERROR)).singleElement().asString()
                                                       .contains("too long to be gossiped: 32768 bytes");
            assertThatThrownBy(() -> roundTrip(VersionedValue.unsafeMakeVersionedValue(tooLong, 1)))
                .isInstanceOf(AssertionError.class);

            // nor is it published once gossip has started, or started again
            try (Published published = new Published())
            {
                IndexStatusManager.instance.publishLocalIndexStatus();
                local.remove(padding);
                IndexStatusManager.instance.publishLocalIndexStatus();
                published.awaitLast(index, Index.Status.FULL_REBUILD_STARTED);
                assertThat(published.values).singleElement().satisfies(v -> assertThat(v).isEqualTo(local));
            }
            // one error for the two
            assertThat(appender.list).hasSize(1);
        }
        finally
        {
            local.remove(padding);
            logger.detachAppender(appender);
        }
    }

    /**
     * As when the keyspace is dropped while the indexes are looked up.
     */
    @Test
    public void keyspaceThatIsNotOpenStaysClosed()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                         "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        Schema.instance.maybeRemoveKeyspaceInstance(keyspace, removed -> {});
        try
        {
            assertThat(IndexStatusManager.instance.initialLocalIndexStatus()).isNull();
            IndexStatusManager.instance.publishLocalIndexStatus();
            assertThat(Schema.instance.getKeyspaceInstance(keyspace)).isNull();
        }
        finally
        {
            Keyspace.open(keyspace);
        }
    }

    @Test
    public void failureOfAnIndexDoesNotReachTheStartOfTheNode()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(w) USING '%s'", FailingIndex.class.getName()));
        FailingIndex.fail = true;
        try
        {
            assertThat(IndexStatusManager.instance.initialLocalIndexStatus()).isNull();
            IndexStatusManager.instance.publishLocalIndexStatus();
        }
        finally
        {
            FailingIndex.fail = false;
        }
    }

    @Test
    public void reportWhileTheGossiperIsStoppedIsPublishedLater()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        Index index = createReportingIndex();
        manager().reportIndexFailed(index);
        try (Published published = new Published())
        {
            assertThat(published.values).isEmpty();
            IndexStatusManager.instance.publishLocalIndexStatus();
            published.awaitLast(index, Index.Status.BUILD_FAILED);
        }
    }

    private Index createReportingIndex()
    {
        return manager().getIndexByName(createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(w) USING '%s'",
                                                                       ReportingIndex.class.getName())));
    }

    private SecondaryIndexManager manager()
    {
        return getCurrentColumnFamilyStore().indexManager;
    }

    static String key(Index index)
    {
        return KEYSPACE + '.' + index.getIndexMetadata().name;
    }

    static List<String> messages(ListAppender<ILoggingEvent> appender, Level level)
    {
        List<String> messages = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
        {
            if (event.getLevel() == level)
                messages.add(event.getFormattedMessage());
        }
        return messages;
    }

    private static VersionedValue roundTrip(VersionedValue value) throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            VersionedValue.serializer.serialize(value, out, MessagingService.current_version);
            assertThat(VersionedValue.serializer.serializedSize(value, MessagingService.current_version))
                .isEqualTo(out.getLength());
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                return VersionedValue.serializer.deserialize(in, MessagingService.current_version);
            }
        }
    }

    public static class FailingIndex extends ReportingIndex
    {
        static volatile boolean fail;

        public FailingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean managesOwnBuildStatus()
        {
            if (fail)
                throw new IllegalStateException("configured to fail");
            return super.managesOwnBuildStatus();
        }
    }

    /**
     * Starts the gossiper and records the index statuses that this node publishes, until it is closed.
     */
    static final class Published implements IEndpointStateChangeSubscriber, AutoCloseable
    {
        final List<Map<String, Index.Status>> values = new CopyOnWriteArrayList<>();

        Published()
        {
            Gossiper.instance.register(this);
            Gossiper.instance.start(0);
        }

        @Override
        public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
        {
            if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) && state == ApplicationState.INDEX_STATUS)
                values.add(IndexStatusFormat.fromSerializedFormat(value.value));
        }

        void awaitLast(Index index, Index.Status status)
        {
            awaitLast(key(index), status);
        }

        void awaitLast(String index, Index.Status status)
        {
            Util.spinAssertEquals(status, () -> last().get(index), 60);
        }

        void await(int count)
        {
            Util.spinAssertEquals(count, values::size, 60);
        }

        Map<String, Index.Status> last()
        {
            return values.isEmpty() ? Collections.emptyMap() : values.get(values.size() - 1);
        }

        @Override
        public void close()
        {
            Gossiper.instance.stop();
            Gossiper.instance.unregister(this);
        }
    }
}
