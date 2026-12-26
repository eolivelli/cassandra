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

package org.apache.cassandra.distributed.test;

import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.net.InetAddresses;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.IndexMetadata;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The index statuses that the peers of a node see when it starts, or starts its gossip again.
 */
public class IndexStatusAtStartupTest extends TestBaseImpl
{
    private static final String SAI_INDEX = "sai_idx";
    private static final String OWN_INDEX = "own_idx";
    private static final String ONE_REPLICA = "one_replica";
    private static final String QUERY = "SELECT k FROM %s.t WHERE v = 1";
    private static final String ONE_REPLICA_QUERY = "SELECT k FROM " + ONE_REPLICA + ".t WHERE v = 1";

    @Test
    public void statusesAtStartup() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .withInstanceInitializer(BB::install)
                                           .start()))
        {
            IInvokableInstance node = cluster.get(1);
            IInvokableInstance peer = cluster.get(2);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int, w int)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + SAI_INDEX
                                              + " ON %s.t(v) USING 'StorageAttachedIndex'"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + OWN_INDEX + " ON %s.t(w) USING '"
                                              + OwnStatusIndex.class.getName() + '\''));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v, w) VALUES (1, 1, 1)"),
                                           ConsistencyLevel.ALL);
            // each range of this table has one replica
            cluster.schemaChange("CREATE KEYSPACE " + ONE_REPLICA + " WITH replication = "
                                 + "{'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE " + ONE_REPLICA + ".t (k int PRIMARY KEY, v int)");
            cluster.schemaChange("CREATE CUSTOM INDEX " + SAI_INDEX + " ON " + ONE_REPLICA
                                 + ".t(v) USING 'StorageAttachedIndex'");
            cluster.coordinator(1).execute("INSERT INTO " + ONE_REPLICA + ".t (k, v) VALUES (1, 1)",
                                           ConsistencyLevel.ALL);
            node.flush(KEYSPACE);
            node.runOnInstance(() -> manager().reportIndexBuilt(manager().getIndexByName(OWN_INDEX)));
            awaitStatus(peer, OWN_INDEX, Index.Status.BUILD_SUCCEEDED);
            awaitStatus(peer, SAI_INDEX, Index.Status.BUILD_SUCCEEDED);
            awaitStatus(peer, ONE_REPLICA, SAI_INDEX, Index.Status.BUILD_SUCCEEDED);

            // a report made while gossip is off reaches the peer when it is on again
            node.nodetoolResult("disablegossip").asserts().success();
            node.runOnInstance(() -> manager().reportIndexFailed(manager().getIndexByName(OWN_INDEX)));
            node.nodetoolResult("enablegossip").asserts().success();
            awaitStatus(peer, OWN_INDEX, Index.Status.BUILD_FAILED);
            node.runOnInstance(() -> manager().reportIndexBuilt(manager().getIndexByName(OWN_INDEX)));
            awaitStatus(peer, OWN_INDEX, Index.Status.BUILD_SUCCEEDED);

            try
            {
                statusesWhileTheBuildIsHeld(cluster);
            }
            finally
            {
                // a held build delays the end of the cluster
                if (!node.isShutdown())
                    node.runOnInstance(() -> BB.build.countDown());
            }
        }
    }

    private static void statusesWhileTheBuildIsHeld(Cluster cluster) throws Exception
    {
        IInvokableInstance node = cluster.get(1);
        IInvokableInstance peer = cluster.get(2);
        // the build of the SAI indexes is held while the node starts and joins
        peer.runOnInstance(() -> Gossiper.instance.register(new JoinRecorder()));
        restart(node);
        assertThat(firstStatus(node)).contains('"' + KEYSPACE + '.' + OWN_INDEX + "\":\"FULL_REBUILD_STARTED\"")
                                     .contains('"' + KEYSPACE + '.' + SAI_INDEX + "\":\"FULL_REBUILD_STARTED\"");
        // no old status once the peer has seen the restart
        await().atMost(1, TimeUnit.MINUTES).until(() -> peer.callOnInstance(() -> JoinRecorder.statusAtJoin != null));
        assertThat(peer.callOnInstance(() -> JoinRecorder.statusAtJoin))
            .isIn("FULL_REBUILD_STARTED", "BUILD_FAILED");
        // the report made after the first state was built
        awaitStatus(peer, OWN_INDEX, Index.Status.BUILD_FAILED);

        // the peer reads the other replicas, and fails when there is none
        awaitAlive(peer, 1);
        assertThat(peer.callOnInstance(() -> statusOnFirstNode(KEYSPACE, SAI_INDEX)))
            .isEqualTo("FULL_REBUILD_STARTED");
        for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
            assertThat(cluster.coordinator(2).execute(withKeyspace(QUERY), level)).hasNumberOfRows(1);
        assertThatThrownBy(() -> cluster.coordinator(2).execute(withKeyspace(QUERY), ConsistencyLevel.ALL))
            .hasMessageContaining("INDEX_BUILD_IN_PROGRESS");
        assertThatThrownBy(() -> cluster.coordinator(2).execute(ONE_REPLICA_QUERY, ConsistencyLevel.ONE))
            .hasMessageContaining("INDEX_BUILD_IN_PROGRESS");
        // the node knows that its own index is not built, whatever it gossips
        awaitAlive(node, 2);
        awaitAlive(node, 3);
        assertThatThrownBy(() -> cluster.coordinator(1).execute(ONE_REPLICA_QUERY, ConsistencyLevel.ONE))
            .hasMessageContaining("INDEX_BUILD_IN_PROGRESS");

        node.runOnInstance(() -> BB.build.countDown());
        awaitStatus(peer, SAI_INDEX, Index.Status.BUILD_SUCCEEDED);
        awaitStatus(peer, ONE_REPLICA, SAI_INDEX, Index.Status.BUILD_SUCCEEDED);
        assertThat(cluster.coordinator(2).execute(withKeyspace(QUERY), ConsistencyLevel.ALL)).hasNumberOfRows(1);
        assertThat(cluster.coordinator(2).execute(ONE_REPLICA_QUERY, ConsistencyLevel.ONE)).hasNumberOfRows(1);

        // without an index that manages its status the first state has no status of an index
        cluster.schemaChange(withKeyspace("DROP INDEX %s." + OWN_INDEX));
        restart(node);
        assertThat(firstStatus(node)).isEqualTo("none");
    }

    private static void restart(IInvokableInstance node) throws Exception
    {
        node.shutdown().get(1, TimeUnit.MINUTES);
        node.startup();
    }

    private static String firstStatus(IInvokableInstance node)
    {
        return node.callOnInstance(() -> BB.firstStatus);
    }

    private static void awaitStatus(IInvokableInstance peer, String index, Index.Status status)
    {
        awaitStatus(peer, KEYSPACE, index, status);
    }

    private static void awaitStatus(IInvokableInstance peer, String keyspace, String index, Index.Status status)
    {
        String expected = status.name();
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> expected.equals(peer.callOnInstance(() -> statusOnFirstNode(keyspace, index))));
    }

    private static void awaitAlive(IInvokableInstance from, int node)
    {
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> from.callOnInstance(() -> FailureDetector.instance.isAlive(address(node))));
    }

    private static String statusOnFirstNode(String keyspace, String index)
    {
        return IndexStatusManager.instance.getIndexStatus(firstNode(), keyspace, index).name();
    }

    private static InetAddressAndPort firstNode()
    {
        return address(1);
    }

    private static InetAddressAndPort address(int node)
    {
        return InetAddressAndPort.getByAddress(InetAddresses.forString("127.0.0." + node));
    }

    private static SecondaryIndexManager manager()
    {
        return Keyspace.open(KEYSPACE).getColumnFamilyStore("t").indexManager;
    }

    /**
     * Records, on the peer, the status of the index in the step that marks the first node restarted.
     */
    public static final class JoinRecorder implements IEndpointStateChangeSubscriber
    {
        static volatile String statusAtJoin;

        @Override
        public void onJoin(InetAddressAndPort endpoint, EndpointState state)
        {
            if (endpoint.equals(firstNode()))
                statusAtJoin = statusOnFirstNode(KEYSPACE, OWN_INDEX);
        }
    }

    /**
     * An index that reports building when it is registered, then what the test reports.
     */
    public static final class OwnStatusIndex extends StubIndex
    {
        private final ColumnFamilyStore baseCfs;

        public OwnStatusIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            this.baseCfs = baseCfs;
        }

        @Override
        public boolean managesOwnBuildStatus()
        {
            return true;
        }

        @Override
        public void register(IndexRegistry registry)
        {
            super.register(registry);
            baseCfs.indexManager.reportIndexBuilding(this);
        }
    }

    /**
     * Records the index status in the state with which gossip starts, then changes it just before the start, and holds
     * the builds of the SAI indexes that the node has when it starts, until the test releases them.
     */
    public static final class BB
    {
        static final CountDownLatch build = new CountDownLatch(1);
        static volatile String firstStatus;

        static void install(ClassLoader loader, int node)
        {
            new ByteBuddy().rebase(Gossiper.class)
                           .method(named("start").and(takesArguments(int.class, Map.class)))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(StorageAttachedIndex.class)
                           .method(named("getInitializationTask").or(named("getPreJoinTask")))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void start(@Argument(1) Map<ApplicationState, VersionedValue> states, @SuperCall Runnable start)
        {
            if (firstStatus == null)
            {
                VersionedValue status = states.get(ApplicationState.INDEX_STATUS);
                firstStatus = status == null ? "none" : status.value;
                if (firstStatus.contains(OWN_INDEX))
                    manager().reportIndexFailed(manager().getIndexByName(OWN_INDEX));
            }
            start.run();
        }

        /**
         * Before the node joins the ring, an SAI index is marked built if all its files are there: here some are
         * missing.
         */
        @SuppressWarnings("unused")
        public static Callable<?> getPreJoinTask(boolean hadBootstrap)
        {
            return null;
        }

        @SuppressWarnings("unused")
        public static Callable<?> getInitializationTask(@SuperCall Callable<Callable<?>> task) throws Exception
        {
            Callable<?> build = task.call();
            if (firstStatus != null)
                return build;

            return () -> {
                Uninterruptibles.awaitUninterruptibly(BB.build, 5, TimeUnit.MINUTES);
                return build.call();
            };
        }
    }
}
