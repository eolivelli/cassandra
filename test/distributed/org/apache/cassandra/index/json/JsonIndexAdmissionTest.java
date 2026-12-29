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
package org.apache.cassandra.index.json;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.awaitility.Awaitility;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A coordinator refuses the writes of a key when more than half of its replicas in the datacenter are overloaded, from
 * the pressures that these report in their answers. A refused write reaches no replica; what a slow replica drops
 * leaves its base table complete, and no hint.
 * <p>
 * A coordinator knows the pressure of a replica for a token slice once a write of its own to that slice was answered.
 * Each node has one shard here, so that the first answer counts for every key.
 */
public class JsonIndexAdmissionTest extends TestBaseImpl
{
    private static final String INDEX = "docs_index";
    private static final String REFUSED = "is overloaded, misses writes, has failed or is down on more than half of " +
                                          "the replicas";
    private static final int AT_THE_MARK = 60;
    /** Over the mark, and under the ceiling of the work that a shard takes. */
    private static final int OVER_THE_MARK = 70;
    /** Over the mark, with a write that has waited as long as a flush waits: the shard drops what it is given. */
    private static final int OVER_THE_CEILING = 300;

    private static final String NO_ROOM = "has little room left for more writes on a replica of the key";

    private final List<Integer> accepted = new ArrayList<>();
    private int nextKey;

    private static Cluster start(Cluster.Builder builder, String variant, String replication) throws Exception
    {
        // one shard on a node: there is one at least for each directory, and more with more threads
        Cluster cluster = builder.withDynamicPortAllocation(true)
                                 .withDataDirCount(1)
                                 .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                             .set("storage_compatibility_mode", "NONE")
                                                             .set("paxos_variant", variant)
                                                             .set("json_index", Map.of("allow_create", true,
                                                                                       "indexer_threads", 1,
                                                                                       "refresh_interval_ms", 100,
                                                                                       "refresh_max_interval_ms", 200)))
                                 .start();
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = " + replication);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.docs (k int PRIMARY KEY, doc text)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + INDEX + " ON %s.docs (doc) USING 'JsonIndex'"));
        for (int seen = 1; seen <= cluster.size(); seen++)
            awaitStatus(cluster, seen, Index.Status.BUILD_SUCCEEDED);
        return cluster;
    }

    /** Every coordinator sees this status of the index of the node. */
    private static void awaitStatus(Cluster cluster, int node, Index.Status status)
    {
        String name = status.name();
        InetSocketAddress address = cluster.get(node).broadcastAddress();
        for (IInvokableInstance coordinator : cluster)
        {
            Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> coordinator.callOnInstance(() -> {
                InetAddressAndPort peer = InetAddressAndPort.getByAddressOverrideDefaults(address.getAddress(),
                                                                                          address.getPort());
                return IndexStatusManager.instance.getIndexStatus(peer, KEYSPACE, INDEX).name();
            }).equals(name));
        }
    }

    /** The node tells the others this status of its index. */
    private static void setStatus(Cluster cluster, int node, Index.Status status)
    {
        String name = status.name();
        cluster.get(node).runOnInstance(() -> IndexStatusManager.instance.propagateLocalIndexStatus(
            KEYSPACE, INDEX, Index.Status.valueOf(name)));
        awaitStatus(cluster, node, status);
    }

    /** The index of the node stays built, and refuses the queries of its only shard. */
    private static void awaitHealing(Cluster cluster, int node)
    {
        Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> slicesBeingHealed(cluster, node) == 1);
        awaitStatus(cluster, node, Index.Status.BUILD_SUCCEEDED);
    }

    private static int slicesBeingHealed(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(
            () -> ((JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager.getIndexByName(INDEX))
                  .lifecycle().shards().slicesBeingHealed());
    }

    /** Whether the node builds the rows that its shard dropped. */
    private static void setBuilds(Cluster cluster, int node, boolean areBuilt)
    {
        cluster.get(node).runOnInstance(() -> {
            TableBuilds builds = ((JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                                      .getIndexByName(INDEX)).lifecycle().shards().builds();
            if (areBuilt)
                builds.start();
            else
                builds.hold();
        });
    }

    private static void setPressure(Cluster cluster, int node, int percent)
    {
        cluster.get(node).runOnInstance(() -> {
            JsonIndex index = (JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs")
                                                  .indexManager.getIndexByName(INDEX);
            for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            {
                queue.setPressureFloor(percent);
                queue.setLiveWaitFloor(percent >= OVER_THE_CEILING ? 1 : 0, TimeUnit.HOURS);
            }
        });
    }

    /** How long the coordinators remember a pressure. */
    private static void setTtl(Cluster cluster, String ttl)
    {
        cluster.forEach(node -> node.runOnInstance(
            () -> DatabaseDescriptor.getRawConfig().json_index.admission_pressure_ttl =
                  new DurationSpec.LongMillisecondsBound(ttl)));
    }

    private static void insert(Cluster cluster, int coordinator, int key, ConsistencyLevel level)
    {
        cluster.coordinator(coordinator).execute(withKeyspace("INSERT INTO %s.docs (k, doc) VALUES (?, '{\"a\": 1}')"),
                                                 level, key);
    }

    private void write(Cluster cluster, int coordinator)
    {
        insert(cluster, coordinator, nextKey, ALL);
        accepted.add(nextKey++);
    }

    private void assertRefused(Cluster cluster, int coordinator)
    {
        assertRefused(cluster, coordinator, REFUSED);
    }

    private void assertRefused(Cluster cluster, int coordinator, String reason)
    {
        int key = nextKey++;
        assertThatThrownBy(() -> insert(cluster, coordinator, key, ALL)).hasMessageContaining(reason);
        for (IInvokableInstance node : cluster)
            assertThat(node.executeInternal(withKeyspace("SELECT k FROM %s.docs WHERE k = ?"), key)).isEmpty();
    }

    /** Every node is a replica of every row. */
    private void assertBaseTableIsComplete(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
            assertThat(node.executeInternal(withKeyspace("SELECT k FROM %s.docs"))).hasNumberOfRows(accepted.size());
        assertNoHint(cluster);
    }

    private static void assertNoHint(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
            assertThat(node.callOnInstance(() -> StorageMetrics.totalHints.getCount())).isZero();
    }

    @Test
    public void testReplicasOverTheMark() throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), "v2", "{'class': 'SimpleStrategy', 'replication_factor': 3}"))
        {
            setTtl(cluster, "1h");
            setPressure(cluster, 3, OVER_THE_MARK);
            for (int i = 0; i < 5; i++)
            {
                write(cluster, 1);
                write(cluster, 3);
            }

            setPressure(cluster, 2, AT_THE_MARK - 1);
            write(cluster, 1);
            write(cluster, 1);

            // a replica whose index is built counts by its pressure only
            setStatus(cluster, 2, Index.Status.FULL_REBUILD_STARTED);
            write(cluster, 1);
            write(cluster, 3);
            setStatus(cluster, 2, Index.Status.BUILD_SUCCEEDED);

            // the answers to one write tell that a second replica is at the mark
            setPressure(cluster, 2, AT_THE_MARK);
            write(cluster, 1);
            assertRefused(cluster, 1);
            assertRefused(cluster, 1);
            // a coordinator learns the figure of the third replica from the answers to its own writes
            write(cluster, 2);
            assertRefused(cluster, 2);

            setPressure(cluster, 2, 0);
            setPressure(cluster, 3, 0);
            assertRefused(cluster, 1);
            setTtl(cluster, "1ms");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().until(() -> {
                insert(cluster, 1, nextKey, ALL);
                return true;
            });
            accepted.add(nextKey++);
            assertBaseTableIsComplete(cluster);
        }
    }

    /**
     * A node whose reads are disabled takes the writes: it counts by its pressure, as before.
     */
    @Test
    public void testReplicasWhoseReadsAreDisabled() throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), "v2", "{'class': 'SimpleStrategy', 'replication_factor': 3}"))
        {
            setTtl(cluster, "1h");
            setPressure(cluster, 2, OVER_THE_MARK);
            writeFromAll(cluster);
            switchReads(cluster, 3, "disable_reads", Index.Status.FULL_REBUILD_STARTED);
            writeFromAll(cluster);
            switchReads(cluster, 3, "enable_reads", Index.Status.BUILD_SUCCEEDED);

            for (int node = 1; node <= 3; node++)
                setPressure(cluster, node, OVER_THE_CEILING);
            assertRefusedByOthers(cluster);
            for (int node = 1; node <= 3; node++)
                switchReads(cluster, node, "disable_reads", Index.Status.FULL_REBUILD_STARTED);
            assertRefusedByOthers(cluster);

            for (int node = 1; node <= 3; node++)
            {
                setPressure(cluster, node, 0);
                switchReads(cluster, node, "enable_reads", Index.Status.BUILD_SUCCEEDED);
            }
            setTtl(cluster, "1ms");
            awaitAdmission(cluster, 1);
            assertBaseTableIsComplete(cluster);
            // no write was dropped
            assertThat(count(cluster, 1, ALL)).isEqualTo(accepted.size());
        }
    }

    /** Twice: a coordinator learns the figures from the answers to the first write. */
    private void writeFromAll(Cluster cluster)
    {
        for (int i = 0; i < 2; i++)
        {
            for (int coordinator = 1; coordinator <= 3; coordinator++)
                write(cluster, coordinator);
        }
    }

    /** By those that know the figure of the second node, beside their own. */
    private void assertRefusedByOthers(Cluster cluster)
    {
        for (int coordinator : new int[]{ 1, 3, 1, 3 })
            assertRefused(cluster, coordinator);
    }

    private static void switchReads(Cluster cluster, int node, String command, Index.Status status)
    {
        cluster.get(node).nodetoolResult("json_index", command, withKeyspace("%s.docs")).asserts().success();
        awaitStatus(cluster, node, status);
    }

    /** The part of the space of the queued writes that the table holds on the node, in percent, 0 for its own. */
    private static void setSpace(Cluster cluster, int node, int percent)
    {
        cluster.get(node).runOnInstance(
            () -> ((JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager.getIndexByName(INDEX))
                  .lifecycle().shards().queues().setSpaceFloor(percent));
    }

    /** The writes that wait for their admission, as a client does that tries again. */
    private void awaitAdmission(Cluster cluster, int coordinator)
    {
        Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions().until(() -> {
            insert(cluster, coordinator, nextKey, ALL);
            return true;
        });
        accepted.add(nextKey++);
    }

    /**
     * One replica with little room left closes the admission by itself, until it is under the mark or for a limited
     * time, and never when its index has failed.
     */
    @Test
    public void testReplicaWithLittleRoom() throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), "v2", "{'class': 'SimpleStrategy', 'replication_factor': 3}"))
        {
            setTtl(cluster, "1h");
            setSpace(cluster, 3, 79);
            for (int coordinator : new int[]{ 1, 1, 3, 3 })
                write(cluster, coordinator);

            // a coordinator that is that replica knows it at once, another one from the answers to one write
            setSpace(cluster, 3, 80);
            write(cluster, 1);
            assertRefused(cluster, 1, NO_ROOM);
            assertRefused(cluster, 3, NO_ROOM);

            setStatus(cluster, 3, Index.Status.BUILD_FAILED);
            write(cluster, 1);
            write(cluster, 3);
            setStatus(cluster, 3, Index.Status.BUILD_SUCCEEDED);
            assertRefused(cluster, 1, NO_ROOM);

            setSpace(cluster, 3, AT_THE_MARK - 1);
            write(cluster, 3);
            setTtl(cluster, "1ms");
            awaitAdmission(cluster, 1);

            // it stays as full as it is: the writes are refused for some time, and then no more
            setSpace(cluster, 3, 80);
            assertRefused(cluster, 3, NO_ROOM);
            awaitAdmission(cluster, 3);
            // the report that this coordinator still has of before is replaced
            awaitAdmission(cluster, 1);
            setTtl(cluster, "1h");
            for (int coordinator : new int[]{ 1, 1, 3, 3 })
                write(cluster, coordinator);
            assertBaseTableIsComplete(cluster);
            assertThat(count(cluster, 1, ALL)).isEqualTo(accepted.size());
        }
    }

    /**
     * A replica that is over its ceiling alone drops its writes and refuses the queries of their slice; the writes go
     * on. It counts once another replica is over the mark, and builds the rows by itself.
     */
    @Test
    public void testReplicasThatDropWrites() throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), "v2", "{'class': 'SimpleStrategy', 'replication_factor': 3}"))
        {
            setTtl(cluster, "1h");
            setBuilds(cluster, 2, false);
            setBuilds(cluster, 3, false);
            setPressure(cluster, 2, OVER_THE_CEILING);
            for (int i = 0; i < 5; i++)
                write(cluster, 1);
            awaitHealing(cluster, 2);
            write(cluster, 1);
            assertBaseTableIsComplete(cluster);
            for (int coordinator : new int[]{ 1, 3 })
                assertThat(count(cluster, coordinator, QUORUM)).isEqualTo(accepted.size());
            setPressure(cluster, 2, 0);

            setPressure(cluster, 3, OVER_THE_MARK);
            write(cluster, 1);
            assertRefused(cluster, 1);

            // the third one drops some too, with the writes that a coordinator without its figure lets pass
            setTtl(cluster, "1ms");
            setPressure(cluster, 3, OVER_THE_CEILING);
            awaitAdmission(cluster, 1);
            awaitHealing(cluster, 3);
            setPressure(cluster, 2, OVER_THE_MARK);
            awaitAdmission(cluster, 1);
            setTtl(cluster, "1h");
            // they build nothing before fewer writes come
            for (int i = 0; i < 3; i++)
                assertRefused(cluster, 1);
            setTtl(cluster, "1ms");
            setPressure(cluster, 2, 0);
            setPressure(cluster, 3, 0);
            awaitAdmission(cluster, 1);
            setTtl(cluster, "1h");
            for (int i = 0; i < 3; i++)
                write(cluster, 1);
            setPressure(cluster, 1, OVER_THE_MARK);
            assertRefused(cluster, 1);

            for (int node = 1; node <= 3; node++)
                setPressure(cluster, node, 0);
            write(cluster, 1);
            assertBaseTableIsComplete(cluster);
            for (int node = 2; node <= 3; node++)
            {
                int healed = node;
                awaitHealing(cluster, node);
                setBuilds(cluster, node, true);
                Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> slicesBeingHealed(cluster, healed) == 0);
            }
            assertThat(count(cluster, 1, ALL)).isEqualTo(accepted.size());
        }
    }

    /**
     * Two replicas drop writes, new rows, new versions and deletions, one after the other and under the same load. Each
     * serves the slice again by itself, and has all the rows.
     */
    @Test
    public void testDroppedWritesAreBuiltUnderLoad() throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), "v2", "{'class': 'SimpleStrategy', 'replication_factor': 3}"))
        {
            // the writes are refused while two replicas are over the mark, but for those of one round trip each time
            setTtl(cluster, "20ms");
            AtomicBoolean isStopped = new AtomicBoolean();
            AtomicInteger written = new AtomicInteger();
            CompletableFuture<Void> load = CompletableFuture.runAsync(() -> writeUntil(cluster, isStopped, written));
            try
            {
                for (int node = 2; node <= 3; node++)
                {
                    setPressure(cluster, node, OVER_THE_CEILING);
                    awaitHealing(cluster, node);
                    awaitWrites(written, 100);
                }
                for (int node = 2; node <= 3; node++)
                {
                    int healed = node;
                    assertThat(slicesBeingHealed(cluster, node)).isEqualTo(1);
                    setPressure(cluster, node, 0);
                    Awaitility.await().atMost(2, TimeUnit.MINUTES)
                              .until(() -> slicesBeingHealed(cluster, healed) == 0);
                    awaitWrites(written, 100);
                }
            }
            finally
            {
                isStopped.set(true);
                load.get(1, TimeUnit.MINUTES);
            }
            for (int node = 1; node <= 3; node++)
            {
                IInvokableInstance alone = cluster.get(node);
                assertThat(slicesBeingHealed(cluster, node)).isZero();
                assertThat(gapFlushes(alone)).as("node " + node).isEqualTo(node == 1 ? 0 : 1);
                int coordinator = node;
                cluster.filters().reset();
                cluster.filters().allVerbs().from(node).drop();
                for (int value = 0; value < 2; value++)
                {
                    String rowsOfTheValue = withKeyspace("SELECT k FROM %s.docs WHERE doc = '{\"a\": " + value +
                                                         "}' ALLOW FILTERING");
                    int rows = alone.executeInternal(rowsOfTheValue).length;
                    assertThat(rows).isPositive();
                    String query = withKeyspace("SELECT json_index_count(doc) FROM %s.docs WHERE expr(" + INDEX +
                                                ", '{\"filter\": {\"a\": " + value + "}, \"refresh\": \"wait_for\"}')");
                    // refused while a node that does not answer is not known as down
                    Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions().untilAsserted(
                        () -> assertThat(cluster.coordinator(coordinator).execute(query, ConsistencyLevel.ONE)[0][0])
                              .isEqualTo((long) rows));
                }
            }
        }
    }

    /** Rows of the value 0, some of which then get the value 1 and others are deleted. */
    private static void writeUntil(Cluster cluster, AtomicBoolean isStopped, AtomicInteger written)
    {
        for (int key = 0; !isStopped.get(); key++)
        {
            writeOnceAdmitted(cluster, isStopped, "INSERT INTO %s.docs (k, doc) VALUES (?, '{\"a\": 0}')", key);
            int changed = key / 2;
            if (changed % 3 == 1)
                writeOnceAdmitted(cluster, isStopped, "INSERT INTO %s.docs (k, doc) VALUES (?, '{\"a\": 1}')",
                                  changed);
            else if (changed % 3 == 2)
                writeOnceAdmitted(cluster, isStopped, "DELETE FROM %s.docs WHERE k = ?", changed);
            written.incrementAndGet();
        }
    }

    /** Tries again, as a client does, a write that is refused as one replica heals and another is over the mark. */
    private static void writeOnceAdmitted(Cluster cluster, AtomicBoolean isStopped, String query, int key)
    {
        // the node logs each refusal, and the output of the test is kept on the heap
        Awaitility.await().atMost(2, TimeUnit.MINUTES).pollDelay(0, TimeUnit.MILLISECONDS)
                  .pollInterval(5, TimeUnit.MILLISECONDS)
                  .until(() -> isStopped.get() || isAdmitted(cluster, query, key));
    }

    private static boolean isAdmitted(Cluster cluster, String query, int key)
    {
        try
        {
            cluster.coordinator(1).execute(withKeyspace(query), ALL, key);
            return true;
        }
        catch (RuntimeException e)
        {
            if (!String.valueOf(e.getMessage()).contains(REFUSED))
                throw e;
            return false;
        }
    }

    private static void awaitWrites(AtomicInteger written, int count)
    {
        int before = written.get();
        Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> written.get() >= before + count);
    }

    private static long gapFlushes(IInvokableInstance node)
    {
        return node.callOnInstance(
            () -> ((JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager.getIndexByName(INDEX))
                  .lifecycle().shards().gapFlushes());
    }

    /**
     * One replica is down: that refuses nothing until another one is over the mark, and the writes go on once it is
     * back.
     */
    @Test
    public void testReplicaThatIsDown() throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), "v2", "{'class': 'SimpleStrategy', 'replication_factor': 3}"))
        {
            setTtl(cluster, "1h");
            cluster.get(3).shutdown().get();
            for (int seen = 1; seen <= 2; seen++)
                awaitAlive(cluster, seen, 3, false);
            for (int coordinator : new int[]{ 1, 2 })
                writeAtQuorum(cluster, coordinator);

            // the first coordinator learns it from the answers to one write
            setPressure(cluster, 2, AT_THE_MARK);
            writeAtQuorum(cluster, 1);
            for (int coordinator : new int[]{ 1, 2 })
                assertThatThrownBy(() -> insert(cluster, coordinator, nextKey, QUORUM)).hasMessageContaining(REFUSED);

            cluster.get(3).startup();
            for (int seen = 1; seen <= 2; seen++)
                awaitAlive(cluster, seen, 3, true);
            write(cluster, 1);
            write(cluster, 2);
            setPressure(cluster, 2, 0);
            // the last node gets the writes that it missed from the hints of the others
            Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> cluster.get(3).executeInternal(withKeyspace("SELECT k FROM %s.docs")).length ==
                                   accepted.size());
            Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> count(cluster, 1, ALL) == accepted.size());
        }
    }

    private void writeAtQuorum(Cluster cluster, int coordinator)
    {
        insert(cluster, coordinator, nextKey, QUORUM);
        accepted.add(nextKey++);
    }

    private static void awaitAlive(Cluster cluster, int node, int peer, boolean isAlive)
    {
        InetSocketAddress address = cluster.get(peer).broadcastAddress();
        Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> cluster.get(node).callOnInstance(
            () -> FailureDetector.instance.isAlive(InetAddressAndPort.getByAddressOverrideDefaults(
                address.getAddress(), address.getPort()))) == isAlive);
    }

    /** The rows that the index finds, with the writes acknowledged before. */
    private static long count(Cluster cluster, int coordinator, ConsistencyLevel level)
    {
        String query = withKeyspace("SELECT json_index_count(doc) FROM %s.docs WHERE expr(" + INDEX +
                                    ", '{\"refresh\": \"wait_for\"}')");
        return (Long) cluster.coordinator(coordinator).execute(query, level)[0][0];
    }

    /** One round of writes passes for each time that the figures are kept: a refused write brings no answer. */
    @Test
    public void testCoordinatorThatIsNotAReplica() throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), "v2", "{'class': 'SimpleStrategy', 'replication_factor': 2}"))
        {
            List<Integer> keys = keysOfTheOthers(cluster);
            setTtl(cluster, "1h");
            for (int node = 2; node <= 3; node++)
                setPressure(cluster, node, OVER_THE_MARK);
            insert(cluster, 1, keys.get(0), ALL);
            for (int key : keys.subList(1, 10))
                assertThatThrownBy(() -> insert(cluster, 1, key, ALL)).hasMessageContaining(REFUSED);
            assertThat(cluster.get(1).callOnInstance(
                () -> ((JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                           .getIndexByName(INDEX)).writes().metrics().writesRefused.getCount()))
            .isEqualTo(9);
            assertNoHint(cluster);
        }
    }

    /** Keys that the first node is no replica of. */
    private static List<Integer> keysOfTheOthers(Cluster cluster)
    {
        List<Integer> keys = new ArrayList<>();
        for (int key = 0; keys.size() < 10; key++)
        {
            int candidate = key;
            if (cluster.get(1).callOnInstance(() -> {
                ByteBuffer bytes = Int32Type.instance.decompose(candidate);
                return !StorageService.instance.getNaturalReplicasForToken(KEYSPACE, bytes).endpoints()
                                               .contains(FBUtilities.getBroadcastAddressAndPort());
            }))
                keys.add(key);
        }
        return keys;
    }

    @Test
    public void testLwtsOfPaxosV1() throws Exception
    {
        checkLwts("v1");
    }

    @Test
    public void testLwtsOfPaxosV2() throws Exception
    {
        checkLwts("v2");
    }

    /**
     * A table that only LWTs write has the figures of the answers to their commits. A refused one starts no Paxos
     * round.
     */
    private void checkLwts(String variant) throws Exception
    {
        try (Cluster cluster = start(Cluster.build(3), variant, "{'class': 'SimpleStrategy', 'replication_factor': 2}"))
        {
            List<Integer> keys = keysOfTheOthers(cluster);
            AtomicInteger rounds = new AtomicInteger();
            cluster.filters().verbs(Verb.PAXOS_PREPARE_REQ.id, Verb.PAXOS2_PREPARE_REQ.id)
                   .messagesMatching((from, to, message) -> {
                       rounds.incrementAndGet();
                       return false;
                   }).drop();
            setTtl(cluster, "1h");
            for (int node = 1; node <= 3; node++)
                setPressure(cluster, node, OVER_THE_MARK);
            // the first node is no replica of these keys, and one of the others is the coordinator of its own
            for (int coordinator = 1; coordinator <= 2; coordinator++)
            {
                int first = keys.remove(0);
                insertIfAbsent(cluster, coordinator, first);
                assertThat(rounds.getAndSet(0)).isPositive();
                int refusing = coordinator;
                // refused though its condition does not hold
                assertThatThrownBy(() -> insertIfAbsent(cluster, refusing, first)).hasMessageContaining(REFUSED);
                for (int key : List.of(keys.remove(0), keys.remove(0)))
                {
                    assertThatThrownBy(() -> insertIfAbsent(cluster, refusing, key)).hasMessageContaining(REFUSED);
                    assertThatThrownBy(() -> updateInBatch(cluster, refusing, key)).hasMessageContaining(REFUSED);
                    assertThat(rounds.get()).isZero();
                    assertThat(cluster.coordinator(3).execute(withKeyspace("SELECT k FROM %s.docs WHERE k = ?"),
                                                              ConsistencyLevel.SERIAL, key)).isEmpty();
                    // of the read
                    rounds.set(0);
                }
            }
            assertNoHint(cluster);
        }
    }

    private static void insertIfAbsent(Cluster cluster, int coordinator, int key)
    {
        Object[][] rows = cluster.coordinator(coordinator).execute(
            withKeyspace("INSERT INTO %s.docs (k, doc) VALUES (?, '{\"a\": 1}') IF NOT EXISTS"), QUORUM, key);
        assertThat(rows[0][0]).isEqualTo(true);
    }

    private static void updateInBatch(Cluster cluster, int coordinator, int key)
    {
        cluster.coordinator(coordinator).execute(
            withKeyspace("BEGIN BATCH " +
                         "INSERT INTO %1$s.docs (k, doc) VALUES (?, '{\"a\": 1}') IF NOT EXISTS; " +
                         "UPDATE %1$s.docs SET doc = '{\"a\": 2}' WHERE k = ?; " +
                         "APPLY BATCH"), QUORUM, key, key);
    }

    /**
     * The replicas of a remote datacenter do not count, though they are the most: over their ceiling they drop
     * writes, and under the mark they do not make up for the one here. The only replica here counts by its
     * pressure, also once it has dropped some.
     */
    @Test
    public void testOtherDatacenter() throws Exception
    {
        try (Cluster cluster = start(Cluster.build().withRack("datacenter1", "rack1", 1)
                                                    .withRack("datacenter2", "rack1", 2), "v2",
                                     "{'class': 'NetworkTopologyStrategy', 'datacenter1': 1, 'datacenter2': 2}"))
        {
            setTtl(cluster, "1h");
            for (int node = 1; node <= 3; node++)
                setBuilds(cluster, node, false);
            setPressure(cluster, 1, OVER_THE_MARK);
            assertRefused(cluster, 1);
            setPressure(cluster, 1, 0);
            for (int percent : new int[]{ OVER_THE_MARK, OVER_THE_CEILING })
            {
                setPressure(cluster, 2, percent);
                setPressure(cluster, 3, percent);
                for (int i = 0; i < 10; i++)
                    write(cluster, 1);
                assertThat(knowsNoPressure(cluster, 1)).isTrue();
            }
            awaitHealing(cluster, 2);
            awaitHealing(cluster, 3);
            write(cluster, 1);
            assertBaseTableIsComplete(cluster);
            assertThat(count(cluster, 1, ConsistencyLevel.LOCAL_QUORUM)).isEqualTo(accepted.size());

            setPressure(cluster, 2, 0);
            setPressure(cluster, 3, 0);
            setPressure(cluster, 1, OVER_THE_CEILING);
            assertRefused(cluster, 1);
            // the writes of another datacenter are not refused for the replica here
            write(cluster, 2);
            awaitHealing(cluster, 1);
            assertRefused(cluster, 1);
            setPressure(cluster, 1, 0);
            write(cluster, 1);
            assertBaseTableIsComplete(cluster);
        }
    }

    private static boolean knowsNoPressure(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(
            () -> ((JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                       .getIndexByName(INDEX)).writes().knowsNoPressure());
    }
}
