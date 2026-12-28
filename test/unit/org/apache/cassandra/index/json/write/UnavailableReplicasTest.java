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

package org.apache.cassandra.index.json.write;

import java.util.UUID;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The admission on a coordinator that is no replica of the key, with three other nodes that are, some of them down.
 */
public class UnavailableReplicasTest extends CQLTester
{
    private static final int MARK = 60;

    private final InetAddressAndPort[] replicas = new InetAddressAndPort[3];
    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private DurationSpec.LongMillisecondsBound ttl;
    private JsonIndex index;
    private PartitionUpdate update;

    @Before
    public void createReplicas() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        ttl = DatabaseDescriptor.getRawConfig().json_index.admission_pressure_ttl;
        DatabaseDescriptor.getRawConfig().json_index.admission_pressure_ttl =
            new DurationSpec.LongMillisecondsBound("1h");
        for (int i = 0; i < replicas.length; i++)
        {
            replicas[i] = InetAddressAndPort.getByName("127.0.0." + (i + 2));
            Gossiper.instance.initializeNodeUnsafe(replicas[i], UUID.randomUUID(), 1);
            StorageService.instance.getTokenMetadata().updateNormalToken(new LongToken(i), replicas[i]);
            setAlive(replicas[i], true);
        }
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                         "{'class': 'SimpleStrategy', 'replication_factor': 3}");
        String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        executeFormattedQuery("CREATE CUSTOM INDEX ON " + keyspace + '.' + table + " (doc) USING 'JsonIndex'");
        ColumnFamilyStore store = Keyspace.open(keyspace).getColumnFamilyStore(table);
        index = (JsonIndex) store.indexManager.listIndexes().iterator().next();
        update = PartitionUpdate.simpleBuilder(store.metadata(), 1).build();
    }

    @After
    public void removeReplicas()
    {
        for (InetAddressAndPort replica : replicas)
            StorageService.instance.getTokenMetadata().removeEndpoint(replica);
        Gossiper.instance.clearUnsafe();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        DatabaseDescriptor.getRawConfig().json_index.admission_pressure_ttl = ttl;
    }

    private static void setAlive(InetAddressAndPort replica, boolean isAlive)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(replica);
        Gossiper.runInGossipStageBlocking(() -> {
            if (isAlive)
                Gossiper.instance.realMarkAlive(replica, state);
            else
                Gossiper.instance.markDead(replica, state);
        });
    }

    private void report(InetAddressAndPort replica, int percent, boolean refuse)
    {
        LongToken minimum = new LongToken(Long.MIN_VALUE);
        index.onReplicaPressure(replica, new Index.ReportedPressure(new Range<>(minimum, minimum), percent, refuse));
    }

    private void validate()
    {
        index.writes().validate(update, ClientState.forInternalCalls(),
                                Clock.Global.nanoTime() + MINUTES.toNanos(1));
    }

    private void assertRefused()
    {
        assertThatThrownBy(this::validate).isInstanceOf(OverloadedException.class)
                                          .hasMessageContaining("has failed or is down on more than half");
    }

    /** With any number of them down the writes go on, also when the last figures of those are over the mark. */
    @Test
    public void testDownAlone()
    {
        report(replicas[2], MARK - 1, false);
        for (int down = 0; down < 2; down++)
        {
            report(replicas[down], 100, false);
            setAlive(replicas[down], false);
            validate();
        }
    }

    @Test
    public void testDownAndAnotherOverTheMark()
    {
        setAlive(replicas[0], false);
        report(replicas[1], MARK - 1, false);
        validate();
        report(replicas[1], MARK, false);
        assertRefused();
    }

    @Test
    public void testDownThenUpAgain()
    {
        report(replicas[1], MARK, false);
        validate();
        setAlive(replicas[0], false);
        assertRefused();
        setAlive(replicas[0], true);
        validate();
        setAlive(replicas[0], false);
        assertRefused();
    }

    /** What a replica asked for before it went down does not count. */
    @Test
    public void testDownWithLittleRoom()
    {
        report(replicas[0], 80, true);
        assertThatThrownBy(this::validate).isInstanceOf(OverloadedException.class)
                                          .hasMessageContaining("has little room left");
        setAlive(replicas[0], false);
        validate();
    }
}
