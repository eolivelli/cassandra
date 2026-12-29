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
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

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
    private DecoratedKey key;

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
        create(3);
    }

    private Keyspace create(int replicationFactor) throws Throwable
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', " +
                                         "'replication_factor': " + replicationFactor + '}');
        String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        executeFormattedQuery("CREATE CUSTOM INDEX ON " + keyspace + '.' + table + " (doc) USING 'JsonIndex'");
        ColumnFamilyStore store = Keyspace.open(keyspace).getColumnFamilyStore(table);
        index = (JsonIndex) store.indexManager.listIndexes().iterator().next();
        key = store.metadata().partitioner.decorateKey(Int32Type.instance.decompose(1));
        return store.keyspace;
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

    /** The index of the replica does not serve this slice, and serves the others. */
    private void reportHealing(InetAddressAndPort replica, int percent, boolean refuse, Range<Token> slice)
    {
        index.onReplicaPressure(replica, new Index.ReportedPressure(slice, percent, refuse, false));
    }

    private Range<Token> sliceOfTheKey()
    {
        long token = key.getToken().getLongValue();
        return new Range<>(new LongToken(token - 10), new LongToken(token + 10));
    }

    private void admit()
    {
        index.writes().admitWrite(key);
    }

    private void assertRefused()
    {
        assertThatThrownBy(this::admit).isInstanceOf(OverloadedException.class)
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
            admit();
        }
    }

    @Test
    public void testDownAndAnotherOverTheMark()
    {
        setAlive(replicas[0], false);
        report(replicas[1], MARK - 1, false);
        admit();
        report(replicas[1], MARK, false);
        assertRefused();
    }

    @Test
    public void testDownThenUpAgain()
    {
        report(replicas[1], MARK, false);
        admit();
        setAlive(replicas[0], false);
        assertRefused();
        setAlive(replicas[0], true);
        admit();
        setAlive(replicas[0], false);
        assertRefused();
    }

    /** What a replica asked for before it went down does not count. */
    @Test
    public void testDownWithLittleRoom()
    {
        report(replicas[0], 80, true);
        assertThatThrownBy(this::admit).isInstanceOf(OverloadedException.class)
                                       .hasMessageContaining("has little room left");
        setAlive(replicas[0], false);
        admit();
    }

    /**
     * Replicas that are to build the slice of the key again count for nothing alone while they are under the mark, and
     * by their pressure over it: they build only once it falls.
     */
    @Test
    public void testHealingAlone()
    {
        report(replicas[2], MARK - 1, false);
        reportHealing(replicas[0], 100, false, sliceOfTheKey());
        admit();
        reportHealing(replicas[0], 0, false, sliceOfTheKey());
        reportHealing(replicas[1], MARK - 1, false, sliceOfTheKey());
        admit();
        reportHealing(replicas[1], MARK, false, sliceOfTheKey());
        assertRefused();
        reportHealing(replicas[0], 100, false, sliceOfTheKey());
        assertRefused();
        for (int healed = 0; healed < 2; healed++)
            reportHealing(replicas[healed], 0, false, sliceOfTheKey());
        admit();
    }

    @Test
    public void testOnlyReplicaHealing() throws Throwable
    {
        InetAddressAndPort only = create(1).getReplicationStrategy().getNaturalReplicasForToken(key.getToken()).get(0)
                                           .endpoint();
        reportHealing(only, MARK - 1, false, sliceOfTheKey());
        admit();
        reportHealing(only, MARK, false, sliceOfTheKey());
        assertRefused();
    }

    @Test
    public void testHealingAndAnotherOverTheMark()
    {
        reportHealing(replicas[0], 0, false, sliceOfTheKey());
        report(replicas[1], MARK - 1, false);
        admit();
        report(replicas[1], MARK, false);
        assertRefused();
    }

    @Test
    public void testHealingThenServedAgain()
    {
        report(replicas[1], MARK, false);
        reportHealing(replicas[0], 0, false, sliceOfTheKey());
        assertRefused();
        index.onReplicaPressure(replicas[0], new Index.ReportedPressure(sliceOfTheKey(), 0, false));
        admit();
    }

    /** It is listened to until it has room, as one that serves the slice. */
    @Test
    public void testHealingWithLittleRoom()
    {
        report(replicas[0], 80, true);
        assertThatThrownBy(this::admit).isInstanceOf(OverloadedException.class)
                                       .hasMessageContaining("has little room left");
        reportHealing(replicas[0], 80, true, sliceOfTheKey());
        assertThatThrownBy(this::admit).isInstanceOf(OverloadedException.class)
                                       .hasMessageContaining("has little room left");
        report(replicas[0], 80, false);
        reportHealing(replicas[0], 80, false, sliceOfTheKey());
        admit();
    }

    @Test
    public void testHealingOfAnotherSlice()
    {
        long token = key.getToken().getLongValue();
        reportHealing(replicas[0], 0, false, new Range<>(new LongToken(token), new LongToken(token + 10)));
        report(replicas[1], MARK, false);
        admit();
    }
}
