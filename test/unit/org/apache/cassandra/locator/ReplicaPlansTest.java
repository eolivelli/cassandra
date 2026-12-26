/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.locator;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.mockito.Mockito;

import static org.apache.cassandra.db.ConsistencyLevel.ANY;
import static org.apache.cassandra.locator.Replica.fullReplica;
import static org.apache.cassandra.locator.ReplicaUtils.EP1;
import static org.apache.cassandra.locator.ReplicaUtils.EP2;
import static org.apache.cassandra.locator.ReplicaUtils.EP3;
import static org.apache.cassandra.locator.ReplicaUtils.EP4;
import static org.apache.cassandra.locator.ReplicaUtils.EP5;
import static org.apache.cassandra.locator.ReplicaUtils.EP6;
import static org.apache.cassandra.locator.ReplicaUtils.EP7;
import static org.apache.cassandra.locator.ReplicaUtils.R1;
import static org.apache.cassandra.locator.ReplicaUtils.assertEquals;
import static org.apache.cassandra.locator.ReplicaUtils.tk;
import static org.apache.cassandra.locator.ReplicaUtils.trans;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class ReplicaPlansTest
{
    private static final String DC1 = "datacenter1";
    private static final String KEYSPACE1 = "ks1";
    private static final String KEYSPACE2 = "ks2";

    private static final Map<InetAddressAndPort, String> ipToKeyspaceAffinityForReads = new HashMap<>();
    private static final Map<InetAddressAndPort, String> ipToKeyspaceAffinityForWrites = new HashMap<>();

    private IEndpointSnitch savedEndpointSnitch;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setup()
    {
        savedEndpointSnitch = DatabaseDescriptor.getEndpointSnitch();
    }

    @After
    public void cleanup()
    {
        DatabaseDescriptor.setEndpointSnitch(savedEndpointSnitch);
    }

    static class FilterByKeyspaceAffinitySnitch extends AbstractNetworkTopologySnitch
    {
        public String getRack(InetAddressAndPort endpoint)
        {
            byte[] address = endpoint.addressBytes;
            return "rack" + address[1];
        }

        public String getDatacenter(InetAddressAndPort endpoint)
        {
            return DC1;
        }

        public Predicate<Replica> filterByAffinityForReads(String keyspace)
        {
            return replica -> {
                // Filter replicas by keyspace affinity
                return ipToKeyspaceAffinityForReads.get(replica.endpoint()).equals(keyspace);
            };
        }

        public Predicate<InetAddressAndPort> filterByAffinityForWrites(String keyspace)
        {
            return replica -> {
                // Filter replicas by keyspace affinity
                return ipToKeyspaceAffinityForWrites.get(replica).equals(keyspace);
            };
        }
    }

    @Test
    @BMRule(name = "FailureDetector sees all nodes as live",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return true;")
    public void testFilterByAffinity() throws UnknownHostException
    {
        IEndpointSnitch filterByKeyspaceAffinitySnitch = new FilterByKeyspaceAffinitySnitch();
        DatabaseDescriptor.setEndpointSnitch(filterByKeyspaceAffinitySnitch);

        setupReplicas();

        Token token = new Murmur3Partitioner.LongToken(0);

        Keyspace keyspace1 = keyspaceWithSnitch(KEYSPACE1, filterByKeyspaceAffinitySnitch);
        ReplicaPlan.ForTokenRead plan1 = ReplicaPlans.forRead(keyspace1, token, null, ANY, NeverSpeculativeRetryPolicy.INSTANCE);
        assertEndpointsMatchKeyspaceAffinity(KEYSPACE1, plan1.contacts());

        Keyspace keyspace2 = keyspaceWithSnitch(KEYSPACE2, filterByKeyspaceAffinitySnitch);
        ReplicaPlan.ForTokenRead plan2 = ReplicaPlans.forRead(keyspace2, token, null, ANY, NeverSpeculativeRetryPolicy.INSTANCE);
        assertEndpointsMatchKeyspaceAffinity(KEYSPACE2, plan2.contacts());

        // 127.1.0.255 belongs to write affinity keyspace2
        EndpointsForToken natural = EndpointsForToken.of(token, full(InetAddressAndPort.getByName("127.1.0.255")));
        EndpointsForToken pending = EndpointsForToken.empty(token);

        ReplicaPlan.ForWrite writePlan1 =  ReplicaPlans.forWrite(keyspace1, ANY, natural, pending, Predicates.alwaysTrue(), ReplicaPlans.writeNormal);
        assertTrue(writePlan1.live().isEmpty());

        ReplicaPlan.ForWrite writePlan2 =  ReplicaPlans.forWrite(keyspace2, ANY, natural, pending, Predicates.alwaysTrue(), ReplicaPlans.writeNormal);
        assertTrue(writePlan2.live().size() == 1);

    }

    private void setupReplicas() throws UnknownHostException
    {
        TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadata();
        tokenMetadata.clearUnsafe();

        // List of replicas
        List<InetAddressAndPort> replicas = ImmutableList.of(
        InetAddressAndPort.getByName("127.1.0.255"), InetAddressAndPort.getByName("127.1.0.254"), InetAddressAndPort.getByName("127.1.0.253"),
        InetAddressAndPort.getByName("127.2.0.255"), InetAddressAndPort.getByName("127.2.0.254"), InetAddressAndPort.getByName("127.2.0.253"),
        InetAddressAndPort.getByName("127.3.0.255"), InetAddressAndPort.getByName("127.3.0.254"), InetAddressAndPort.getByName("127.3.0.253")
        );

        // Update token metadata and keyspace affinity for each replica
        for (int i = 0; i < replicas.size(); i++)
        {
            InetAddressAndPort ip = replicas.get(i);
            tokenMetadata.updateHostId(UUID.randomUUID(), ip);
            tokenMetadata.updateNormalToken(new Murmur3Partitioner.LongToken(i), ip);

            // Alternate keyspace affinity across replicas
            ipToKeyspaceAffinityForReads.put(ip, i % 2 == 0 ? KEYSPACE1 : KEYSPACE2);
            ipToKeyspaceAffinityForWrites.put(ip, i % 2 == 0 ? KEYSPACE2 : KEYSPACE1);
        }
    }

    private Keyspace keyspaceWithSnitch(String keyspaceName, IEndpointSnitch snitch)
    {
        // Create keyspace metadata
        KeyspaceParams keyspaceParams = KeyspaceParams.nts(DC1, 3);
        Tables keyspaceTables = Tables.of(SchemaLoader.standardCFMD(keyspaceName, "Bar").build());
        KeyspaceMetadata keyspaceMetadata = KeyspaceMetadata.create(keyspaceName, keyspaceParams, keyspaceTables);

        Keyspace keyspace = Keyspace.mockKS(keyspaceMetadata);

        // Associate keyspace to the given snitch
        keyspace.getReplicationStrategy().snitch = snitch;

        return keyspace;
    }

    private void assertEndpointsMatchKeyspaceAffinity(String keyspaceName, EndpointsForToken endpoints)
    {
        assertTrue(endpoints.stream()
                            .allMatch(replica -> ipToKeyspaceAffinityForReads.get(replica.endpoint()).equals(keyspaceName)));
    }

    static class Snitch extends AbstractNetworkTopologySnitch
    {
        final Set<InetAddressAndPort> dc1;

        Snitch(Set<InetAddressAndPort> dc1)
        {
            this.dc1 = dc1;
        }

        @Override
        public String getRack(InetAddressAndPort endpoint)
        {
            return dc1.contains(endpoint) ? "R1" : "R2";
        }

        @Override
        public String getDatacenter(InetAddressAndPort endpoint)
        {
            return dc1.contains(endpoint) ? "DC1" : "DC2";
        }
    }

    private static Keyspace ks(Set<InetAddressAndPort> dc1, Map<String, String> replication)
    {
        replication = ImmutableMap.<String, String>builder().putAll(replication).put("class", "NetworkTopologyStrategy").build();
        Keyspace keyspace = Keyspace.mockKS(KeyspaceMetadata.create("blah", KeyspaceParams.create(false, replication)));
        Snitch snitch = new Snitch(dc1);
        DatabaseDescriptor.setEndpointSnitch(snitch);
        keyspace.getReplicationStrategy().snitch = snitch;
        return keyspace;
    }

    private static Replica full(InetAddressAndPort ep)
    {
        return fullReplica(ep, R1);
    }


    @Test
    public void testRangeReadQuorum()
    {
        Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3"));
        EndpointsForRange candidates = EndpointsForRange.of(full(EP1), full(EP2), full(EP3));
        EndpointsForRange contacts = EndpointsForRange.of(full(EP1), full(EP2));

        ReplicaPlan.ForRangeRead plan = new ReplicaPlan.ForRangeRead(ks, ks.getReplicationStrategy(), ConsistencyLevel.QUORUM,
                                                                     ReplicaUtils.FULL_BOUNDS, candidates, contacts, 1);
        assertThat(plan.readQuorum()).isEqualTo(2);
        assertThat(plan.withContacts(candidates).readQuorum()).isEqualTo(2);

        ReplicaPlan.ForRangeRead degraded = new ReplicaPlan.ForRangeRead(ks, ks.getReplicationStrategy(), ConsistencyLevel.QUORUM,
                                                                         ReplicaUtils.FULL_BOUNDS, candidates, contacts, 1, 1);
        assertThat(degraded.readQuorum()).isEqualTo(1);
        assertThat(degraded.withContacts(candidates).readQuorum()).isEqualTo(1);
        assertThat(degraded.toString()).isEqualTo(plan + " with read quorum 1");
    }

    @Test
    public void testMaybeMergeWithIndexQueryPlan()
    {
        Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3, EP4), ImmutableMap.of("DC1", "3"));
        Index.QueryPlan indexQueryPlan = Mockito.mock(Index.QueryPlan.class, Mockito.CALLS_REAL_METHODS);

        ReplicaPlan.ForRangeRead left = rangeRead(ks, 0, 10, full(EP1), full(EP2));
        ReplicaPlan.ForRangeRead sameReplicas = rangeRead(ks, 10, 20, full(EP1), full(EP2));
        ReplicaPlan.ForRangeRead otherReplicas = rangeRead(ks, 10, 20, full(EP3), full(EP4));

        for (Index.QueryPlan plan : new Index.QueryPlan[]{ null, indexQueryPlan })
        {
            ReplicaPlan.ForRangeRead merged = ReplicaPlans.maybeMerge(ks, plan, ConsistencyLevel.QUORUM, left, sameReplicas);
            assertThat(merged.range()).isEqualTo(Range.makeRowRange(tk(0), tk(20)));
            assertThat(merged.vnodeCount()).isEqualTo(2);
            assertEquals(left.readCandidates(), merged.readCandidates());
            assertEquals(left.contacts(), merged.contacts());

            assertThat(ReplicaPlans.maybeMerge(ks, plan, ConsistencyLevel.QUORUM, left, otherReplicas)).isNull();
        }
    }

    /**
     * Ranges read by the same replicas in another order, or by enough common replicas, are merged only without stop
     * positions; the contacts are then the first common candidates.
     */
    @Test
    public void testMergeOfOtherCandidatesWithStopPositions()
    {
        Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3, EP4), ImmutableMap.of("DC1", "3"));
        ReplicaPlan.ForRangeRead left = rangeRead(ks, 0, 10, full(EP1), full(EP2), full(EP3));
        ReplicaPlan.ForRangeRead otherOrder = rangeRead(ks, 10, 20, full(EP2), full(EP1), full(EP3));
        ReplicaPlan.ForRangeRead commonQuorum = rangeRead(ks, 10, 20, full(EP1), full(EP3), full(EP4));
        ReplicaPlan.ForRangeRead fewer = rangeRead(ks, 10, 20, full(EP1), full(EP2));

        for (ReplicaPlan.ForRangeRead right : new ReplicaPlan.ForRangeRead[]{ otherOrder, commonQuorum, fewer })
        {
            for (Index.QueryPlan plan : new Index.QueryPlan[]{ null, indexPlan(UnaryOperator.identity()) })
            {
                ReplicaPlan.ForRangeRead merged = ReplicaPlans.maybeMerge(ks, plan, ConsistencyLevel.QUORUM,
                                                                          left, right);
                assertEquals(left.readCandidates().keep(right.readCandidates().endpoints()), merged.readCandidates());
                assertEquals(merged.readCandidates().subList(0, 2), merged.contacts());
            }
            assertThat(ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM, left, right)).isNull();
            assertThat(ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM, right, left)).isNull();
        }
    }

    @Test
    public void testMergeWithStopPositionsKeepsTheContactsAndTheQuorum()
    {
        Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3"));
        EndpointsForRange candidates = EndpointsForRange.of(full(EP1), full(EP2), full(EP3));
        EndpointsForRange one = EndpointsForRange.of(full(EP1));
        ReplicaPlan.ForRangeRead left = degraded(ks, 0, 10, candidates, one, 1);
        ReplicaPlan.ForRangeRead right = degraded(ks, 10, 20, candidates, one, 1);

        ReplicaPlan.ForRangeRead merged = ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM,
                                                                  left, right);
        assertThat(merged.range()).isEqualTo(Range.makeRowRange(tk(0), tk(20)));
        assertThat(merged.vnodeCount()).isEqualTo(2);
        assertThat(merged.readQuorum()).isEqualTo(1);
        assertEquals(candidates, merged.readCandidates());
        assertEquals(one, merged.contacts());

        // one candidate less, for the same contacts and quorum
        right = degraded(ks, 10, 20, candidates.subList(0, 2), one, 1);
        assertThat(ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM, left, right)).isNull();
        assertThat(ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM, right, left)).isNull();

        // another quorum, for the same candidates and contacts
        right = degraded(ks, 10, 20, candidates, one, 2);
        assertThat(ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM, left, right)).isNull();
    }

    /** One replica can lack the index of a range and another one that of the next, so each is retried alone. */
    @Test
    public void testNoMergeOfRangesThatAreRetried()
    {
        Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3"));
        ReplicaPlan.ForRangeRead left = rangeRead(ks, 0, 10, full(EP1), full(EP2), full(EP3));
        ReplicaPlan.ForRangeRead right = rangeRead(ks, 10, 20, full(EP1), full(EP2), full(EP3));
        Index.QueryPlan plan = stopPositionPlan();
        assertThat(ReplicaPlans.maybeMerge(ks, plan, ConsistencyLevel.QUORUM, left, right)).isNotNull();
        Mockito.when(plan.retriesPerRange()).thenReturn(true);
        assertThat(ReplicaPlans.maybeMerge(ks, plan, ConsistencyLevel.QUORUM, left, right)).isNull();
    }

    @Test
    public void testNoMergeOfOtherContactsWithStopPositions()
    {
        Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3"));
        EndpointsForRange candidates = EndpointsForRange.of(full(EP1), full(EP2), full(EP3));
        EndpointsForRange firstTwo = EndpointsForRange.of(full(EP1), full(EP2));
        EndpointsForRange otherTwo = EndpointsForRange.of(full(EP1), full(EP3));
        ReplicaPlan.ForRangeRead left = degraded(ks, 0, 10, candidates, firstTwo, 2);
        ReplicaPlan.ForRangeRead right = degraded(ks, 10, 20, candidates, otherTwo, 2);
        assertThat(ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM, left, right)).isNull();

        // the same endpoints, of which one is transient for one of the ranges
        left = rangeRead(ks, 0, 10, full(EP1), full(EP2));
        right = rangeRead(ks, 10, 20, full(EP1), Replica.transientReplica(EP2, R1));
        assertThat(ReplicaPlans.maybeMerge(ks, stopPositionPlan(), ConsistencyLevel.QUORUM, left, right)).isNull();
    }

    /**
     * The index gets the candidates that the snitch leaves, and the read uses those that it returns, in their order.
     */
    @Test
    @BMRule(name = "FailureDetector sees all nodes as live",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return true;")
    public void testIndexFiltersTheCandidatesOfARangeRead() throws UnknownHostException
    {
        IEndpointSnitch snitch = new FilterByKeyspaceAffinitySnitch();
        DatabaseDescriptor.setEndpointSnitch(snitch);
        setupReplicas();
        Keyspace ks = keyspaceWithSnitch(KEYSPACE1, snitch);
        AbstractBounds<PartitionPosition> range = Range.makeRowRange(tk(-10), tk(0));
        InetAddressAndPort first = InetAddressAndPort.getByName("127.1.0.255");
        InetAddressAndPort second = InetAddressAndPort.getByName("127.3.0.255");

        ReplicaPlan.ForRangeRead unfiltered = ReplicaPlans.forRangeRead(ks, null, ConsistencyLevel.ONE, range, 1);
        assertThat(unfiltered.readCandidates().endpointList()).containsExactly(first, second);

        List<EndpointsForRange> received = new ArrayList<>();
        ReplicaPlan.ForRangeRead plan = ReplicaPlans.forRangeRead(ks, indexPlan(e -> { received.add(e); return e; }),
                                                                  ConsistencyLevel.ONE, range, 1);
        assertThat(received).hasSize(1);
        assertEquals(unfiltered.readCandidates(), received.get(0));
        assertEquals(unfiltered.readCandidates(), plan.readCandidates());
        assertEquals(unfiltered.contacts(), plan.contacts());

        plan = ReplicaPlans.forRangeRead(ks, indexPlan(e -> EndpointsForRange.of(e.get(1), e.get(0))),
                                         ConsistencyLevel.ONE, range, 1);
        assertThat(plan.readCandidates().endpointList()).containsExactly(second, first);
        assertThat(plan.contacts().endpointList()).containsExactly(second);

        plan = ReplicaPlans.forRangeRead(ks, indexPlan(e -> e.subList(1, 2)), ConsistencyLevel.ONE, range, 1);
        assertThat(plan.readCandidates().endpointList()).containsExactly(second);
        assertThat(plan.contacts().endpointList()).containsExactly(second);
    }

    @Test
    @BMRule(name = "FailureDetector sees all nodes as live",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return true;")
    public void testUnavailableWhenTheIndexExcludesReplicas()
    {
        Keyspace ks = twoDatacenters();
        AbstractBounds<PartitionPosition> range = Range.makeRowRange(tk(-10), tk(1));

        Index.QueryPlan withoutTwo = indexPlan(e -> e.without(ImmutableSet.of(EP5, EP6)));
        ReplicaPlan.ForRangeRead plan = ReplicaPlans.forRangeRead(ks, withoutTwo, ConsistencyLevel.QUORUM, range, 1);
        assertThat(plan.contacts().endpoints()).containsExactlyInAnyOrder(EP1, EP2, EP3, EP4);

        // the level needs two replicas in each datacenter
        assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, withoutTwo, ConsistencyLevel.EACH_QUORUM, range, 1))
        .isInstanceOf(UnavailableException.class)
        .hasMessageStartingWith("Cannot achieve consistency level EACH_QUORUM in DC DC2: "
                                + "index json_idx excluded the replicas [")
        .hasMessageContaining(EP5.toString())
        .hasMessageContaining(EP6.toString())
        .hasMessageNotContaining(EP4.toString());

        Index.QueryPlan withoutThree = indexPlan(e -> e.without(ImmutableSet.of(EP1, EP2, EP3)));
        assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, withoutThree, ConsistencyLevel.QUORUM, range, 1))
        .isInstanceOfSatisfying(UnavailableException.class, e -> {
            assertThat(e.consistency).isEqualTo(ConsistencyLevel.QUORUM);
            assertThat(e.required).isEqualTo(4);
            assertThat(e.alive).isEqualTo(3);
        });
    }

    @Test
    @BMRule(name = "FailureDetector sees one node as live",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return $1.toString().contains(\"127.0.0.1:\");")
    public void testUnavailableWithoutExclusionByTheIndex()
    {
        Keyspace ks = twoDatacenters();
        AbstractBounds<PartitionPosition> range = Range.makeRowRange(tk(-10), tk(1));
        Index.QueryPlan plan = indexPlan(UnaryOperator.identity());
        assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, plan, ConsistencyLevel.QUORUM, range, 1))
        .isInstanceOf(UnavailableException.class)
        .hasMessage("Cannot achieve consistency level QUORUM");
    }

    @Test
    @BMRule(name = "FailureDetector sees all nodes as live",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return true;")
    public void testIndexCannotAddReplicas()
    {
        Keyspace ks = twoDatacenters();
        AbstractBounds<PartitionPosition> range = Range.makeRowRange(tk(-10), tk(1));
        Index.QueryPlan plan = indexPlan(e -> EndpointsForRange.of(full(EP7)));
        assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, plan, ConsistencyLevel.ONE, range, 1))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Index json_idx returned ")
        .hasMessageContaining(EP7.toString());

        Index.QueryPlan nullResult = indexPlan(e -> null);
        assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, nullResult, ConsistencyLevel.ONE, range, 1))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Index json_idx returned null for the candidates: ");
    }

    /**
     * The index is not named when the read has too few replicas without it.
     */
    @Test
    @BMRule(name = "FailureDetector sees all nodes as live but two of the second datacenter",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return !$1.toString().contains(\"127.0.0.5:\") && !$1.toString().contains(\"127.0.0.6:\");")
    public void testUnavailableWhateverTheIndexExcludes()
    {
        Keyspace ks = twoDatacenters();
        AbstractBounds<PartitionPosition> range = Range.makeRowRange(tk(-10), tk(1));
        Index.QueryPlan withoutOne = indexPlan(e -> e.without(ImmutableSet.of(EP1)));
        assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, withoutOne, ConsistencyLevel.EACH_QUORUM, range, 1))
        .isInstanceOf(UnavailableException.class)
        .hasMessage("Cannot achieve consistency level EACH_QUORUM in DC DC2");
    }

    @Test
    @BMRule(name = "FailureDetector sees all nodes as live",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return true;")
    public void testIndexExcludesReplicasOfTheLocalDatacenter()
    {
        Keyspace ks = twoDatacenters();
        AbstractBounds<PartitionPosition> range = Range.makeRowRange(tk(-10), tk(1));
        String localDc = DatabaseDescriptor.getLocalDataCenter();
        DatabaseDescriptor.setLocalDataCenter("DC1");
        try
        {
            Index.QueryPlan withoutOne = indexPlan(e -> e.without(ImmutableSet.of(EP1)));
            ReplicaPlan.ForRangeRead plan = ReplicaPlans.forRangeRead(ks, withoutOne, ConsistencyLevel.LOCAL_QUORUM,
                                                                      range, 1);
            assertThat(plan.contacts().endpointList()).containsExactly(EP2, EP3);
            plan = ReplicaPlans.forRangeRead(ks, withoutOne, ConsistencyLevel.LOCAL_ONE, range, 1);
            assertThat(plan.contacts().endpointList()).containsExactly(EP2);

            Index.QueryPlan withoutTwo = indexPlan(e -> e.without(ImmutableSet.of(EP1, EP2)));
            plan = ReplicaPlans.forRangeRead(ks, withoutTwo, ConsistencyLevel.LOCAL_ONE, range, 1);
            assertThat(plan.contacts().endpointList()).containsExactly(EP3);
            assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, withoutTwo, ConsistencyLevel.LOCAL_QUORUM, range, 1))
            .isInstanceOf(UnavailableException.class)
            .hasMessageStartingWith("Cannot achieve consistency level LOCAL_QUORUM: "
                                    + "index json_idx excluded the replicas [");
        }
        finally
        {
            DatabaseDescriptor.setLocalDataCenter(localDc);
        }
    }

    @Test
    @BMRule(name = "FailureDetector sees all nodes as down",
    targetClass = "FailureDetector",
    targetMethod = "isAlive",
    action = "return false;")
    public void testIndexReceivesNoCandidate()
    {
        Keyspace ks = twoDatacenters();
        AbstractBounds<PartitionPosition> range = Range.makeRowRange(tk(-10), tk(1));
        List<EndpointsForRange> received = new ArrayList<>();
        Index.QueryPlan plan = indexPlan(e -> { received.add(e); return e; });
        assertThatThrownBy(() -> ReplicaPlans.forRangeRead(ks, plan, ConsistencyLevel.ONE, range, 1))
        .isInstanceOf(UnavailableException.class)
        .hasMessage("Cannot achieve consistency level ONE");
        assertThat(received).hasSize(1);
        assertThat(received.get(0).isEmpty()).isTrue();
    }

    /**
     * Two datacenters of three nodes, which replicate every range.
     */
    private static Keyspace twoDatacenters()
    {
        Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3", "DC2", "3"));
        TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadata();
        tokenMetadata.clearUnsafe();
        List<InetAddressAndPort> endpoints = ImmutableList.of(EP1, EP2, EP3, EP4, EP5, EP6);
        for (int i = 0; i < endpoints.size(); i++)
        {
            tokenMetadata.updateHostId(UUID.randomUUID(), endpoints.get(i));
            tokenMetadata.updateNormalToken(tk(i + 1), endpoints.get(i));
        }
        return ks;
    }

    /**
     * The plan of a queryable index named json_idx that filters the replicas with the given function.
     */
    private static Index.QueryPlan indexPlan(UnaryOperator<EndpointsForRange> filter)
    {
        Index index = Mockito.mock(Index.class);
        Mockito.when(index.isQueryable(Mockito.any())).thenReturn(true);
        Mockito.when(index.getIndexMetadata()).thenReturn(IndexMetadata.fromSchemaMetadata("json_idx",
                                                                                          IndexMetadata.Kind.CUSTOM,
                                                                                          Collections.emptyMap()));
        Index.QueryPlan plan = Mockito.mock(Index.QueryPlan.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(ImmutableSet.of(index)).when(plan).getIndexes();
        Mockito.doAnswer(call -> filter.apply(call.getArgument(3)))
               .when(plan).filterReplicas(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        return plan;
    }

    private static Index.QueryPlan stopPositionPlan()
    {
        Index.QueryPlan plan = indexPlan(UnaryOperator.identity());
        Mockito.doReturn(true).when(plan).usesStopPositions();
        return plan;
    }

    private static ReplicaPlan.ForRangeRead degraded(Keyspace ks,
                                                     long left,
                                                     long right,
                                                     EndpointsForRange candidates,
                                                     EndpointsForRange contacts,
                                                     int readQuorum)
    {
        return new ReplicaPlan.ForRangeRead(ks, ks.getReplicationStrategy(), ConsistencyLevel.QUORUM,
                                            Range.makeRowRange(tk(left), tk(right)), candidates, contacts,
                                            1, readQuorum);
    }

    private static ReplicaPlan.ForRangeRead rangeRead(Keyspace ks, long left, long right, Replica... replicas)
    {
        EndpointsForRange endpoints = EndpointsForRange.of(replicas);
        return new ReplicaPlan.ForRangeRead(ks, ks.getReplicationStrategy(), ConsistencyLevel.QUORUM,
                                            Range.makeRowRange(tk(left), tk(right)), endpoints, endpoints, 1);
    }

    @Test
    public void testWriteEachQuorum()
    {
        final Token token = tk(1L);
        {
            // all full natural
            Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3", "DC2", "3"));
            EndpointsForToken natural = EndpointsForToken.of(token, full(EP1), full(EP2), full(EP3), full(EP4), full(EP5), full(EP6));
            EndpointsForToken pending = EndpointsForToken.empty(token);
                ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.EACH_QUORUM, natural, pending, Predicates.alwaysTrue(), ReplicaPlans.writeNormal);
            assertEquals(natural, plan.liveAndDown);
            assertEquals(natural, plan.live);
            assertEquals(natural, plan.contacts());
        }
        {
            // all natural and up, one transient in each DC
            Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3", "DC2", "3"));
            EndpointsForToken natural = EndpointsForToken.of(token, full(EP1), full(EP2), trans(EP3), full(EP4), full(EP5), trans(EP6));
            EndpointsForToken pending = EndpointsForToken.empty(token);
                ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.EACH_QUORUM, natural, pending, Predicates.alwaysTrue(), ReplicaPlans.writeNormal);
            assertEquals(natural, plan.liveAndDown);
            assertEquals(natural, plan.live);
            EndpointsForToken expectContacts = EndpointsForToken.of(token, full(EP1), full(EP2), full(EP4), full(EP5));
            assertEquals(expectContacts, plan.contacts());
        }
    }
}
