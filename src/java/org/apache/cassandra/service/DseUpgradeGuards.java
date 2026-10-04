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

package org.apache.cassandra.service;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The operational guards of the in-place upgrade from DataStax Enterprise 6 (design: stage 9 of
 * {@code docs/dse-to-cc5/plan/stages.md}).
 * <p>
 * While the upgrade is in progress, the cluster topology and the on-disk formats must not change: bootstrap,
 * replace, decommission, removenode (also forced), assassinate, move, rebuild, repair, upgradesstables,
 * recompress_sstables, refresh, sstable import and resetlocalschema are refused, and so is a change of
 * {@code paxos_variant} to anything but {@code v1} in {@code DSE_6} mode (to a v2 variant in {@code NONE} mode).
 * The schema is frozen too: DDL is refused in {@code DSE_6} mode unless
 * {@code -Dcassandra.internode_compatibility_mode.allow_ddl=true} (DDL run on a DSE node never reaches this
 * software, A15; DDL run here would not be understood by DSE); a statement that would change nothing runs.
 * Every refusal is counted in
 * {@link DseCompatRefusals} and shown by {@code nodetool compatstatus}; a status line with the DSE peers and the
 * counters is logged every {@link #STATUS_LOG_INTERVAL_MINUTES} minutes, together with a new check of the DSE access
 * controls ({@link Dse6AccessControlCheck#recheck()}).
 * <p>
 * The upgrade is in progress, as the plan words it, "in {@code DSE_6} mode, or while any peer is stored at 11": with
 * {@code NONE}, a node that gossips with upgraded nodes learns DSE's own {@code NET_VERSION} (256 or more, A04) of
 * the DSE nodes still in the cluster, which counts the same way. A cluster that never ran DSE never holds such a
 * value, so there every guard is inert. A new node is also checked against the gossip states of its shadow round
 * ({@link #refuseJoinWithDsePeersInGossip}), before any version is recorded.
 */
public final class DseUpgradeGuards
{
    private static final Logger logger = LoggerFactory.getLogger(DseUpgradeGuards.class);

    public static final long STATUS_LOG_INTERVAL_MINUTES = 10;

    /** The reason under which refused schema changes are counted. */
    public static final String SCHEMA_CHANGE = "schema change";

    /** The error text of a refused schema change (decision 3 of the plan review: refuse, do not warn). */
    public static final String SCHEMA_FROZEN = "schema changes are frozen during the DSE 6 upgrade; run them after the flag is dropped";

    /** The error text of a repair message to or from a peer speaking the pre-4.0 dialect. */
    public static final String REPAIR_WITH_DSE_PEER = "repair is refused during the DSE 6 upgrade: repair messages cannot be exchanged " +
                                                      "with a peer speaking the pre-4.0 dialect (DSE 6); run repair after the flag is dropped";

    private static final String DSE6_REMEDY = "finish the upgrade of every node and drop the mode first";
    private static final String NONE_REMEDY = "finish upgrading (or remove) the DSE 6 nodes first";

    private static final AtomicBoolean STATUS_LOG_STARTED = new AtomicBoolean();

    /** The periodic check of the DSE access controls; replaced by tests. */
    @VisibleForTesting
    static volatile Runnable accessControlRecheck = Dse6AccessControlCheck::recheck;

    private DseUpgradeGuards()
    {
    }

    /**
     * True while the upgrade is in progress from this node's point of view: the DSE 6 compatibility mode is on, or a
     * peer is recorded at the pre-4.0 dialect (with {@code NONE}: a DSE node gossiped by an upgraded peer).
     */
    public static boolean upgradeInProgress()
    {
        return DseCompat.enabled() || !pre40Peers().isEmpty();
    }

    /**
     * The peers recorded at a pre-4.0 messaging version, sorted: the raw values of the messaging version map, with
     * DSE's own gossip values (256 or more) mapped to the dialect.
     */
    public static Set<InetAddressAndPort> pre40Peers()
    {
        Set<InetAddressAndPort> peers = new TreeSet<>();
        // with NONE in a process whose messaging never started (a tool, an embedded use) there is nothing to read, and
        // reading would create the messaging service
        if (!DseCompat.enabled() && !MessagingService.isInstantiated())
            return peers;
        for (Map.Entry<InetAddressAndPort, Integer> e : MessagingService.instance().versions.snapshot().entrySet())
            if (DseCompat.messagingVersionFromGossip(e.getValue()) < MessagingService.VERSION_40)
                peers.add(e.getKey());
        return peers;
    }

    /**
     * The DSE 6 peers this node knows of: those recorded at a pre-4.0 messaging version now, and in {@code DSE_6} mode
     * those on record from earlier (a DSE peer that is down is only on record), and, unless they left the ring
     * ({@link DsePeers#hasLeftTheRing}), those {@link DsePeers} identified as DSE nodes (by a handshake or a gossiped DSE
     * {@code NET_VERSION}, possibly before their version is recorded) and those whose gossip state carries a DSE
     * {@code NET_VERSION} ({@link DsePeers#gossipedDseVersion}; the storage service does not record the version of a node
     * that is not a ring member or is hibernating, being replaced): every DSE peer {@code nodetool compatstatus} lists.
     * Sorted.
     */
    public static Set<InetAddressAndPort> knownDsePeers()
    {
        Set<InetAddressAndPort> peers = pre40Peers();
        if (DseCompat.enabled())
        {
            peers.addAll(DsePeersRecord.peers());
            // defensive: the gossiper forgets the identification when it excises a node that left (Gossiper.removeEndpoint)
            for (InetAddressAndPort peer : DsePeers.snapshot().keySet())
                if (!DsePeers.hasLeftTheRing(Gossiper.instance.getEndpointStateForEndpoint(peer)))
                    peers.add(peer);
            InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
            for (Map.Entry<InetAddressAndPort, EndpointState> e : Gossiper.instance.endpointStateMap.entrySet())
                if (!e.getKey().equals(self) && !DsePeers.hasLeftTheRing(e.getValue()) && DsePeers.gossipedDseVersion(e.getValue()) >= 0)
                    peers.add(e.getKey());
        }
        return peers;
    }

    /**
     * Refuses an operation requested through JMX or nodetool while the upgrade is in progress.
     *
     * @param operation the operation as the operator names it ({@code decommission}, {@code repair}, ...); also the
     *                  reason the refusal is counted under
     * @throws UnsupportedOperationException while the upgrade is in progress
     */
    public static void refuseWhileUpgrading(String operation)
    {
        if (!upgradeInProgress())
            return;
        DseCompatRefusals.refused(operation);
        throw new UnsupportedOperationException(refusalMessage(operation));
    }

    /**
     * Refuses an operation of the node's own start (bootstrap, replace) while the upgrade is in progress. Not
     * counted: the node exits.
     *
     * @throws ConfigurationException while the upgrade is in progress; the daemon reports it and exits
     */
    public static void refuseAtStartupWhileUpgrading(String operation) throws ConfigurationException
    {
        if (!upgradeInProgress())
            return;
        throw new ConfigurationException(refusalMessage(operation), false);
    }

    /**
     * Refuses a new or replacement node whose shadow round of gossip shows DSE nodes, whatever this node's mode: it
     * cannot join a cluster that is being upgraded from DSE 6. A no-op for a cluster that never ran DSE. A DSE node
     * that left the ring does not count ({@link DsePeers#hasLeftTheRing}); one whose removal is still streaming does.
     * <p>
     * The rule is the plan's "while any peer is stored at 11", on the gossiped {@code NET_VERSION}: any value that maps
     * to a pre-4.0 messaging version counts ({@link DseCompat#messagingVersionFromGossip}), DSE's own (256 or more) and
     * the dialect itself (11 or less), which a new node cannot speak either. It is deliberately wider than
     * {@link DsePeers#gossipedDseVersion}, which tells a DSE node from HCD 1.2 at the dialect for the gossip ordinals and
     * the listing: in a cluster upgraded from DSE only DSE nodes gossip such values, and the HCD 1.2 stand-in of the
     * test harness, which gossips 11, is refused like one.
     * <p>
     * In practice this refuses a node without the mode: a new or replacing node in {@code DSE_6} mode is refused
     * earlier, before its shadow round ({@link #refuseAtStartupWhileUpgrading}). The remedy of the message is the one
     * for a node without the mode.
     *
     * @param states the endpoint states of the shadow round
     * @throws ConfigurationException when a DSE node is in {@code states}
     */
    public static void refuseJoinWithDsePeersInGossip(Map<InetAddressAndPort, EndpointState> states, String operation) throws ConfigurationException
    {
        Set<InetAddressAndPort> dsePeers = new TreeSet<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> e : states.entrySet())
        {
            VersionedValue netVersion = e.getValue().getApplicationState(ApplicationState.NET_VERSION);
            if (netVersion == null || DsePeers.hasLeftTheRing(e.getValue()))
                continue;
            try
            {
                if (DseCompat.messagingVersionFromGossip(Integer.parseInt(netVersion.value)) < MessagingService.VERSION_40)
                    dsePeers.add(e.getKey());
            }
            catch (NumberFormatException ignored)
            {
                // not a version this check can interpret; the gossip code reports it
            }
        }
        if (dsePeers.isEmpty())
            return;
        throw new ConfigurationException(operation + " is refused while the DSE 6 upgrade is in progress (DSE 6 nodes in gossip: " + dsePeers +
                                         "); " + NONE_REMEDY, false);
    }

    /** The error text of a refused operation, as the runbook quotes it. */
    public static String refusalMessage(String operation)
    {
        Set<InetAddressAndPort> peers = knownDsePeers();
        StringBuilder message = new StringBuilder(operation).append(" is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: ");
        if (DseCompat.enabled())
        {
            message.append("DSE_6");
            if (!peers.isEmpty())
                message.append(", DSE 6 peers: ").append(peers);
        }
        else
        {
            message.append("NONE, but DSE 6 peers are in the cluster: ").append(peers);
        }
        return message.append("); ").append(DseCompat.enabled() ? DSE6_REMEDY : NONE_REMEDY).toString();
    }

    /**
     * True while the schema is frozen: in {@code DSE_6} mode, unless {@code cassandra.internode_compatibility_mode.allow_ddl}
     * is set.
     */
    public static boolean schemaChangesFrozen()
    {
        return DseCompat.enabled() && !CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL.getBoolean();
    }

    /**
     * The schema freeze: refuses a schema change while {@link #schemaChangesFrozen()}. {@code AlterSchemaStatement} calls
     * it only for a statement that would change the schema: one that changes nothing ({@code CREATE ... IF NOT EXISTS}
     * of an existing object, {@code DROP ... IF EXISTS} of a missing one), as applications issue at their start, runs as
     * without the freeze.
     *
     * @throws InvalidRequestException while the schema is frozen
     */
    public static void checkSchemaChangeAllowed() throws InvalidRequestException
    {
        if (schemaChangesFrozen())
            refuseSchemaChange();
    }

    /**
     * Refuses a schema change, counted under {@link #SCHEMA_CHANGE}: called by {@code AlterSchemaStatement} for a
     * statement that would change the schema, once it has found the schema frozen ({@link #schemaChangesFrozen()}).
     *
     * @throws InvalidRequestException always
     */
    public static void refuseSchemaChange() throws InvalidRequestException
    {
        DseCompatRefusals.refused(SCHEMA_CHANGE);
        throw new InvalidRequestException(SCHEMA_FROZEN + " (or start the node with -D" +
                                          CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL.getKey() + "=true)");
    }

    /** The status line logged periodically: the DSE peers known (live or on record) and the refusals so far, from one snapshot of the counters. */
    public static String statusLine()
    {
        Set<InetAddressAndPort> peers = knownDsePeers();
        Map<String, Long> refusals = DseCompatRefusals.snapshot();
        long total = 0;
        for (long count : refusals.values())
            total += count;
        StringBuilder line = new StringBuilder("DSE 6 upgrade in progress (internode_compatibility_mode: DSE_6): ");
        if (peers.isEmpty())
            line.append("no peer speaks the pre-4.0 dialect any more and none is on record; once every node runs this software, drop the mode " +
                        "and delete the upgrade marker");
        else
            line.append(peers.size()).append(" peer(s) speaking the pre-4.0 dialect or on record as DSE 6 peers: ").append(peers);
        line.append("; requests refused so far: ").append(total);
        if (total > 0)
            line.append(' ').append(refusals);
        return line.toString();
    }

    /**
     * Starts the periodic tasks, once at server start in {@code DSE_6} mode (a no-op otherwise): the status line, and a
     * new check of the DSE access controls, which a DSE node can still change after this node started. The check reads
     * {@code system_auth} across the cluster and may block: it runs on the optional tasks executor, not on the shared
     * scheduled tasks one.
     */
    public static void startStatusLog()
    {
        if (!DseCompat.enabled() || !STATUS_LOG_STARTED.compareAndSet(false, true))
            return;
        ScheduledExecutors.scheduledTasks.scheduleWithFixedDelay(DseUpgradeGuards::logStatus,
                                                                 STATUS_LOG_INTERVAL_MINUTES, STATUS_LOG_INTERVAL_MINUTES, TimeUnit.MINUTES);
        ScheduledExecutors.optionalTasks.scheduleWithFixedDelay(DseUpgradeGuards::recheckAccessControls,
                                                                STATUS_LOG_INTERVAL_MINUTES, STATUS_LOG_INTERVAL_MINUTES, TimeUnit.MINUTES);
        logger.info("The DSE 6 upgrade status will be logged every {} minutes", STATUS_LOG_INTERVAL_MINUTES);
    }

    /** One status line; a failure is logged and never cancels the next runs. */
    @VisibleForTesting
    static void logStatus()
    {
        try
        {
            logger.warn(statusLine());
        }
        catch (RuntimeException e)
        {
            logger.error("Unable to compute the DSE 6 upgrade status", e);
        }
    }

    /** One periodic check of the DSE access controls; a failure is logged and never cancels the next runs. */
    @VisibleForTesting
    static void recheckAccessControls()
    {
        try
        {
            accessControlRecheck.run();
        }
        catch (RuntimeException e)
        {
            logger.error("Unable to check the DSE access controls again", e);
        }
    }

    @VisibleForTesting
    static boolean statusLogStarted()
    {
        return STATUS_LOG_STARTED.get();
    }
}
