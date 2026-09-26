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

package org.apache.cassandra.net;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;

/**
 * The peers this node has identified as DataStax Enterprise 6 nodes, in DSE 6 compatibility mode. At messaging version
 * 11 a DSE node and an HCD 1.2 node forced to that version use the same message layouts, but not the same gossip:
 * DSE numbers its application states differently from ordinal 15 on (collection answer A14 Q14.01), while the 4.0
 * line exchanges its own ordinals, as at 4.0 and later. Gossip states are translated to and from DSE's ordinals only
 * for the peers recorded here; any other peer at a pre-4.0 version keeps this software's ordinals.
 * <p>
 * A peer is recorded as a DSE node on any of this evidence, which no other kind of peer produces:
 * <ol>
 *   <li>its first handshake message is one only DSE sends: DSE-flagged ({@code 0xFF} and its relative version,
 *       {@link DseCompat#isDseFlaggedInitiate}), or pre-4.0-shaped and requesting version 12, which DSE sends once it
 *       has read this node's gossiped {@code NET_VERSION} (A19 Q19.03, Q19.04), while a 3.x or HCD 1.2 node never
 *       requests more than 11 in that shape;</li>
 *   <li>it answers our 4.0-style first handshake message with a DSE messaging version (256 or more, A19 Q19.01);</li>
 *   <li>gossip carries a DSE {@code NET_VERSION} (256 or more) for it, whichever node relayed the state:
 *       {@code NET_VERSION} has ordinal 11 in DSE and here, so it is read correctly before the relaying peer's
 *       dialect is known. This is how a DSE node first heard of through another node is identified before any
 *       direct handshake with it. The value is looked at when the storage service applies it (for a member of the
 *       ring whose state is not dead, and when the node restarts) and, for any endpoint this node stores a state
 *       of, whenever a gossip message is exchanged with it at a pre-4.0 version;</li>
 *   <li>a gossip message it sends at a pre-4.0 version carries its own state with a DSE {@code NET_VERSION}: that
 *       state is read before the rest of the message is translated.</li>
 * </ol>
 * A gossiped {@code NET_VERSION} is authoritative both ways: one below 256 (11 from HCD 1.2 at the dialect, 12 or
 * more from this software and the 4.0 line) clears the record. A handshake cannot clear it: a DSE node that stored 11
 * for this node reconnects with a plain pre-4.0 first message at 11, which looks exactly like HCD 1.2's, so the record
 * survives reconnects. It is forgotten when the gossiper removes or evicts the endpoint, and it is not persisted: after
 * a restart a DSE peer is identified again by the handshake (this node does not know its version and sends the
 * 4.0-style first message, which DSE answers with its own version) or by the first gossip message carrying its state.
 * The record of peers at a pre-4.0 version that {@code DsePeersRecord} persists for the startup checks does not tell
 * a DSE node from HCD 1.2 at the dialect, so it does not seed this one.
 * <p>
 * Failure mode: a DSE peer not identified yet is treated like HCD 1.2, with this software's ordinals. That takes a DSE
 * node that reconnected with a plain first message at 11 or less, of which this node stores no {@code NET_VERSION},
 * that it has not connected to with the 4.0-style handshake, and a gossip message that does not carry the node's own
 * state: in practice the first exchange after this node restarted (it then stores an empty state for every saved peer),
 * when the DSE node still has 11 stored for it. Then the states this node sends it at ordinals 15 and above are
 * misread, and DSE drops the message when its port states are not numbers (A14 Q14.02); of the states it receives,
 * those of DSE nodes are left out whole, recognised by the numbers DSE has where this software never has one (see
 * {@code DseGossipStates.receivedFrom}), and asked for again later. It lasts until the first gossip exchange that
 * carries the node's own state, which identifies it: at the latest the answer to this node's request for the state of
 * a node whose state it does not have.
 */
public final class DsePeers
{
    private static final Logger logger = LoggerFactory.getLogger(DsePeers.class);

    /** The identified DSE peers, with the evidence that identified them first. */
    private static final ConcurrentMap<InetAddressAndPort, String> IDENTIFIED = new ConcurrentHashMap<>();

    private DsePeers()
    {
    }

    /**
     * Records {@code peer} as a DSE 6 node, on the evidence {@code evidence} describes; nothing happens outside DSE 6
     * compatibility mode or when the peer is identified already.
     */
    public static void identify(InetAddressAndPort peer, String evidence)
    {
        if (!DseCompat.enabled())
            return;
        if (IDENTIFIED.putIfAbsent(peer, evidence) == null)
            logger.info("Identified {} as a DSE 6 node ({}): gossip with it uses DSE's application-state ordinals", peer, evidence);
    }

    /** Clears the record of {@code peer}: gossip says it is not a DSE node. Nothing happens when it was not recorded. */
    private static void notDse(InetAddressAndPort peer, String evidence)
    {
        String previous = IDENTIFIED.remove(peer);
        if (previous != null)
            logger.info("{} is not a DSE 6 node ({}; it was identified by {}): gossip with it uses this software's application-state ordinals",
                        peer, evidence, previous);
    }

    /** Forgets {@code peer}: the gossiper removed or evicted it. */
    public static void forget(InetAddressAndPort peer)
    {
        if (!DseCompat.enabled())
            return;
        if (IDENTIFIED.remove(peer) != null)
            logger.debug("Forgot the DSE 6 identification of {}", peer);
    }

    /** True when {@code peer} was identified as a DSE 6 node, in DSE 6 compatibility mode. */
    public static boolean isDse(InetAddressAndPort peer)
    {
        return DseCompat.enabled() && IDENTIFIED.containsKey(peer);
    }

    /**
     * Records what a gossiped {@code NET_VERSION} of {@code endpoint} says about it (see the class comment): a DSE node
     * for a value of 256 or more, not one for a smaller value; a value that is not a number says nothing. Nothing
     * happens outside DSE 6 compatibility mode.
     */
    public static void fromGossipedNetVersion(InetAddressAndPort endpoint, String netVersion)
    {
        if (!DseCompat.enabled())
            return;
        int version;
        try
        {
            version = Integer.parseInt(netVersion);
        }
        catch (NumberFormatException e)
        {
            return;
        }
        fromGossipedNetVersion(endpoint, version);
    }

    /** As {@link #fromGossipedNetVersion(InetAddressAndPort, String)}, for a value already parsed. */
    public static void fromGossipedNetVersion(InetAddressAndPort endpoint, int version)
    {
        if (!DseCompat.enabled())
            return;
        if (version >= DseCompat.DSE_HANDSHAKE_MIN)
            identify(endpoint, "gossiped NET_VERSION " + version);
        else
            notDse(endpoint, "gossiped NET_VERSION " + version);
    }

    /**
     * Records the sender of a pre-4.0 first handshake message, named {@code peer} by the third message, as a DSE node
     * when only DSE sends such a first message: DSE-flagged, or requesting the version this node gossips as its
     * {@code NET_VERSION} in DSE 6 compatibility mode, 12 (see the class comment).
     */
    static void fromPre40Initiate(InetAddressAndPort peer, int requestedVersion)
    {
        if (requestedVersion == DseCompat.DSE_VERSION_BYTE)
            identify(peer, "DSE-flagged first handshake message");
        else if (requestedVersion == DseCompat.NET_VERSION_PUBLISHED)
            identify(peer, "pre-4.0 first handshake message requesting version " + requestedVersion);
    }

    /**
     * Records {@code peer} as a DSE node when the 4-byte reply to our 4.0-style first handshake message carries a DSE
     * messaging version (256 or more): a 3.x or HCD 1.2 node answers 10 or 11.
     */
    static void fromPre40Reply(InetAddressAndPort peer, int peerVersion)
    {
        if (peerVersion >= DseCompat.DSE_HANDSHAKE_MIN)
            identify(peer, "handshake reply with the DSE messaging version " + peerVersion);
    }

    /**
     * True when the gossip state of a node says it left the ring: decommissioned ({@code LEFT}) or removed
     * ({@code REMOVED_TOKEN}). Such a node stays in gossip for days, and a DSE node gone that way is no longer a DSE
     * peer. A node that is only down, hibernating (being replaced) or whose removal is still streaming
     * ({@code REMOVING_TOKEN}) still is one. The one definition used by {@code nodetool compatstatus} and by the
     * operational guards of the upgrade ({@code DseUpgradeGuards}); a null state has not left.
     */
    public static boolean hasLeftTheRing(EndpointState state)
    {
        String status = Gossiper.getGossipStatus(state);
        return VersionedValue.STATUS_LEFT.equals(status) || VersionedValue.REMOVED_TOKEN.equals(status);
    }

    /**
     * DSE's own messaging version (256 or more) that the gossip state of a node carries as its {@code NET_VERSION}, or -1
     * when the state is null or carries none, a smaller value or one that is not a number. The test of "gossips a DSE
     * version" used by {@code nodetool compatstatus} and by the DSE peers the operational guards name; the refusal of a
     * joining node counts the dialect too ({@code DseUpgradeGuards.refuseJoinWithDsePeersInGossip}).
     */
    public static int gossipedDseVersion(EndpointState state)
    {
        VersionedValue netVersion = state == null ? null : state.getApplicationState(ApplicationState.NET_VERSION);
        if (netVersion == null)
            return -1;
        try
        {
            int version = Integer.parseInt(netVersion.value);
            return version >= DseCompat.DSE_HANDSHAKE_MIN ? version : -1;
        }
        catch (NumberFormatException e)
        {
            return -1;
        }
    }

    /** The identified peers with the evidence that identified each, in DSE 6 compatibility mode; empty otherwise. */
    public static Map<InetAddressAndPort, String> snapshot()
    {
        return DseCompat.enabled() ? Map.copyOf(IDENTIFIED) : Map.of();
    }

    @VisibleForTesting
    public static void reset()
    {
        IDENTIFIED.clear();
    }
}
