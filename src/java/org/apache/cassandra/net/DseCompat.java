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

import org.apache.cassandra.config.DatabaseDescriptor;

/**
 * The facts about DataStax Enterprise 6's internode protocol that the DSE 6 compatibility mode relies
 * on, in one place. Each constant names the collection answer (docs/dse-to-cc5/collect/answers) or the
 * packet capture it was taken from.
 * <p>
 * DSE talks to a non-DSE peer in the pre-4.0 dialect of Cassandra 3.0.14, messaging version 11: the
 * 3-message handshake without framing or CRC, and 3.0-layout messages. Its own first handshake message
 * announces a DSE version instead: {@code 0xFF} in the byte where a 3.x peer puts its version and DSE's
 * "relative" version (4 = 6.8.1+, 5 = 6.9.0–6.9.6, 6 = 6.9.7+) in the top byte (A12 Q12.01, captures
 * {@code test/data/dse-compat/handshake}). A 4-byte second message of 256 or more is such a relative
 * version shifted left by 8 (A01.05, A19).
 */
public final class DseCompat
{
    /** The messaging version DSE uses with non-DSE peers, and the only one this software speaks with DSE. */
    public static final int DSE_DIALECT = MessagingService.VERSION_3014;

    /** The value DSE puts in the "requested version" byte of its first handshake message (A12 Q12.01). */
    public static final int DSE_VERSION_BYTE = 255;

    /**
     * The lowest DSE relative messaging version: 4 for 6.8.1+, 5 for 6.9.0–6.9.6, 6 for 6.9.7+ (A01.05). Any non-zero
     * value of the 8-bit field is accepted, so future DSE releases are recognised too; there is no upper bound to check.
     */
    public static final int DSE_RELATIVE_MIN = 1;

    /** A 4-byte second handshake message of at least this value is a DSE messaging version ({@code relative << 8}). */
    public static final int DSE_HANDSHAKE_MIN = 256;

    /** The lowest pre-4.0 version a peer may request; older versions are refused (Cassandra 3.0.0). */
    public static final int OLDEST_PRE40_VERSION = MessagingService.VERSION_30;

    /**
     * The gossip {@code NET_VERSION} value published in DSE_6 mode: DSE parses it as Cassandra 4.0 (A19 Q19.04, design §4).
     * Used by the gossip stage (stage 8) together with {@link #messagingVersionFromGossip(int)}.
     */
    public static final int NET_VERSION_PUBLISHED = MessagingService.VERSION_40;

    private DseCompat()
    {
    }

    /** True while the node accepts DSE 6 peers: the guard of every pre-4.0 code path. */
    public static boolean enabled()
    {
        return DatabaseDescriptor.isDse6CompatibilityMode();
    }

    /** True for the first handshake message DSE sends to a peer whose version it does not know yet (A12 Q12.01). */
    public static boolean isDseFlaggedInitiate(int requestedVersion, int minVersion, int maxVersion)
    {
        return requestedVersion == DSE_VERSION_BYTE && minVersion == 0 && maxVersion >= DSE_RELATIVE_MIN;
    }

    /**
     * True for a plain pre-4.0 first handshake message: a requested version up to 4.0 and no accepted range. DSE sends
     * one at 12 once it has stored {@code OSS_40} for us (from our gossip {@code NET_VERSION}, A19 Q19.03/Q19.04,
     * design §2 and §4); a 4.0-style message always carries a maximum of 12 or more, so there is no ambiguity.
     */
    public static boolean isPre40Initiate(int requestedVersion, int minVersion, int maxVersion)
    {
        return requestedVersion <= MessagingService.VERSION_40 && minVersion == 0 && maxVersion == 0;
    }

    /** Maps the 4-byte second handshake message of a DSE peer to the dialect we will actually use with it. */
    public static int dialectFor(int peerHandshakeVersion)
    {
        return peerHandshakeVersion >= DSE_HANDSHAKE_MIN ? DSE_DIALECT : peerHandshakeVersion;
    }

    /**
     * Maps a gossip {@code NET_VERSION} value of a DSE peer (256 or more) to the dialect; other values are returned as they
     * are. Used by the gossip stage (stage 8).
     */
    public static int messagingVersionFromGossip(int netVersion)
    {
        return dialectFor(netVersion);
    }

    /**
     * True when a payload serializer must use the pre-4.0 layout: a messaging version below 4.0 in DSE 6 compatibility
     * mode. With the mode off such a version keeps the layout it had before the mode existed, byte for byte: messaging
     * version 10 is still used then (the DSE to CC migration path of {@code DataLimits}), and the serializers that
     * asserted version 4.0 keep asserting it.
     */
    public static boolean isPre40Layout(int version)
    {
        return version < MessagingService.VERSION_40 && enabled();
    }

    /**
     * Refuses the pre-4.0 message codec when the mode is off: outside DSE 6 compatibility mode no peer speaks it. An
     * {@link AssertionError} whether or not assertions are enabled, as for the pre-4.0 address layout (the handshake
     * stage): without the mode the message header has no pre-4.0 layout to fall back to.
     *
     * @throws AssertionError when the mode is off
     */
    public static void checkPre40Layout(int version)
    {
        if (!enabled())
            throw new AssertionError("pre-4.0 serialization version " + version);
    }

    /** The {@code compatstatus} refusal reason of a request whose verb does not exist in the pre-4.0 dialect. */
    public static String refusedVerb(Verb verb)
    {
        return "verb " + verb + " to a DSE 6 peer";
    }
}
