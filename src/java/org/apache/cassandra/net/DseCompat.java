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
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.exceptions.InvalidRequestException;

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

    /** The highest {@link Operator} code Cassandra 3.0.14 defines ({@code LIKE}); DSE refuses anything above it at the dialect (A13 Q13.03). */
    public static final int MAX_PRE40_OPERATOR_CODE = Operator.LIKE.getValue();

    /**
     * Refuses, in DSE 6 compatibility mode, a read that only this software can serve: a DSE 6 replica cannot parse
     * it at the dialect (A13 Q13.03: operator codes above 14, row-filter expression kinds of 100 and above,
     * multi-range reads, disjunctions and the other DS-only read features). The refusal happens at the coordinator
     * before any replica is chosen, whichever replicas would have been selected: an application is not expected to
     * adopt new features during an upgrade, and a silent replica exclusion would hide the mistake (plan §5,
     * decision 2). No-op when the mode is off.
     *
     * @throws InvalidRequestException when the mode is on and the command uses a feature the dialect cannot carry
     */
    public static void checkReadCommand(ReadCommand command)
    {
        if (!enabled())
            return;
        String feature = unsupportedReadFeature(command);
        if (feature != null)
            throw new InvalidRequestException("DSE 6 compatibility mode: " + feature + " is not available while the upgrade from DSE 6 is in progress; "
                                              + "run the query once internode_compatibility_mode is NONE on every node");
    }

    /** The first DS-only read feature the command uses, or null when the dialect can carry it. */
    static String unsupportedReadFeature(ReadCommand command)
    {
        if (command instanceof MultiRangeReadCommand)
            return "a multi-range read";

        // A filter that needs reconciliation (every filtered read above CL ONE) is not refused: the flag is left out at
        // the dialect (ReadCommand.Serializer) and the DSE replica filters as it always did.
        RowFilter filter = command.rowFilter();
        if (filter.indexHints != null && !(filter.indexHints.included.isEmpty() && filter.indexHints.excluded.isEmpty()))
            return "an index hint";
        if (filter.root().isDisjunction() || !filter.root().children().isEmpty())
            return "a disjunction (OR) in the WHERE clause";
        for (RowFilter.Expression expression : filter.expressions())
        {
            if (expression instanceof RowFilter.GeoDistanceExpression)
                return "a geo-distance expression";
            if (expression.operator() != null && expression.operator().getValue() > MAX_PRE40_OPERATOR_CODE)
                return "the " + expression.operator() + " operator";
        }
        return null;
    }
}
