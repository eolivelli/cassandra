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

package org.apache.cassandra.index.json.read;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The tokens of a table that this node replicates now, as it knows the ring: a node that leaves has its own until it
 * has left, and one that joins has none before it has joined. They are computed again when the ring or the replication
 * of the keyspace has changed, by the first search that needs them; the other searches of the table wait for it.
 */
final class ReplicatedTokens
{
    @Nullable
    private AbstractReplicationStrategy strategy;
    private long ringVersion;
    @Nullable
    private TokenIntervals tokens;

    synchronized TokenIntervals get(Keyspace keyspace)
    {
        AbstractReplicationStrategy current = keyspace.getReplicationStrategy();
        TokenMetadata ring = current.getTokenMetadata();
        if (tokens == null || strategy != current || ringVersion != ring.getRingVersion())
        {
            // the version of the copy, as the ring can change meanwhile
            TokenMetadata copy = ring.cloneOnlyTokenMap();
            List<TokenIntervals.Interval> intervals = new ArrayList<>();
            for (Replica replica : current.getAddressReplicas(copy, FBUtilities.getBroadcastAddressAndPort()))
            {
                if (!replica.isFull())
                    continue;
                for (TokenIntervals part : ReadRanges.sliceParts(replica.range()))
                    intervals.addAll(part.intervals());
            }
            tokens = TokenIntervals.of(intervals);
            strategy = current;
            ringVersion = copy.getRingVersion();
        }
        return tokens;
    }
}
