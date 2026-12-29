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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.locator.InetAddressAndPort;

/**
 * The last pressure that each replica of a table has reported to this node for each token slice, in its answers to
 * writes. A replica reports a pressure over its mark, and at any pressure a slice that its index does not serve; so a
 * figure is forgotten once it is older than a time that the caller gives: no figure means no pressure, and an index
 * that serves the slice.
 * <p>
 * Times are in nanoseconds, of one clock of the caller. Thread-safe, without a lock.
 */
final class ReplicaPressures
{
    private final Map<InetAddressAndPort, Map<Range<Token>, Figure>> replicas = new ConcurrentHashMap<>();
    /** When the last figure came; only read once there is one. */
    private volatile long lastNanos;

    void add(InetAddressAndPort replica, Index.ReportedPressure pressure, long now, long ttl)
    {
        Map<Range<Token>, Figure> slices = replicas.computeIfAbsent(replica, key -> new ConcurrentHashMap<>());
        // the replicas and their slices change only when a node or its shards do: the old ones go when one is new
        if (slices.put(pressure.slice, new Figure(pressure, now)) == null)
        {
            for (Map<Range<Token>, Figure> known : replicas.values())
                known.values().removeIf(figure -> now - figure.nanos >= ttl);
            // can lose a figure that another thread adds meanwhile: the next answer of the replica brings it again
            replicas.values().removeIf(Map::isEmpty);
        }
        lastNanos = now;
    }

    /** @return the replicas and slices with a figure, however old */
    @VisibleForTesting
    int size()
    {
        int size = 0;
        for (Map<Range<Token>, Figure> slices : replicas.values())
            size += 1 + slices.size();
        return size;
    }

    /** @return whether every figure is too old, at the cost of one look for the writes of a table without pressure */
    boolean isEmpty(long now, long ttl)
    {
        return replicas.isEmpty() || now - lastNanos >= ttl;
    }

    /** @return the highest pressure that the replica reported for the token, in percent, 0 without a figure */
    int percent(InetAddressAndPort replica, Token token, long now, long ttl)
    {
        Map<Range<Token>, Figure> slices = replicas.get(replica);
        if (slices == null)
            return 0;
        int highest = 0;
        for (Map.Entry<Range<Token>, Figure> slice : slices.entrySet())
        {
            Figure figure = slice.getValue();
            if (now - figure.nanos < ttl && figure.percent > highest && slice.getKey().contains(token))
                highest = figure.percent;
        }
        return highest;
    }

    /** @return whether the replica asked lately to refuse the writes of the token for it alone */
    boolean refusesAlone(InetAddressAndPort replica, Token token, long now, long ttl)
    {
        Map<Range<Token>, Figure> slices = replicas.get(replica);
        if (slices == null)
            return false;
        for (Map.Entry<Range<Token>, Figure> slice : slices.entrySet())
        {
            Figure figure = slice.getValue();
            if (figure.refusesAlone && now - figure.nanos < ttl && slice.getKey().contains(token))
                return true;
        }
        return false;
    }

    /** @return whether the replica said lately that its index does not serve the slice of the token */
    boolean isHealing(InetAddressAndPort replica, Token token, long now, long ttl)
    {
        Map<Range<Token>, Figure> slices = replicas.get(replica);
        if (slices == null)
            return false;
        for (Map.Entry<Range<Token>, Figure> slice : slices.entrySet())
        {
            Figure figure = slice.getValue();
            if (!figure.servesReads && now - figure.nanos < ttl && slice.getKey().contains(token))
                return true;
        }
        return false;
    }

    private static final class Figure
    {
        final int percent;
        final boolean refusesAlone;
        final boolean servesReads;
        final long nanos;

        Figure(Index.ReportedPressure pressure, long nanos)
        {
            this.percent = pressure.percent;
            this.refusesAlone = pressure.refuseForThisReplica;
            this.servesReads = pressure.servesReads;
            this.nanos = nanos;
        }
    }
}
