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

/**
 * The pressure on a shard: the highest of four terms, each in percent of the load at which the queue is full.
 * <ul>
 * <li>{@link #drain}: the time one indexer thread needs to apply what the shard has queued, over a third of
 * {@code flush_wait_timeout};</li>
 * <li>{@link #node}: the time all the indexer threads need to apply what all the shards of the node have queued,
 * against the same third;</li>
 * <li>{@link #space}: the bytes that the table holds in the space of the write entries, over what it can hold now;</li>
 * <li>{@link #backlog}: 100 when the merge backlog of the shard is above 1.5 times the effective backlog limit, 0
 * otherwise.</li>
 * </ul>
 * The shard is {@link #isFull() full} at 100 on the first or the third term, on the second when it holds more than
 * the average of the node, or when its merge backlog makes it count as full. A shard that is full for its time takes
 * the live entries that find room until its oldest live write has waited as long as a flush waits, see
 * {@link ShardQueue#isOverCeiling}; one that is full for its merge backlog drops them.
 */
public final class Pressure
{
    public static final Pressure NONE = new Pressure(0, 0, 0, 0, false, false);

    public final int drain;
    public final int node;
    public final int space;
    public final int backlog;
    /** Whether the shard holds more than the average of the node in the second term. */
    public final boolean aboveAverage;
    /** Whether the merge backlog makes the shard count as full. */
    public final boolean backlogFull;

    Pressure(int drain, int node, int space, int backlog, boolean aboveAverage, boolean backlogFull)
    {
        this.drain = drain;
        this.node = node;
        this.space = space;
        this.backlog = backlog;
        this.aboveAverage = aboveAverage;
        this.backlogFull = backlogFull;
    }

    /** @return the pressure, in percent: it can pass 100 */
    public int percent()
    {
        return Math.max(Math.max(drain, node), Math.max(space, backlog));
    }

    /** @return whether the replay of the commit log and the builds wait for the shard */
    public boolean isFull()
    {
        return drain >= 100 || space >= 100 || (node >= 100 && aboveAverage) || backlogFull;
    }

    /**
     * @return a part over a whole in percent, at most {@link Integer#MAX_VALUE}; 0 for an empty part, and the most
     * for a part over an empty whole
     */
    static int percent(long part, long whole)
    {
        if (part <= 0)
            return 0;
        if (whole <= 0)
            return Integer.MAX_VALUE;
        double percent = 100.0 * part / whole;
        return percent >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) percent;
    }

    @Override
    public String toString()
    {
        return percent() + "% (drain " + drain + "%, node " + node + "%, space " + space + "%, backlog " + backlog +
               "%" + (isFull() ? ", full" : "") + ')';
    }
}
