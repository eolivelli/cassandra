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

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.ShardStatistics;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The effective backlog limit of a node: one merge backlog, in segments, for all its shards, as merge threads and disks
 * are shared and all the shards can fall behind together. It is the smaller of {@code max_merge_backlog_segments} and
 * the largest value for which the node stays inside two budgets when every serving shard stands at 3 times the limit
 * and every shard that does not serve yet at the limit:
 * <pre>
 * (budget in segments - segments that do not count in the backlog) / (3 * serving shards + shards not serving yet)
 * </pre>
 * rounded down, and never below {@link #FLOOR}. The budgets count every segment:
 * <ul>
 * <li>the maps: {@code max_mapped_files_percent} of {@code vm.max_map_count}, at {@link #MAPS_PER_SEGMENT} per
 * segment;</li>
 * <li>the reader state: an eighth of the heap, at the average reader state per segment of the open shards, or
 * {@link #UNKNOWN_READER_STATE_PER_SEGMENT} while they tell of none.</li>
 * </ul>
 * Accumulates the shards of the node, then gives the limit. Not thread-safe.
 */
final class BacklogLimit
{
    private static final Logger logger = LoggerFactory.getLogger(BacklogLimit.class);

    /** The least effective limit: a margin over the lag of the merges of the lowest tiers. */
    static final int FLOOR = 10;
    /** The maps that a segment takes, about. */
    static final int MAPS_PER_SEGMENT = 25;
    /** The reader state of a segment while no segment is open for reading. */
    static final long UNKNOWN_READER_STATE_PER_SEGMENT = 1L << 20;
    /** The value of {@code vm.max_map_count} when it cannot be read: the default of Linux. */
    static final long DEFAULT_MAX_MAP_COUNT = 65530;

    private final int maxBacklogSegments;
    private final long mapBudget;
    private final long readerStateBudget;
    private long segments;
    private long segmentsOutsideBacklog;
    private long readerStateBytes;
    private int serving;
    private int notServing;

    /**
     * @param maxBacklogSegments {@code max_merge_backlog_segments}
     * @param mapBudget the maps that the segments of the shards can take
     * @param readerStateBudget the heap that the reader state of the shards can take
     */
    BacklogLimit(int maxBacklogSegments, long mapBudget, long readerStateBudget)
    {
        this.maxBacklogSegments = maxBacklogSegments;
        this.mapBudget = mapBudget;
        this.readerStateBudget = readerStateBudget;
    }

    /**
     * @return the budget of the maps of the node: {@code percent} of {@code vm.max_map_count}
     */
    static long mapBudget(long maxMapCount, int percent)
    {
        return (long) (maxMapCount * (percent / 100.0));
    }

    /**
     * @return the budget of the reader state of the node: an eighth of the heap
     */
    static long readerStateBudget(long heapBytes)
    {
        return heapBytes / 8;
    }

    /**
     * The startup check of the node reads the same file, but gives no access to the value.
     *
     * @return {@code vm.max_map_count}, or {@link #DEFAULT_MAX_MAP_COUNT} where it cannot be read
     */
    static long readMaxMapCount()
    {
        Path path = File.getPath("/proc/sys/vm/max_map_count");
        // one read must take the whole number: the files of /proc/sys give nothing after the first read
        try (BufferedReader reader = Files.newBufferedReader(path))
        {
            return Long.parseLong(reader.readLine());
        }
        catch (IOException | NumberFormatException | SecurityException e)
        {
            logger.info("vm.max_map_count could not be read from {}, the JSON indexes take it as {}: {}",
                        path, DEFAULT_MAX_MAP_COUNT, e.toString());
            return DEFAULT_MAX_MAP_COUNT;
        }
    }

    /**
     * Counts an open shard.
     */
    void add(ShardStatistics statistics, ShardRole role)
    {
        segments += statistics.segments();
        segmentsOutsideBacklog += Math.max(0, statistics.segments() - statistics.backlogSegments());
        readerStateBytes += statistics.readerStateBytes();
        if (role == ShardRole.SERVING)
            serving++;
        else
            notServing++;
    }

    /**
     * @return the budget of the node in segments: the smaller of the two
     */
    long budgetSegments()
    {
        return Math.min(mapBudget / MAPS_PER_SEGMENT, readerStateBudget / readerStatePerSegment());
    }

    private long readerStatePerSegment()
    {
        // segments that no refresh has opened yet tell of no reader state
        return segments == 0 || readerStateBytes == 0 ? UNKNOWN_READER_STATE_PER_SEGMENT
                                                      : Math.max(1, readerStateBytes / segments);
    }

    private int weight()
    {
        return 3 * serving + notServing;
    }

    /**
     * @return the limit before the floor: below {@link #FLOOR}, the shards do not fit in the budgets at the floor
     */
    long fittingLimit()
    {
        int weight = weight();
        if (weight == 0)
            return maxBacklogSegments;
        long room = budgetSegments() - segmentsOutsideBacklog;
        return Math.min(maxBacklogSegments, Math.max(0, room) / weight);
    }

    /**
     * @param maxMapCount the {@code vm.max_map_count} of the node
     * @param heapBytes the heap of the node
     * @return which budgets the open shards do not fit in with a limit of {@link #FLOOR}, null when they fit in both
     */
    @Nullable
    String shortage(long maxMapCount, long heapBytes)
    {
        long needed = segmentsOutsideBacklog + (long) FLOOR * weight();
        if (weight() == 0 || needed <= budgetSegments())
            return null;
        List<String> budgets = new ArrayList<>(2);
        List<String> remedies = new ArrayList<>(2);
        if (needed > mapBudget / MAPS_PER_SEGMENT)
        {
            budgets.add("maps: " + needed * MAPS_PER_SEGMENT + " needed, " + mapBudget + " available");
            remedies.add("vm.max_map_count (now " + maxMapCount + ')');
        }
        if (needed > readerStateBudget / readerStatePerSegment())
        {
            budgets.add("reader state: " + FBUtilities.prettyPrintMemory(needed * readerStatePerSegment()) +
                        " needed, " + FBUtilities.prettyPrintMemory(readerStateBudget) + " available");
            remedies.add("the heap (now " + FBUtilities.prettyPrintMemory(heapBytes) + ')');
        }
        return serving + notServing + " open shards do not fit in " + String.join("; ", budgets) + ". Raise " +
               String.join(" and ", remedies) + ", or drop an index";
    }

    /**
     * @return the effective backlog limit, in segments
     */
    int limit()
    {
        return (int) Math.max(FLOOR, fittingLimit());
    }
}
