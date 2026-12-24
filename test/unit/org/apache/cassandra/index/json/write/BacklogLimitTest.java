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

import org.junit.Test;

import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.ShardStatistics;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assume.assumeTrue;

/**
 * The effective backlog limit: the formula, the floor, and the reference nodes of the table of the cost of the write
 * path, with its estimates: 25 maps per segment, 0.5 to 1 MiB of reader state per segment with 200 paths and 0.1 MiB
 * with 20, and outside the backlog 51 segments in a shard of 64 GiB and 25 in a small one with flushes of 2 MiB, 35 in
 * a shard of 64 GiB with flushes of 16 MiB.
 */
public class BacklogLimitTest
{
    private static final long MIB = 1L << 20;
    private static final long HEAP_31_GIB = 31L << 30;
    private static final long HEAP_4_GIB = 4L << 30;
    private static final long MANY_MAPS = 1_048_575;
    private static final long LINUX_MAPS = 65_530;
    private static final int MAX_BACKLOG = 100;

    @Test
    public void testBudgets()
    {
        assertThat(BacklogLimit.mapBudget(MANY_MAPS, 80)).isEqualTo(838_860);
        assertThat(BacklogLimit.readerStateBudget(HEAP_31_GIB)).isEqualTo(3968 * MIB);
        BacklogLimit none = limit(MANY_MAPS, HEAP_31_GIB);
        assertThat(none.limit()).isEqualTo(MAX_BACKLOG);
        // without segments a segment counts for 1 MiB of reader state
        assertThat(none.budgetSegments()).isEqualTo(3968);
        BacklogLimit capped = new BacklogLimit(30, BacklogLimit.mapBudget(MANY_MAPS, 80),
                                               BacklogLimit.readerStateBudget(HEAP_31_GIB));
        capped.add(shard(1, 0, 0), ShardRole.SERVING);
        assertThat(capped.limit()).isEqualTo(30);
    }

    /** The heap decides: 27 with 1 MiB per segment, 71 with 0.5 MiB. */
    @Test
    public void testThirtyShardsOfTwoHundredPaths()
    {
        assertThat(limitOf(MANY_MAPS, HEAP_31_GIB, 30, 51, MIB, 0, 0)).isEqualTo(27);
        assertThat(limitOf(MANY_MAPS, HEAP_31_GIB, 30, 51, MIB / 2, 0, 0)).isEqualTo(71);
    }

    /**
     * A generation build beside the same node: 17 at the start, with the large segments of the new shards still to
     * come, then 7, which does not fit; 21 and 15 with flushes of 16 MiB; 50 and 40 with 0.5 MiB per segment.
     */
    @Test
    public void testGenerationBuild()
    {
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 30, 51, MIB, 30, 13)).isEqualTo(17);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 30, 51, MIB, 30, 51)).isEqualTo(7);
        assertThat(limitOf(MANY_MAPS, HEAP_31_GIB, 30, 51, MIB, 30, 51)).isEqualTo(BacklogLimit.FLOOR);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 30, 35, MIB, 30, 13)).isEqualTo(21);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 30, 35, MIB, 30, 35)).isEqualTo(15);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 30, 51, MIB / 2, 30, 13)).isEqualTo(50);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 30, 51, MIB / 2, 30, 51)).isEqualTo(40);
    }

    /** The maps decide: 73. */
    @Test
    public void testManyShardsOfTwentyPaths()
    {
        assertThat(limitOf(MANY_MAPS, HEAP_31_GIB, 124, 51, MIB / 10, 0, 0)).isEqualTo(73);
    }

    /** The maps decide: 35, 32 with 33 small segments per shard. */
    @Test
    public void testManySmallTables()
    {
        assertThat(limitOf(MANY_MAPS, HEAP_31_GIB, 256, 25, MIB / 10, 0, 0)).isEqualTo(35);
        assertThat(limitOf(MANY_MAPS, HEAP_31_GIB, 256, 33, MIB / 10, 0, 0)).isEqualTo(32);
    }

    /** The default of Linux and a small heap: 35, from the maps. */
    @Test
    public void testSmallNode()
    {
        assertThat(limitOf(LINUX_MAPS, HEAP_4_GIB, 16, 25, MIB / 10, 0, 0)).isEqualTo(35);
    }

    /** The default of Linux with 30 large shards: does not fit, room for 25 shards; 11 with flushes of 16 MiB. */
    @Test
    public void testTooFewMaps()
    {
        assertThat(fitting(LINUX_MAPS, HEAP_31_GIB, 30, 51, MIB / 2, 0, 0)).isLessThan(BacklogLimit.FLOOR);
        assertThat(limitOf(LINUX_MAPS, HEAP_31_GIB, 30, 51, MIB / 2, 0, 0)).isEqualTo(BacklogLimit.FLOOR);
        assertThat(fitting(LINUX_MAPS, HEAP_31_GIB, 25, 51, MIB / 2, 0, 0)).isGreaterThanOrEqualTo(BacklogLimit.FLOOR);
        assertThat(fitting(LINUX_MAPS, HEAP_31_GIB, 26, 51, MIB / 2, 0, 0)).isLessThan(BacklogLimit.FLOOR);
        assertThat(limitOf(LINUX_MAPS, HEAP_31_GIB, 30, 35, MIB / 2, 0, 0)).isEqualTo(11);
    }

    /** Small shards of 200 paths: does not fit, room for 72 shards with 1 MiB per segment, 144 with 0.5 MiB. */
    @Test
    public void testSmallShardsOfTwoHundredPaths()
    {
        assertThat(limitOf(MANY_MAPS, HEAP_31_GIB, 256, 25, MIB, 0, 0)).isEqualTo(BacklogLimit.FLOOR);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 72, 25, MIB, 0, 0)).isGreaterThanOrEqualTo(BacklogLimit.FLOOR);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 73, 25, MIB, 0, 0)).isLessThan(BacklogLimit.FLOOR);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 144, 25, MIB / 2, 0, 0)).isGreaterThanOrEqualTo(BacklogLimit.FLOOR);
        assertThat(fitting(MANY_MAPS, HEAP_31_GIB, 145, 25, MIB / 2, 0, 0)).isLessThan(BacklogLimit.FLOOR);
    }

    /** Segments that no refresh has opened yet tell of no reader state: each counts for 1 MiB. */
    @Test
    public void testSegmentsWithoutReaderState()
    {
        BacklogLimit limit = limit(MANY_MAPS, HEAP_4_GIB);
        limit.add(shard(20, 0, 0), ShardRole.SERVING);
        assertThat(limit.budgetSegments()).isEqualTo(512);
    }

    /** The warning names each budget at fault, what it needs and has, and what to raise. */
    @Test
    public void testShortage()
    {
        assertThat(shortage(MANY_MAPS, HEAP_31_GIB, 30)).isNull();
        assertThat(shortage(LINUX_MAPS, HEAP_31_GIB, 30))
        .isEqualTo("30 open shards do not fit in maps: 60750 needed, 52424 available. " +
                   "Raise vm.max_map_count (now 65530), or drop an index");
        assertThat(shortage(MANY_MAPS, HEAP_4_GIB, 30))
        .isEqualTo("30 open shards do not fit in reader state: 1.187GiB needed, 512.000MiB available. " +
                   "Raise the heap (now 4.000GiB), or drop an index");
        assertThat(shortage(LINUX_MAPS, HEAP_4_GIB, 30))
        .contains("maps: 60750 needed").contains("reader state: 1.187GiB needed")
        .contains("vm.max_map_count (now 65530) and the heap (now 4.000GiB)");
    }

    private static String shortage(long maps, long heap, int shards)
    {
        BacklogLimit limit = limit(maps, heap);
        for (int i = 0; i < shards; i++)
            limit.add(shard(51, 0, MIB / 2), ShardRole.SERVING);
        return limit.shortage(maps, heap);
    }

    /** The backlog of a shard is in neither the segments outside it nor the weight. */
    @Test
    public void testBacklogDoesNotCount()
    {
        BacklogLimit limit = new BacklogLimit(Integer.MAX_VALUE, BacklogLimit.mapBudget(LINUX_MAPS, 80),
                                              BacklogLimit.readerStateBudget(HEAP_4_GIB));
        limit.add(shard(25 + 30, 30, MIB / 10), ShardRole.SERVING);
        limit.add(shard(25, 0, MIB / 10), ShardRole.SERVING);
        // 2,096 segments of maps, 50 outside the backlog, over 6
        assertThat(limit.limit()).isEqualTo(341);
    }

    private static int limitOf(long maps, long heap, int serving, int outside, long perSegment, int building,
                               int buildingOutside)
    {
        return node(maps, heap, serving, outside, perSegment, building, buildingOutside).limit();
    }

    private static long fitting(long maps, long heap, int serving, int outside, long perSegment, int building,
                                int buildingOutside)
    {
        return node(maps, heap, serving, outside, perSegment, building, buildingOutside).fittingLimit();
    }

    private static BacklogLimit node(long maps, long heap, int serving, int outside, long perSegment, int building,
                                     int buildingOutside)
    {
        BacklogLimit limit = new BacklogLimit(Integer.MAX_VALUE, BacklogLimit.mapBudget(maps, 80),
                                              BacklogLimit.readerStateBudget(heap));
        for (int i = 0; i < serving; i++)
            limit.add(shard(outside, 0, perSegment), ShardRole.SERVING);
        for (int i = 0; i < building; i++)
            limit.add(shard(buildingOutside, 0, perSegment), ShardRole.BUILDING);
        return limit;
    }

    /** The number is read whole: a file of /proc/sys gives nothing after the first read, however short. */
    @Test
    public void testReadMaxMapCount()
    {
        File file = new File("/proc/sys/vm/max_map_count");
        assumeTrue(file.exists());
        assertThat(BacklogLimit.readMaxMapCount()).isEqualTo(Long.parseLong(FileUtils.readLines(file).get(0)));
    }

    private static BacklogLimit limit(long maps, long heap)
    {
        return new BacklogLimit(MAX_BACKLOG, BacklogLimit.mapBudget(maps, 80), BacklogLimit.readerStateBudget(heap));
    }

    private static ShardStatistics shard(long segments, long backlog, long perSegment)
    {
        return new ShardStatistics.Builder().segments(segments).backlogSegments(backlog)
                                            .readerStateBytes(segments * perSegment).build();
    }
}
