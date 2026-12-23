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

package org.apache.cassandra.test.microbench.index.json;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.dht.Murmur3Partitioner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class BenchmarkClusterTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    /** Whatever a node does to its files, also to those that it writes again in place, the image it started from stays. */
    @Test
    public void testImageSurvivesTheNode() throws Exception
    {
        Path image = folder.getRoot().toPath().resolve("image");
        Path table = Files.createDirectories(image.resolve("keyspace/table"));
        for (String component : List.of("cc-1-big-Data.db", "cc-1-big-Filter.db", "cc-1-big-Statistics.db", "cc-1-big-TOC.txt"))
            Files.writeString(table.resolve(component), "old");
        Map<String, Object> files = DataSet.files(image);
        assertEquals(4, files.size());

        Path node = folder.getRoot().toPath().resolve("node/data");
        for (int run = 0; run < 2; run++)
        {
            BenchmarkCluster.copy(image, node);
            Path copy = node.resolve("keyspace/table");
            for (String component : List.of("cc-1-big-Filter.db", "cc-1-big-Statistics.db", "cc-1-big-TOC.txt"))
            {
                assertEquals("old", Files.readString(copy.resolve(component)));
                Files.writeString(copy.resolve(component), "written again");
            }
            Files.delete(copy.resolve("cc-1-big-Data.db"));
            Files.writeString(copy.resolve("cc-2-big-Data.db"), "more");
            BenchmarkCluster.delete(node);
            assertFalse(Files.exists(node));
            assertEquals(files, DataSet.files(image));
        }
        BenchmarkCluster.delete(node);

        Files.writeString(table.resolve("cc-1-big-Data.db"), "changed");
        assertNotEquals(files, DataSet.files(image));
    }

    @Test
    public void testTokensShareTheRing()
    {
        TreeSet<Long> tokens = new TreeSet<>();
        for (int node = 0; node < 3; node++)
        {
            for (String token : BenchmarkCluster.tokens(node, 3, 16).split(","))
                assertTrue(tokens.add(Long.parseLong(token)));
        }
        assertEquals(48, tokens.size());
        assertEquals(Long.MAX_VALUE, (long) tokens.last());
        double range = Math.pow(2, 64) / 48;
        Long previous = null;
        for (long token : tokens)
        {
            if (previous != null)
                assertEquals(range, (double) token - previous, range / 1000);
            previous = token;
        }
    }

    @Test
    public void testExpectedRowsOfRangeReads()
    {
        long rows = 1000;
        long[] highest = BenchmarkTable.highestTokens(rows);
        for (long token : new long[]{ Long.MIN_VALUE, 0, Long.MAX_VALUE, highest[10], highest[99] })
        {
            int matches = 0;
            for (long row = 0; row < rows; row++)
            {
                ByteBuffer key = ByteBuffer.wrap(("id-" + row).getBytes(StandardCharsets.US_ASCII));
                if ((Long) Murmur3Partitioner.instance.getToken(key).getTokenValue() > token)
                    matches++;
            }
            assertEquals(Math.min(100, matches), BenchmarkTable.matchesAbove(token, highest));
        }
    }

    @Test
    public void testMemtableOfConfiguration()
    {
        Map<String, Object> memtables = Map.of("skiplist", Map.of("class_name", "SkipListMemtable"),
                                               "trie", Map.of("class_name", "TrieMemtable"),
                                               "default", Map.of("inherits", "skiplist"));
        Map<String, Object> yaml = Map.of("memtable", Map.of("configurations", memtables));
        assertEquals("SkipListMemtable", BenchmarkCluster.memtable(yaml, "default"));
        assertEquals("TrieMemtable", BenchmarkCluster.memtable(yaml, "trie"));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkCluster.memtable(yaml, "other"));
    }

    @Test
    public void testCpuTimeOfTheMachine()
    {
        // user nice system idle iowait irq softirq steal guest guest_nice
        assertEquals(TimeUnit.MILLISECONDS.toNanos(10 * (100 + 20 + 30 + 8)),
                     ProcessUsage.machineCpuNanos("cpu  100 20 30 4000 500 6 7 8 50 10"));
    }

    @Test
    public void testHandicapIsARuleAndAClass() throws Exception
    {
        Path directory = folder.newFolder().toPath();
        Handicap handicap = Handicap.ofEachWrite(7, directory);
        assertTrue(Files.readString(directory.resolve("handicap.btm")).contains("DO work(7000L)"));
        assertTrue(Files.exists(directory.resolve(BusyWait.class.getName().replace('.', '/') + ".class")));
        assertEquals(directory.toString(), handicap.classPath());
        assertTrue(handicap.jvmOptions(), handicap.jvmOptions().endsWith("=script:" + directory.resolve("handicap.btm")));
        assertEquals("", Handicap.NONE.jvmOptions());
    }

    @Test
    public void testCpuLists()
    {
        assertEquals(1, BenchmarkEnvironment.count("3"));
        assertEquals(7, BenchmarkEnvironment.count("0-3,8,10-11"));
    }
}
