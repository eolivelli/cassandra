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

package org.apache.cassandra.distributed.test.dsecompat;

import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node started with {@code internode_compatibility_mode: DSE_6} on a fresh directory writes what a
 * DSE 6 node can read: trie sstables of version {@code bb} with numeric generations.
 */
public class Dse6ModeSmokeTest extends TestBaseImpl
{
    @Test
    public void freshNodeWritesBbSstablesWithNumericGenerations() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.set("internode_compatibility_mode", "DSE_6")
                                                             .set("storage_compatibility_mode", "HCD_1")
                                                             .set("uuid_sstable_identifiers_enabled", true)) // forced off by the mode
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (id int PRIMARY KEY, v text)"));
            for (int i = 0; i < 10; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (id, v) VALUES (?, ?)"), ConsistencyLevel.ONE, i, "v" + i);
            cluster.get(1).flush(KEYSPACE);

            List<String> dataFiles = cluster.get(1).callOnInstance(() -> {
                List<String> files = new java.util.ArrayList<>();
                for (Object dir : org.apache.cassandra.config.DatabaseDescriptor.getAllDataFileLocations())
                {
                    File ks = new File(dir.toString(), org.apache.cassandra.distributed.test.TestBaseImpl.KEYSPACE);
                    File[] tables = ks.listFiles();
                    if (tables == null)
                        continue;
                    for (File table : tables)
                        for (String f : table.list())
                            if (f.endsWith("-Data.db"))
                                files.add(f);
                }
                return files;
            });
            assertThat(dataFiles).isNotEmpty();
            // one sstable per data directory of the instance: trie version bb, numeric generations
            assertThat(dataFiles).allMatch(f -> f.matches("bb-[0-9]+-bti-Data\\.db"), "trie version bb, numeric generation: " + dataFiles);

            NodeToolResult status = cluster.get(1).nodetoolResult("compatstatus");
            status.asserts().success();
            String out = status.getStdout();
            assertThat(out).contains("Internode compatibility mode : DSE_6");
            assertThat(out).contains("Storage compatibility mode   : HCD_1");
        }
    }

    @Test
    public void noneModeIsUnchanged() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            NodeToolResult status = cluster.get(1).nodetoolResult("compatstatus");
            status.asserts().success();
            assertThat(status.getStdout()).contains("Internode compatibility mode : NONE");
            List<String> lines = Arrays.stream(status.getStdout().split("\n")).map(String::trim).collect(Collectors.toList());
            assertThat(lines).anyMatch(l -> l.startsWith("Peers with a known version"));
        }
    }
}
