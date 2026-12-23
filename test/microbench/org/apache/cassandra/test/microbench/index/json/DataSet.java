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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;

import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.test.microbench.index.json.BenchmarkTable.KEYSPACE;

/**
 * A loaded table kept as an image of the data directories of its nodes. It is loaded once; every run starts from the same
 * files, whatever the build.
 */
class DataSet
{
    private static final String DESCRIPTION = "data-set.json";
    private static final int LOAD_THREADS = 64;
    private static final int ROWS_PER_SPACE_CHECK = 10_000;

    final Path image;
    final BenchmarkWorkload workload;
    final BenchmarkTable table;
    final long rows;
    final int nodes;

    /** Everything that is known of the data; the identity is among the parameters of a result. */
    final Map<String, Object> description;

    private DataSet(Path image, Map<String, Object> description)
    {
        this.image = image;
        this.description = description;
        workload = BenchmarkWorkload.valueOf((String) description.get("workload"));
        table = new BenchmarkTable((String) description.get("table"), ReferenceDocument.SMALL);
        rows = ((Number) description.get("rows")).longValue();
        nodes = ((Number) description.get("nodes")).intValue();
    }

    static DataSet open(Path image) throws Exception
    {
        Path file = image.resolve(DESCRIPTION);
        if (!Files.exists(file))
            throw new IllegalArgumentException("No data set, or one that was not loaded to its end, in " + image);
        return new DataSet(image, JsonUtils.fromJsonMap(Files.readString(file)));
    }

    /** Gives the nodes of a cluster the files of the data set, after a check that they are still the ones of the load. */
    void restore(BenchmarkCluster cluster) throws IOException
    {
        if (!files(image).equals(description.get("files")))
            throw new IllegalStateException("The files of " + image + " have changed since the load, load the data set again");
        cluster.restore(image);
    }

    /** The size and the time of the last change of every file but the description. */
    static Map<String, Object> files(Path image) throws IOException
    {
        Map<String, Object> files = new TreeMap<>();
        for (Path path : BenchmarkCluster.tree(image))
        {
            if (Files.isRegularFile(path) && !path.endsWith(DESCRIPTION))
                files.put(image.relativize(path).toString(), Files.size(path) + " bytes, " + Files.getLastModifiedTime(path));
        }
        return files;
    }

    @SuppressWarnings("unchecked")
    List<Integer> sstables()
    {
        return (List<Integer>) description.get("sstables");
    }

    /** Checks that the nodes have the files of the data set and nothing else. */
    void checkSSTables(BenchmarkCluster cluster)
    {
        for (int node = 0; node < nodes; node++)
        {
            int sstables = cluster.sstables(node, KEYSPACE, table.name);
            if (sstables != sstables().get(node))
                throw new IllegalStateException("Node " + (node + 1) + " has " + sstables + " sstables, the data set has " + sstables().get(node));
        }
    }

    /**
     * Loads the table on a new cluster.
     *
     * @param flushes the number of sstables to make, each with the same number of rows, or 0 to leave the sstables to the
     *                node and to wait for its compactions
     */
    static void load(BenchmarkCluster cluster, Path image, BenchmarkWorkload workload, BenchmarkTable table, long rows, int replication,
                     int flushes, Map<String, Object> build, FreeSpace space) throws Exception
    {
        if (Files.exists(image))
            throw new IllegalArgumentException(image + " exists already");
        Files.createDirectories(image.getParent());
        if (!Files.getFileStore(image.getParent()).equals(Files.getFileStore(space.directory)))
            throw new IllegalArgumentException(image + " must be on the file system of " + space.directory);
        space.check();
        table.generateDocuments();
        cluster.start();
        try (Cluster client = cluster.connect(); Session session = client.connect())
        {
            // One shard, or a large flush makes several sstables.
            table.create(client, replication, null, flushes == 0 ? Map.of() : Map.of("enabled", "false", "base_shard_count", "1"));
            PreparedStatement insert = table.prepareInsert(session, ConsistencyLevel.ALL);
            int parts = Math.max(1, flushes);
            for (int part = 0; part < parts; part++)
            {
                long from = rows * part / parts;
                long to = rows * (part + 1) / parts;
                BenchmarkDriver.log("loading the rows %d to %d of %s", from, to, table.name);
                LoadGenerator.runAll(number -> {
                    if (number % ROWS_PER_SPACE_CHECK == 0)
                        space.check();
                    table.insert(session, insert, from + number);
                }, LOAD_THREADS, to - from);
                cluster.flush(KEYSPACE, table.name);
            }
            if (flushes == 0)
            {
                BenchmarkDriver.log("waiting for the compactions of the load");
                cluster.waitForCompactions();
            }
        }

        List<Integer> sstables = new ArrayList<>();
        List<Long> bytes = new ArrayList<>();
        for (int node = 0; node < cluster.size(); node++)
        {
            sstables.add(cluster.sstables(node, KEYSPACE, table.name));
            bytes.add(cluster.diskBytes(node, KEYSPACE, table.name));
        }
        if (flushes > 0 && !sstables.equals(List.of(flushes)))
            throw new IllegalStateException("The load made " + sstables + " sstables, not " + flushes);

        cluster.stop();
        cluster.save(image);
        Map<String, Object> description = new LinkedHashMap<>();
        description.put("id", UUID.randomUUID().toString());
        description.put("workload", workload.toString());
        description.put("table", table.name);
        description.put("document", table.document.toString());
        description.put("rows", rows);
        description.put("nodes", cluster.size());
        description.put("replication", replication);
        description.put("sstables", sstables);
        description.put("diskBytes", bytes);
        description.put("build", build);
        description.put("files", files(image));
        // Written last: an image without it is not complete.
        Files.writeString(image.resolve(DESCRIPTION), JsonUtils.writeAsPrettyJsonString(description));
        BenchmarkDriver.log("loaded %s: %d rows, sstables %s, bytes %s", image, rows, sstables, bytes);
    }

    /** Ends a load before the disk is full. */
    static class FreeSpace
    {
        private final Path directory;
        private final int minGiB;

        FreeSpace(Path directory, int minGiB)
        {
            this.directory = directory;
            this.minGiB = minGiB;
        }

        void check()
        {
            long free = directory.toFile().getUsableSpace() >> 30;
            if (free < minGiB)
                throw new IllegalStateException("Only " + free + " GiB are free on the disk of " + directory);
        }
    }
}
