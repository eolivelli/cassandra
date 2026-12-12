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

package org.apache.cassandra.nodes;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.UUID;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence.ImportState;
import org.apache.cassandra.utils.SyncUtil;

/**
 * In the DSE 6 mode, copies this node's truncation records into the {@code truncated_at} map of DSE's
 * {@code nodes/local}, which the DSE 6 import leaves in place: DSE 6 reads its truncation records only from there, so
 * a node rolled back to DSE drops the commit log mutations, hints and batches from before a truncation made here.
 * <p>
 * DSE's entry is {@code [truncated at in ms, segment id, position]} under the table id as a string. An entry is
 * replaced only by a later record; records this node removes (a dropped table) stay. The other keys keep their values.
 * The file is written to {@code local.txn}, forced and renamed over {@code local}; an import marker that matched the
 * file before is rewritten for the new file, so that the next start does not import DSE's file again.
 */
public final class Dse6TruncationRecords
{
    private static final Logger logger = LoggerFactory.getLogger(Dse6TruncationRecords.class);

    static final String TRUNCATED_AT = "truncated_at";

    private Dse6TruncationRecords()
    {
    }

    /** In the DSE 6 mode, writes this node's records into DSE's {@code nodes/local}; nothing without that file. */
    public static void mirror()
    {
        if (DseCompat.isDse6())
            mirror(Nodes.local().get().getTruncationRecords());
    }

    /** As {@link #mirror()}, logging a failure instead of throwing: the drain and the next start write them again. */
    public static void tryMirror()
    {
        try
        {
            mirror();
        }
        catch (RuntimeException | FSReadError | FSWriteError e)
        {
            logger.error("Failed to write the truncation records into DSE's node metadata file; the drain and the " +
                         "next start write them again", e);
        }
    }

    /** @return whether {@code nodes/local} was written */
    @VisibleForTesting
    static synchronized boolean mirror(Map<UUID, TruncationRecord> records)
    {
        // an import in progress writes its marker for the files as they were: let it end first
        Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        Path nodes = DatabaseDescriptor.getMetadataDirectory().toPath().resolve("nodes");
        Path local = nodes.resolve("local");
        if (!Files.isRegularFile(local))
            return false;
        if (Files.exists(nodes.resolve("local.old")))
        {
            // an interrupted DSE write: the next import recovers it, and takes the records from the system tables
            logger.warn("Not writing the truncation records into {}: an interrupted write left local.old", local);
            return false;
        }

        ImportState before = Dse6UpgradeNodesPersistence.importState(false);
        ObjectMapper mapper = CC4NodesFileReader.createCC4ObjectMapper();
        JsonNode tree;
        try (InputStream in = Files.newInputStream(local))
        {
            tree = mapper.readTree(in);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, local);
        }
        if (!merge(tree, records, local))
            return false;

        write(nodes, local, mapper, tree);
        if (before == ImportState.DONE)
            Dse6UpgradeNodesPersistence.refreshImportMarker();
        logger.info("Wrote the truncation records into {}", local);
        return true;
    }

    /**
     * Puts each record into {@code truncated_at} unless the map holds the table at a later time, or at the same time
     * and the same or a later position.
     * @return whether {@code tree} changed
     */
    private static boolean merge(JsonNode tree, Map<UUID, TruncationRecord> records, Path local)
    {
        JsonNode map = tree.isObject() ? tree.get(TRUNCATED_AT) : null;
        if (!tree.isObject() || (map != null && !map.isObject()))
            throw new IllegalStateException("Unexpected layout of " + local + ": a map with a map " + TRUNCATED_AT +
                                            " expected");
        if (records.isEmpty())
            return false;
        ObjectNode truncatedAt = map == null ? ((ObjectNode) tree).putObject(TRUNCATED_AT) : (ObjectNode) map;

        boolean changed = false;
        for (Map.Entry<UUID, TruncationRecord> entry : records.entrySet())
        {
            String table = entry.getKey().toString();
            TruncationRecord record = entry.getValue();
            JsonNode current = truncatedAt.get(table);
            if (current != null && compare(current, record) >= 0)
                continue;
            ArrayNode value = truncatedAt.putArray(table);
            value.add(record.truncatedAt).add(record.position.segmentId).add(record.position.position);
            changed = true;
        }
        return changed;
    }

    private static int compare(JsonNode entry, TruncationRecord record)
    {
        int byTime = Long.compare(entry.path(0).asLong(), record.truncatedAt);
        if (byTime != 0)
            return byTime;
        return new CommitLogPosition(entry.path(1).asLong(), entry.path(2).asInt()).compareTo(record.position);
    }

    private static void write(Path nodes, Path local, ObjectMapper mapper, JsonNode tree)
    {
        Path temp = nodes.resolve("local.txn");
        try
        {
            ByteBuffer bytes = ByteBuffer.wrap(mapper.writeValueAsBytes(tree));
            try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE,
                                                        StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE))
            {
                while (bytes.hasRemaining())
                    channel.write(bytes);
                SyncUtil.force(channel, true);
            }
            Files.move(temp, local, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            SyncUtil.trySyncDir(new File(nodes));
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, local);
        }
    }
}
