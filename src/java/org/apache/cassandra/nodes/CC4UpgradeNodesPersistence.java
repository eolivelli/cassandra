/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.nodes;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.SyncUtil;

/**
 * A {@link NodesPersistence} subclass that migrates CC4 file-based node metadata
 * to CC5 system tables on first load.
 *
 * This class is instantiated by {@link Nodes} when a CC4 nodes directory is detected.
 * It reads CC4's MessagePack metadata via {@link CC4NodesFileReader}, persists the
 * migrated data to the system tables, flushes them, and returns it. With
 * {@code internode_compatibility_mode: NONE} the nodes directory is then archived to {@code nodes.migrated}.
 *
 * In {@code internode_compatibility_mode: DSE_6} the directory holds DSE's own files, which a node rolled back
 * to DSE restarts from, so it stays in place and the import is recorded by a marker file
 * {@code nodes/.imported-by-cc5-<host id of nodes/local>} (or {@code -unknown} without a local file) that
 * also holds the size and modification time of {@code nodes/local} and {@code nodes/peers} as they were
 * imported. A later start skips the import only if the marker names the host id of the current
 * {@code nodes/local} and the two files are unchanged; otherwise DSE ran after the import (a rollback), or the
 * directory was replaced, and DSE's files are authoritative: the import runs again, with a warning, peers
 * absent from DSE's (existing) peers file are removed from the system tables, and per table the later truncation
 * record of the file and of the tables is kept. A valid marker whose host id the system tables no longer hold
 * (system keyspace lost) also imports again rather than start with a new identity. When the flag is dropped, a start with a valid
 * marker archives the directory (the marker moves along into {@code nodes.migrated}).
 */
public class CC4UpgradeNodesPersistence extends NodesPersistence
{
    private static final Logger logger = LoggerFactory.getLogger(CC4UpgradeNodesPersistence.class);

    static final String IMPORT_MARKER_PREFIX = ".imported-by-cc5-";
    private static final String UNKNOWN_HOST_ID = "unknown";
    private static final String MARKER_TEMP_NAME = ".cc5-import-marker.tmp";
    /** The files of the nodes directory the marker fingerprints; the {@code .old} ones only when present. */
    private static final String[] COVERED_FILES = { "local", "peers" };
    private static final String[] RECOVERY_FILES = { "local.old", "peers.old" };

    enum ImportState
    {
        /** no marker: import (first start, or a crash before the marker was written) */
        NOT_IMPORTED,
        /** a marker for these very files: the system tables are authoritative */
        DONE,
        /** a marker exists but does not match the files: DSE's files are authoritative again */
        STALE
    }

    /**
     * Set by {@link #loadLocal()} when the marker matches the files but the system tables lost the imported
     * identity: {@link #loadPeers()} must then import again too.
     */
    private boolean tablesLostTheImport;

    @Override
    public LocalInfo loadLocal()
    {
        ImportState state = importState(true);
        tablesLostTheImport = false;
        if (state == ImportState.DONE)
        {
            LocalInfo fromTables = super.loadLocal();
            UUID fileHostId = CC4NodesFileReader.readLocalHostId();
            if (fileHostId == null || (fromTables != null && fileHostId.equals(fromTables.getHostId())))
            {
                logger.info("DSE node metadata already imported (marker matches nodes/local and nodes/peers), loading from the system tables");
                return fromTables;
            }
            // e.g. the system keyspace was wiped or restored while metadata_directory survived: starting from the
            // tables would generate a new node identity next to DSE's nodes/local
            logger.warn("DSE node metadata import marker present but the system tables hold host id {} instead of {} " +
                        "from nodes/local: importing DSE's files again", fromTables == null ? null : fromTables.getHostId(), fileHostId);
            tablesLostTheImport = true;
            state = ImportState.STALE;
        }
        LocalInfo migrated = CC4NodesFileReader.tryReadLocalInfo();
        if (migrated != null)
        {
            logger.info("Migrating local node metadata from CC4 file-based store (host_id={})", migrated.getHostId());
            if (state == ImportState.STALE)
                keepLaterTruncationRecords(migrated, super.loadLocal());
            saveLocal(migrated);
            // the marker, or the archive, written after the peers must never certify an import that is not on disk
            syncLocal();
            return migrated;
        }
        logger.debug("No CC4 local metadata found to migrate, falling back to system tables");
        return super.loadLocal();
    }

    @Override
    public Stream<PeerInfo> loadPeers()
    {
        ImportState state = tablesLostTheImport ? ImportState.STALE : importState(false);
        tablesLostTheImport = false;
        if (state == ImportState.DONE)
        {
            // the flag was dropped after an import done under DSE_6: archive now, as a CC4 import would have
            if (!DatabaseDescriptor.isDse6CompatibilityMode())
                CC4NodesFileReader.archiveCC4NodesDirectory();
            return super.loadPeers();
        }

        List<PeerInfo> migrated = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        // DSE always keeps a peers file once it wrote one (an empty map without peers, A27): an absent file was
        // removed by someone else and says nothing about which peers are gone
        boolean peersFileExists = Files.exists(markerDirectory().resolve("peers"));
        boolean written = state == ImportState.STALE && peersFileExists && deletePeersMissingFrom(migrated);
        if (!migrated.isEmpty())
        {
            logger.info("Migrating {} peer entries from CC4 file-based store", migrated.size());
            for (PeerInfo peer : migrated)
                savePeer(peer);
            written = true;
        }
        if (written)
            syncPeers();

        if (DatabaseDescriptor.isDse6CompatibilityMode())
            writeImportMarker();
        else
            CC4NodesFileReader.archiveCC4NodesDirectory();

        if (migrated.isEmpty())
        {
            if (DatabaseDescriptor.isDse6CompatibilityMode())
                // a single DSE 6.9 node writes an empty peers map: the normal case, not a warning
                logger.info("No CC4 peer metadata found to migrate, falling back to system tables");
            else
                logger.warn("No CC4 peer metadata found to migrate, falling back to system tables");
            return super.loadPeers();
        }

        return migrated.stream();
    }

    /**
     * On a re-import, a table truncated on this software after the previous import has a record DSE's file does
     * not know: keep, per table, the later of the two records, so that a commit log replay never resurrects
     * truncated rows. Records of another host id (a system keyspace restored from another node) are ignored:
     * their commit log positions refer to that node's segments.
     */
    private static void keepLaterTruncationRecords(LocalInfo migrated, LocalInfo fromTables)
    {
        if (fromTables == null || fromTables.getTruncationRecords().isEmpty())
            return;
        if (migrated.getHostId() == null || !migrated.getHostId().equals(fromTables.getHostId()))
            return;
        Map<UUID, TruncationRecord> merged = new HashMap<>(migrated.getTruncationRecords());
        for (Map.Entry<UUID, TruncationRecord> entry : fromTables.getTruncationRecords().entrySet())
        {
            TruncationRecord fromFile = merged.get(entry.getKey());
            if (fromFile == null || fromFile.truncatedAt < entry.getValue().truncatedAt)
                merged.put(entry.getKey(), entry.getValue());
        }
        migrated.setTruncationRecords(merged);
    }

    /**
     * On a re-import, the system tables still hold the peers of the previous import and of what this node learnt
     * afterwards; DSE's file is authoritative, so the peers it does not list are removed.
     *
     * @return true if a peer was removed
     */
    private boolean deletePeersMissingFrom(List<PeerInfo> migrated)
    {
        Set<InetAddressAndPort> kept = migrated.stream().map(PeerInfo::getPeerAddressAndPort).collect(Collectors.toSet());
        List<InetAddressAndPort> removed = super.loadPeers().map(PeerInfo::getPeerAddressAndPort)
                                                .filter(peer -> !kept.contains(peer))
                                                .collect(Collectors.toList());
        for (InetAddressAndPort peer : removed)
        {
            logger.info("Removing peer {} from the system tables: DSE's peers file does not list it", peer);
            deletePeer(peer);
        }
        return !removed.isEmpty();
    }

    private static Path markerDirectory()
    {
        return DatabaseDescriptor.getMetadataDirectory().toPath().resolve("nodes");
    }

    static String markerName(UUID hostId)
    {
        return IMPORT_MARKER_PREFIX + (hostId != null ? hostId.toString() : UNKNOWN_HOST_ID);
    }

    static ImportState importState()
    {
        return importState(false);
    }

    private static ImportState importState(boolean logStale)
    {
        Path nodes = markerDirectory();
        if (!Files.isDirectory(nodes))
            return ImportState.NOT_IMPORTED;
        List<Path> markers = listMarkers(nodes);
        if (markers.isEmpty())
            return ImportState.NOT_IMPORTED;

        Path marker = nodes.resolve(markerName(CC4NodesFileReader.readLocalHostId()));
        if (!markers.contains(marker))
        {
            if (logStale && Files.exists(nodes.resolve("local.old")))
                logger.warn("The DSE node metadata import marker {} does not match {}: DSE was interrupted while writing it " +
                            "(local.old present); recovering and importing DSE's files again",
                            markers, nodes.resolve("local"));
            else if (logStale)
                logger.warn("The DSE node metadata import marker {} does not name the host id of {} (expected {}): the directory " +
                            "was replaced or comes from another node; importing DSE's files again",
                            markers, nodes.resolve("local"), marker.getFileName());
            return ImportState.STALE;
        }

        String recorded = readFingerprint(marker);
        String current = fingerprint(nodes);
        if (!current.equals(recorded))
        {
            if (logStale)
                logger.warn("The DSE node metadata files in {} changed since the import recorded by {} (DSE ran after it, " +
                            "e.g. a rollback): importing DSE's files again, they are authoritative. Recorded: [{}], now: [{}]",
                            nodes, marker.getFileName(), recorded.replace('\n', ' ').trim(), current.replace('\n', ' ').trim());
            return ImportState.STALE;
        }
        return ImportState.DONE;
    }

    private static List<Path> listMarkers(Path nodes)
    {
        try (Stream<Path> files = Files.list(nodes))
        {
            return files.filter(p -> p.getFileName().toString().startsWith(IMPORT_MARKER_PREFIX)).collect(Collectors.toList());
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to list " + nodes, e);
        }
    }

    /**
     * One line per covered file: {@code name=size:modification time in ms}, or {@code name=absent}; the
     * {@code .old} files DSE leaves after an interrupted write are listed only when present, so that they never
     * match a marker written after the import recovered them.
     */
    static String fingerprint(Path nodes)
    {
        StringBuilder sb = new StringBuilder();
        for (String name : COVERED_FILES)
            sb.append(name).append('=').append(describe(nodes.resolve(name))).append('\n');
        for (String name : RECOVERY_FILES)
        {
            Path file = nodes.resolve(name);
            if (Files.exists(file))
                sb.append(name).append('=').append(describe(file)).append('\n');
        }
        return sb.toString();
    }

    private static String describe(Path file)
    {
        try
        {
            return Files.size(file) + ":" + Files.getLastModifiedTime(file).toMillis();
        }
        catch (NoSuchFileException e)
        {
            return "absent";
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to read the size and modification time of " + file, e);
        }
    }

    private static String readFingerprint(Path marker)
    {
        try
        {
            return Files.readAllLines(marker, StandardCharsets.UTF_8).stream()
                        .filter(line -> !line.startsWith("#") && !line.isEmpty())
                        .map(line -> line + '\n')
                        .collect(Collectors.joining());
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to read the import marker " + marker, e);
        }
    }

    /**
     * Writes the marker durably (temporary file, fsync, atomic rename, fsync of the directory) after the system
     * tables were flushed, then removes markers of other host ids. A failure aborts the start instead of warning
     * like a failed archive: without the marker the next start would import DSE's files again over what this node
     * learnt since, whereas a failed archive only repeats an idempotent import.
     */
    private void writeImportMarker()
    {
        Path nodes = markerDirectory();
        Path marker = nodes.resolve(markerName(CC4NodesFileReader.readLocalHostId()));
        Path temp = nodes.resolve(MARKER_TEMP_NAME);
        String content = "# DSE node metadata imported into the system tables at " + FBUtilities.now() + '\n' +
                         "# the import is skipped while nodes/local and nodes/peers keep this size:modification time\n" +
                         fingerprint(nodes);
        try
        {
            try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE))
            {
                ByteBuffer buffer = StandardCharsets.UTF_8.encode(content);
                while (buffer.hasRemaining())
                    channel.write(buffer);
                SyncUtil.force(channel, true);
            }
            Files.move(temp, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            SyncUtil.trySyncDir(new File(nodes));
            for (Path other : listMarkers(nodes))
            {
                if (!other.equals(marker))
                {
                    logger.info("Removing the stale DSE node metadata import marker {}", other);
                    Files.deleteIfExists(other);
                }
            }
            logger.info("Wrote the DSE node metadata import marker {}; the nodes/ files stay in place for a rollback", marker);
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to write the import marker " + marker, e);
        }
    }
}
