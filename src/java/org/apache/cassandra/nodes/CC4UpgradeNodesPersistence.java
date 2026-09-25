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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.FBUtilities;

/**
 * A {@link NodesPersistence} subclass that migrates CC4 file-based node metadata
 * to CC5 system tables on first load.
 *
 * This class is instantiated by {@link Nodes} when a CC4 nodes directory is detected.
 * It reads CC4's MessagePack metadata via {@link CC4NodesFileReader}, persists the
 * migrated data to the system tables, and returns it.
 */
public class CC4UpgradeNodesPersistence extends NodesPersistence
{
    private static final Logger logger = LoggerFactory.getLogger(CC4UpgradeNodesPersistence.class);

    /**
     * In {@code internode_compatibility_mode: DSE_6} the DSE files stay in place for a possible rollback, so the
     * import must not repeat on every restart (it would overwrite what this node learnt since): a marker file
     * next to them, {@code nodes/.imported-by-cc5-<host id>}, records that the import happened.
     */
    static final String IMPORT_MARKER_PREFIX = ".imported-by-cc5-";

    private UUID importedHostId;

    @Override
    public LocalInfo loadLocal()
    {
        if (importAlreadyDone())
        {
            logger.info("DSE node metadata already imported (marker present), loading from the system tables");
            return super.loadLocal();
        }
        LocalInfo migrated = CC4NodesFileReader.tryReadLocalInfo();
        if (migrated != null)
            importedHostId = migrated.getHostId();
        if (migrated != null)
        {
            logger.info("Migrating local node metadata from CC4 file-based store (host_id={})", migrated.getHostId());
            saveLocal(migrated);
            return migrated;
        }
        logger.debug("No CC4 local metadata found to migrate, falling back to system tables");
        return super.loadLocal();
    }

    @Override
    public Stream<PeerInfo> loadPeers()
    {
        if (importAlreadyDone())
            return super.loadPeers();

        List<PeerInfo> migrated = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        if (!migrated.isEmpty())
        {
            logger.info("Migrating {} peer entries from CC4 file-based store", migrated.size());
            for (PeerInfo peer : migrated)
                savePeer(peer);
        }

        if (DatabaseDescriptor.isDse6CompatibilityMode())
            writeImportMarker();
        else
            CC4NodesFileReader.archiveCC4NodesDirectory();

        if (migrated.isEmpty())
        {
            logger.warn("No CC4 peer metadata found to migrate, falling back to system tables");
            return super.loadPeers();
        }

        return migrated.stream();
    }

    private static Path markerDirectory()
    {
        return DatabaseDescriptor.getMetadataDirectory().toPath().resolve("nodes");
    }

    static boolean importAlreadyDone()
    {
        Path nodes = markerDirectory();
        if (!Files.isDirectory(nodes))
            return false;
        try (Stream<Path> files = Files.list(nodes))
        {
            return files.anyMatch(p -> p.getFileName().toString().startsWith(IMPORT_MARKER_PREFIX));
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to list " + nodes, e);
        }
    }

    private void writeImportMarker()
    {
        Path marker = markerDirectory().resolve(IMPORT_MARKER_PREFIX + (importedHostId != null ? importedHostId : "unknown"));
        try
        {
            Files.write(marker, ("DSE node metadata imported into the system tables at " + FBUtilities.now() + '\n').getBytes(StandardCharsets.UTF_8));
            logger.info("Wrote the DSE node metadata import marker {}; the nodes/ files stay in place for a rollback", marker);
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to write the import marker " + marker, e);
        }
    }
}
