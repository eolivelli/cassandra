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

package org.apache.cassandra.dsecompat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Access to the artefacts produced by real DataStax Enterprise nodes that the DSE 6 compatibility
 * work is tested against: node metadata files, sstables with SAI components, internode handshake
 * bytes, a commit log segment and a hints file. The files live under {@code test/data/dse-compat}
 * and their provenance is documented in the README of that directory.
 */
public final class DseFixtures
{
    public static final Path ROOT = Paths.get("test", "data", "dse-compat");

    /** The two DSE versions the fixtures were produced with. */
    public enum DseVersion
    {
        DSE_6_8_65("dse-6.8.65", "4.0.0.6865", 4),
        DSE_6_9_26("dse-6.9.26", "4.0.0.6926", 6);

        /** Directory name under the fixture root. */
        public final String dir;
        /** What the node gossips as RELEASE_VERSION. */
        public final String releaseVersion;
        /** DSE's "relative" messaging version, the byte it puts in the first handshake message. */
        public final int relativeMessagingVersion;

        DseVersion(String dir, String releaseVersion, int relativeMessagingVersion)
        {
            this.dir = dir;
            this.releaseVersion = releaseVersion;
            this.relativeMessagingVersion = relativeMessagingVersion;
        }
    }

    private DseFixtures()
    {
    }

    /** {@code nodes/local} of a node of the given version (a msgpack map). */
    public static Path nodesLocal(DseVersion version)
    {
        return existing(ROOT.resolve("nodes").resolve(version.dir).resolve("local"));
    }

    /** {@code nodes/peers} of a node of the given version with at least one peer (a msgpack array). */
    public static Path nodesPeers(DseVersion version)
    {
        return existing(ROOT.resolve("nodes").resolve(version.dir).resolve("peers"));
    }

    /** {@code nodes/peers} as DSE 6.9.26 writes it on a single node: an empty msgpack map. */
    public static Path nodesPeersEmpty()
    {
        return existing(ROOT.resolve("nodes").resolve(DseVersion.DSE_6_9_26.dir).resolve("peers-empty"));
    }

    /** {@code nodes/local} of DSE 6.9.26 after a {@code TRUNCATE}: carries one truncation record. */
    public static Path nodesLocalAfterTruncate()
    {
        return existing(ROOT.resolve("nodes").resolve(DseVersion.DSE_6_9_26.dir).resolve("local-after-truncate"));
    }

    /**
     * Copies the node files of a version into {@code <metadataDir>/nodes/} as a DSE node leaves them,
     * so that a reader can be pointed at {@code metadataDir}.
     */
    public static Path installNodesDirectory(Path metadataDir, DseVersion version, boolean emptyPeers) throws IOException
    {
        Path nodes = Files.createDirectories(metadataDir.resolve("nodes"));
        Files.copy(nodesLocal(version), nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        Files.copy(emptyPeers ? nodesPeersEmpty() : nodesPeers(version), nodes.resolve("peers"), StandardCopyOption.REPLACE_EXISTING);
        return nodes;
    }

    /**
     * Directory holding one complete trie ({@code bb}) sstable of the collection table
     * {@code t (id int, ck text, fu frozen<addr>, l list<int>, m map<text,int>, n bigint, s int static,
     * tp frozen<tuple<int,text>>, u addr, v text, PRIMARY KEY (id, ck))} with an SAI index on {@code v}:
     * 100 partitions of two rows, partition 1 deleted, cell {@code v} of (2, ck1) deleted, the
     * clustering range of partition 3 deleted; 197 live rows, {@code v = 'val50'} is row (25, ck2).
     */
    public static Path sstableDirectory(DseVersion version)
    {
        return existing(ROOT.resolve("sstables").resolve(version.dir + "-t"));
    }

    /** Every component file of {@link #sstableDirectory(DseVersion)}. */
    public static List<Path> sstableComponents(DseVersion version) throws IOException
    {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> s = Files.list(sstableDirectory(version)))
        {
            s.filter(p -> p.getFileName().toString().startsWith("bb-1-bti-")).sorted().forEach(files::add);
        }
        assertTrue("no components under " + sstableDirectory(version), files.size() >= 8);
        return files;
    }

    /** Live rows of the collection table (see {@link #sstableDirectory(DseVersion)}). */
    public static final int COLLECTION_TABLE_LIVE_ROWS = 197;

    /**
     * One captured storage-port handshake: the three messages and the first frame after them,
     * as sent between two DSE nodes of the same version.
     */
    public static final class Handshake
    {
        public final String client;
        public final String server;
        /** Message 1, sent by the connecting node: {@code CA 55 2D FA <relative> 00 FF 00}. */
        public final byte[] msg1;
        /** Message 2, the 4-byte version the accepting node answers with ({@code relative << 8}). */
        public final byte[] msg2;
        /** Message 3, sent by the connecting node: version, address, DSE parameters. */
        public final byte[] msg3;
        /** The first frame after the handshake (DSE's own framing, a gossip SYN); may be null. */
        public final byte[] frame1;

        Handshake(String client, String server, Map<String, byte[]> parts)
        {
            this.client = client;
            this.server = server;
            this.msg1 = parts.get("msg1");
            this.msg2 = parts.get("msg2");
            this.msg3 = parts.get("msg3");
            this.frame1 = parts.get("frame1");
        }
    }

    /** The handshakes captured for a version, in capture order (two per file). */
    public static List<Handshake> handshakes(DseVersion version) throws IOException
    {
        Path file = existing(ROOT.resolve("handshake").resolve(version.dir + ".txt"));
        List<Handshake> result = new ArrayList<>();
        String client = null;
        String server = null;
        Map<String, byte[]> parts = new LinkedHashMap<>();
        for (String line : Files.readAllLines(file))
        {
            line = line.trim();
            if (line.isEmpty() || line.startsWith("#"))
                continue;
            String[] tokens = line.split("\\s+");
            if (tokens[0].equals("connection"))
            {
                if (client != null)
                    result.add(new Handshake(client, server, parts));
                client = tokens[1];
                server = tokens[3];
                parts = new LinkedHashMap<>();
            }
            else
            {
                parts.put(tokens[0], hex(tokens[1]));
            }
        }
        if (client != null)
            result.add(new Handshake(client, server, parts));
        assertTrue("no handshake in " + file, !result.isEmpty());
        return result;
    }

    /** The gzipped commit log segment (version 680) written by a node of the given version. */
    public static Path commitLogSegmentGz(DseVersion version) throws IOException
    {
        return single(ROOT.resolve("commitlog").resolve(version.dir), "CommitLog-680-", ".log.gz");
    }

    /** Unpacks {@link #commitLogSegmentGz(DseVersion)} into {@code targetDir} under its original name. */
    public static Path unpackCommitLogSegment(DseVersion version, Path targetDir) throws IOException
    {
        Path gz = commitLogSegmentGz(version);
        String name = gz.getFileName().toString();
        Path target = Files.createDirectories(targetDir).resolve(name.substring(0, name.length() - ".gz".length()));
        try (InputStream in = new GZIPInputStream(Files.newInputStream(gz)))
        {
            Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING);
        }
        return target;
    }

    /** The hints file written by a node of the given version for a peer that was down. */
    public static Path hintsFile(DseVersion version) throws IOException
    {
        return single(ROOT.resolve("hints").resolve(version.dir), "", ".hints");
    }

    /** One application state of a DSE node as {@code nodetool gossipinfo} prints it: {@code NAME:version:value}. */
    public static final class GossipState
    {
        public final String name;
        public final int version;
        public final String value;

        GossipState(String name, int version, String value)
        {
            this.name = name;
            this.version = version;
            this.value = value;
        }
    }

    /**
     * The application states of the first node of the given version, in the order {@code nodetool gossipinfo}
     * printed them ({@code gossip/<version>/gossipinfo.txt}); {@code TOKENS} is {@code <hidden>} in that output.
     */
    public static List<GossipState> gossipStates(DseVersion version) throws IOException
    {
        Path file = existing(ROOT.resolve("gossip").resolve(version.dir).resolve("gossipinfo.txt"));
        List<GossipState> states = new ArrayList<>();
        for (String line : Files.readAllLines(file))
        {
            if (!line.startsWith("  "))
                continue; // the endpoint line
            String[] parts = line.trim().split(":", 3);
            if (parts.length < 3)
                continue; // generation and heartbeat
            states.add(new GossipState(parts[0], Integer.parseInt(parts[1]), parts[2]));
        }
        assertFalse("no application state in " + file, states.isEmpty());
        return states;
    }

    private static Path single(Path dir, String prefix, String suffix) throws IOException
    {
        existing(dir);
        try (Stream<Path> s = Files.list(dir))
        {
            List<Path> matches = new ArrayList<>();
            s.filter(p -> p.getFileName().toString().startsWith(prefix) && p.getFileName().toString().endsWith(suffix))
             .forEach(matches::add);
            assertTrue("expected exactly one " + prefix + '*' + suffix + " under " + dir + ", found " + matches, matches.size() == 1);
            return matches.get(0);
        }
    }

    private static Path existing(Path path)
    {
        assertTrue("missing fixture " + path.toAbsolutePath(), Files.exists(path));
        return path;
    }

    private static byte[] hex(String s)
    {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++)
            out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        return out;
    }
}
