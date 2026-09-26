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
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import org.apache.cassandra.utils.Hex;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Access to the artefacts produced by real DataStax Enterprise nodes that the DSE 6 compatibility
 * work is tested against: node metadata files, sstables with SAI components, the sstables of a
 * materialized view and its base table, internode handshake bytes, a commit log segment, a hints file
 * and a schema dump. The files live under {@code test/data/dse-compat} and their provenance is
 * documented in the README of that directory.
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

    /**
     * {@code nodes/peers} as DSE 6.9.26 writes it on a single node: an empty msgpack map. The file is
     * version-independent: {@link #installNodesDirectory} uses it for either version.
     */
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
     * so that a reader can be pointed at {@code metadataDir}. With {@code emptyPeers} the peers file is
     * {@link #nodesPeersEmpty()}, the same version-independent empty map whatever the version.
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
     * 100 partitions of two rows (200 rows), then {@code DELETE FROM t WHERE id = 1},
     * {@code DELETE v FROM t WHERE id = 2 AND ck = 'ck1'} and
     * {@code DELETE FROM t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2'}: 196 live regular rows, plus the
     * static row of partition 3 that survives the range deletion, so {@code SELECT count(*)} answers 197;
     * {@code v = 'val50'} is row (25, ck2).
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

    /**
     * Directory holding one complete trie ({@code bb}) sstable of the DSE 6.8.65 materialized view
     * {@code lab.wide_by_v (v text, pk int, ck int, PRIMARY KEY (v, pk, ck))} over
     * {@code lab.wide (pk int, ck int, v text, PRIMARY KEY (pk, ck))}: 5000 rows, each with the primary key
     * liveness of its base row and a cell of DSE's hidden column {@code .v} (empty value, same timestamp),
     * which the header lists as the only regular column. {@link #viewSelectStar()} is what DSE answers for
     * {@code SELECT * FROM lab.wide_by_v}.
     */
    public static Path viewSSTableDirectory()
    {
        return existing(viewFixtureRoot().resolve("wide_by_v"));
    }

    /**
     * Directory holding the sstable of the base table {@code lab.wide} flushed by the same node at the same time as
     * {@link #viewSSTableDirectory()}: 10 partitions ({@code pk} 0 to 9) of 500 rows ({@code ck} 0 to 499) with
     * {@code v = 'v<ck % 7>'}.
     */
    public static Path viewBaseSSTableDirectory()
    {
        return existing(viewFixtureRoot().resolve("wide"));
    }

    /** DSE's {@code sstabledump} of {@link #viewSSTableDirectory()}, gzipped JSON. */
    public static Path viewSSTableDump()
    {
        return existing(viewFixtureRoot().resolve("sstabledump-wide_by_v.json.gz"));
    }

    /** Every component file of {@link #viewSSTableDirectory()}. */
    public static List<Path> viewSSTableComponents() throws IOException
    {
        return components(viewSSTableDirectory());
    }

    /** Every component file of {@link #viewBaseSSTableDirectory()}. */
    public static List<Path> viewBaseSSTableComponents() throws IOException
    {
        return components(viewBaseSSTableDirectory());
    }

    /** The directory of the DSE 6.8.65 materialized view fixture: the view's sstable, the base table's, and what DSE answered. */
    private static Path viewFixtureRoot()
    {
        return ROOT.resolve("sstables").resolve(DseVersion.DSE_6_8_65.dir + "-mv");
    }

    /** The 8 components of the sstable {@code bb-1-bti} under {@code dir}. */
    private static List<Path> components(Path dir) throws IOException
    {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> s = Files.list(dir))
        {
            s.filter(p -> p.getFileName().toString().startsWith("bb-1-bti-")).sorted().forEach(files::add);
        }
        assertTrue("expected the 8 components of the sstable under " + dir + ", found " + files, files.size() == 8);
        return files;
    }

    /**
     * The rows DSE 6.8.65 answered for {@code SELECT * FROM lab.wide_by_v} (consistency ALL, paging off) over the
     * data of {@link #viewSSTableDirectory()}, in the order cqlsh printed them, as {@code [v, pk, ck]} triples.
     */
    public static List<Object[]> viewSelectStar() throws IOException
    {
        Path file = existing(viewFixtureRoot().resolve("select-star.txt"));
        Pattern row = Pattern.compile("^\\s*(v\\d+)\\s*\\|\\s*(\\d+)\\s*\\|\\s*(\\d+)\\s*$");
        Pattern count = Pattern.compile("^\\((\\d+) rows\\)$");
        List<Object[]> rows = new ArrayList<>();
        int announced = -1;
        for (String line : Files.readAllLines(file))
        {
            Matcher m = row.matcher(line);
            if (m.matches())
                rows.add(new Object[]{ m.group(1), Integer.parseInt(m.group(2)), Integer.parseInt(m.group(3)) });
            Matcher c = count.matcher(line.trim());
            if (c.matches())
                announced = Integer.parseInt(c.group(1));
        }
        assertTrue("cqlsh announced " + announced + " rows in " + file + " but " + rows.size() + " were parsed", announced == rows.size());
        return rows;
    }

    /**
     * What {@code SELECT count(*)} answers on the collection table (see {@link #sstableDirectory(DseVersion)}):
     * the {@link #COLLECTION_TABLE_LIVE_REGULAR_ROWS} plus one row for each of the
     * {@link #COLLECTION_TABLE_STATIC_ONLY_PARTITIONS}.
     */
    public static final int COLLECTION_TABLE_COUNT_STAR = 197;

    /** Live regular (clustered) rows of the collection table: 200 inserted, the two of partition 1 and the two of partition 3 deleted. */
    public static final int COLLECTION_TABLE_LIVE_REGULAR_ROWS = 196;

    /** Partitions of the collection table left with only their static row: partition 3 ({@code s = 30}). */
    public static final int COLLECTION_TABLE_STATIC_ONLY_PARTITIONS = 1;

    /**
     * One captured storage-port handshake: the three messages and the first frame after them,
     * as sent between two DSE nodes of the same version. Every part is present in the fixture files.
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
        /**
         * The first frame the connecting node sends after the handshake (DSE's own framing, a gossip SYN):
         * a 4-byte big-endian length and that many bytes. It is cut out of the TCP segment that follows
         * message 3, which can carry more than one frame and was itself cut by the capture's 256-byte snaplen.
         */
        public final byte[] frame1;

        Handshake(String client, String server, Map<String, byte[]> parts, Path file)
        {
            this.client = client;
            this.server = server;
            this.msg1 = part(parts, "msg1", file);
            this.msg2 = part(parts, "msg2", file);
            this.msg3 = part(parts, "msg3", file);
            this.frame1 = part(parts, "frame1", file);
        }

        private byte[] part(Map<String, byte[]> parts, String label, Path file)
        {
            byte[] bytes = parts.get(label);
            assertTrue("connection " + client + " -> " + server + " in " + file + " lacks " + label, bytes != null);
            return bytes;
        }
    }

    private static final List<String> HANDSHAKE_PARTS = Arrays.asList("msg1", "msg2", "msg3", "frame1");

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
                assertTrue("malformed line in " + file + ": " + line, tokens.length == 4 && tokens[2].equals("->"));
                if (client != null)
                    result.add(new Handshake(client, server, parts, file));
                client = tokens[1];
                server = tokens[3];
                parts = new LinkedHashMap<>();
            }
            else
            {
                assertTrue("malformed line in " + file + ": " + line, tokens.length == 2);
                assertTrue("unknown label " + tokens[0] + " in " + file, HANDSHAKE_PARTS.contains(tokens[0]));
                assertTrue(tokens[0] + " before any connection line in " + file, client != null);
                assertTrue("duplicate " + tokens[0] + " in " + file, parts.put(tokens[0], hex(tokens[1])) == null);
            }
        }
        if (client != null)
            result.add(new Handshake(client, server, parts, file));
        assertTrue("no handshake in " + file, !result.isEmpty());
        return result;
    }

    /**
     * The whole schema of a DSE cluster as cqlsh describes it: the system keyspaces and every keyspace DSE creates
     * (with their replication, types and tables, and table options such as {@code nodesync}) plus the user keyspace
     * {@code test_ks}, then the virtual keyspaces as comments. Only 6.9.26 so far.
     */
    public static Path describeSchema(DseVersion version)
    {
        return existing(ROOT.resolve("schema").resolve(version.dir).resolve("describe-schema.txt"));
    }

    /** The directory holding the commit log segment of a version (it may not exist for every version). */
    public static Path commitLogDirectory(DseVersion version)
    {
        return ROOT.resolve("commitlog").resolve(version.dir);
    }

    /** The gzipped commit log segment (version 680) written by a node of the given version. */
    public static Path commitLogSegmentGz(DseVersion version) throws IOException
    {
        return single(commitLogDirectory(version), "CommitLog-680-", ".log.gz");
    }

    /** Opens {@link #commitLogSegmentGz(DseVersion)} for reading the uncompressed segment. */
    public static InputStream openCommitLogSegment(DseVersion version) throws IOException
    {
        InputStream raw = Files.newInputStream(commitLogSegmentGz(version));
        try
        {
            return new GZIPInputStream(raw);
        }
        catch (IOException | RuntimeException e)
        {
            raw.close();
            throw e;
        }
    }

    /** Unpacks {@link #commitLogSegmentGz(DseVersion)} into {@code targetDir} under its original name. */
    public static Path unpackCommitLogSegment(DseVersion version, Path targetDir) throws IOException
    {
        String name = commitLogSegmentGz(version).getFileName().toString();
        Path target = Files.createDirectories(targetDir).resolve(name.substring(0, name.length() - ".gz".length()));
        try (InputStream in = openCommitLogSegment(version))
        {
            Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING);
        }
        return target;
    }

    /** The directory holding the hints file of a version (it may not exist for every version). */
    public static Path hintsDirectory(DseVersion version)
    {
        return ROOT.resolve("hints").resolve(version.dir);
    }

    /** The hints file written by a node of the given version for a peer that was down. */
    public static Path hintsFile(DseVersion version) throws IOException
    {
        return single(hintsDirectory(version), "", ".hints");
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
        assertTrue("not an even number of hex digits: " + s, s.matches("([0-9a-fA-F]{2})+"));
        return Hex.hexToBytes(s);
    }
}
