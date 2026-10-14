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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.zip.CRC32;
import java.util.zip.GZIPInputStream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.DseFixtures.Handshake;
import org.apache.cassandra.utils.JsonUtils;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import static org.apache.cassandra.utils.FBUtilities.updateChecksumInt;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Sanity checks of the DSE artefacts under {@code test/data/dse-compat}: every later compatibility
 * test relies on these files being what the README says they are.
 */
public class DseFixturesTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private static final byte[] HANDSHAKE_MAGIC = { (byte) 0xCA, 0x55, 0x2D, (byte) 0xFA };

    /** The table truncated in {@code local-after-truncate}, and its record [timestamp ms, segment id, position]. */
    private static final String TRUNCATED_TABLE_ID = "467ee541-b828-11f1-9f9f-754297a7ef99";
    private static final byte[] TRUNCATION_RECORD = { (byte) 0x93,
                                                      (byte) 0xCF, 0, 0, 0x01, (byte) 0xA0, (byte) 0xD3, (byte) 0xF1, 0x31, 0x54,
                                                      (byte) 0xCF, 0, 0, 0x01, (byte) 0xA0, (byte) 0xD3, (byte) 0x96, 0x3B, 0x2D,
                                                      (byte) 0xCE, 0, 0x03, (byte) 0xDD, 0x35 };

    /** The 6.8.65 hints file name: target host id (peer 192.168.57.13) and timestamp, repeated in its header. */
    private static final UUID HINTS_HOST_ID = UUID.fromString("ed39c7b2-7f97-4a0a-91fc-71398afe1d12");
    private static final long HINTS_TIMESTAMP = 1790335633208L;
    /** Same for 6.9.26: the host id of the lab's third node, which is not in the 6.9.26 peers file (another cluster). */
    private static final UUID HINTS_HOST_ID_6_9_26 = UUID.fromString("ac3923c3-6b54-4752-af03-ff2831b62388");
    private static final long HINTS_TIMESTAMP_6_9_26 = 1790587137402L;
    /** A DSE hints file header: version, timestamp, host id, then the parameters length, a crc, "{}" and a crc. */
    private static final int HINTS_HEADER_SIZE = 4 + 8 + 16 + 4 + 4 + 2 + 4;

    /** The BASE_TIMESTAMP parameter of msg3 in the captures, by "&lt;version dir&gt; &lt;connecting node&gt;". */
    private static final Map<String, Long> BASE_TIMESTAMPS = ImmutableMap.of("dse-6.8.65 192.168.57.11", 1790330248545L,
                                                                             "dse-6.8.65 192.168.57.13", 1790330248556L,
                                                                             "dse-6.9.26 192.168.57.11", 1790332178054L,
                                                                             "dse-6.9.26 192.168.57.13", 1790332178066L);

    @Test
    public void nodeFilesAreMsgpackMaps() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            byte[] local = Files.readAllBytes(DseFixtures.nodesLocal(v));
            // map16 with 29 entries, as both versions write it
            assertEquals("map16 marker in " + v, (byte) 0xDE, local[0]);
            assertEquals(29, ((local[1] & 0xFF) << 8) | (local[2] & 0xFF));
            assertTrue(new String(local, StandardCharsets.ISO_8859_1).contains(v.releaseVersion));

            byte[] peers = Files.readAllBytes(DseFixtures.nodesPeers(v));
            // an array (fixarray) of map16 entries with 20 keys
            // fixarray of two peers (6.8.65, three-node lab) or one peer (6.9.26, two-node run of A28)
            assertEquals("fixarray marker in " + v, 0x90 | (v == DseVersion.DSE_6_8_65 ? 2 : 1), peers[0] & 0xFF);
            assertEquals((byte) 0xDE, peers[1]);
            assertEquals(20, ((peers[2] & 0xFF) << 8) | (peers[3] & 0xFF));
        }
        byte[] empty = Files.readAllBytes(DseFixtures.nodesPeersEmpty());
        assertArrayEquals(new byte[]{ (byte) 0x80 }, empty);

        // the truncation record: the table id string as key, [1790262194516, 1790256233261, 253237] as value
        String afterTruncate = new String(Files.readAllBytes(DseFixtures.nodesLocalAfterTruncate()), StandardCharsets.ISO_8859_1);
        String plain = new String(Files.readAllBytes(DseFixtures.nodesLocal(DseVersion.DSE_6_9_26)), StandardCharsets.ISO_8859_1);
        byte[] key = TRUNCATED_TABLE_ID.getBytes(StandardCharsets.ISO_8859_1);
        byte[] str8Key = new byte[2 + key.length];
        str8Key[0] = (byte) 0xD9;
        str8Key[1] = (byte) key.length;
        System.arraycopy(key, 0, str8Key, 2, key.length);
        String entry = new String(str8Key, StandardCharsets.ISO_8859_1) + new String(TRUNCATION_RECORD, StandardCharsets.ISO_8859_1);
        assertTrue(afterTruncate.contains(entry));
        assertFalse(plain.contains(TRUNCATED_TABLE_ID));
        // in the plain file the key (fixstr of 12 characters) is followed by the empty map
        assertTrue(plain.contains("¬truncated_at\u0080"));
    }

    /**
     * The nodes files of the two-data-center cluster (A49): sizes as the README gives them, a 29-key map in {@code local},
     * an array of five 20-key maps in {@code peers}, and the local files of the mixed phase byte for byte those taken
     * while every node ran DSE.
     */
    @Test
    public void twoDataCenterNodeFilesAreWhatTheReadmeSays() throws IOException
    {
        for (int node = 1; node <= DseFixtures.TWO_DC_NODES; node++)
        {
            Path directory = DseFixtures.nodesDirectoryTwoDataCenters(node);
            assertTwoDcNodeFiles(directory, 2381);
            assertTrue(new String(Files.readAllBytes(directory.resolve("local")), StandardCharsets.ISO_8859_1)
                       .contains(DseVersion.DSE_6_9_26.releaseVersion));
        }
        assertTwoDcNodeFiles(DseFixtures.nodesDirectoryTwoDataCentersMixed(1), 2396);
        assertTwoDcNodeFiles(DseFixtures.nodesDirectoryTwoDataCentersMixed(4), 2391);
        for (int node : new int[]{ 1, 4 })
            assertArrayEquals("local of node " + node,
                              Files.readAllBytes(DseFixtures.nodesDirectoryTwoDataCenters(node).resolve("local")),
                              Files.readAllBytes(DseFixtures.nodesDirectoryTwoDataCentersMixed(node).resolve("local")));
    }

    private static void assertTwoDcNodeFiles(Path directory, int peersSize) throws IOException
    {
        ObjectMapper msgpack = new ObjectMapper(new MessagePackFactory()); // checkstyle: permit this instantiation
        byte[] local = Files.readAllBytes(directory.resolve("local"));
        assertEquals("size of local in " + directory, 728, local.length);
        assertEquals("map16 marker in " + directory, (byte) 0xDE, local[0]);
        JsonNode localMap = msgpack.readTree(local);
        assertTrue(localMap.isObject());
        assertEquals("keys of local in " + directory, 29, localMap.size());
        byte[] peers = Files.readAllBytes(directory.resolve("peers"));
        assertEquals("size of peers in " + directory, peersSize, peers.length);
        assertEquals("fixarray of five peers in " + directory, 0x95, peers[0] & 0xFF);
        JsonNode peersArray = msgpack.readTree(peers);
        assertTrue(peersArray.isArray());
        assertEquals("peers in " + directory, 5, peersArray.size());
        for (JsonNode peer : peersArray)
            assertEquals("keys of a peer in " + directory, 20, peer.size());
    }

    @Test
    public void sstablesAreCompleteTrieBbSets() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            List<Path> components = DseFixtures.sstableComponents(v);
            List<String> names = components.stream().map(p -> p.getFileName().toString()).collect(Collectors.toList());
            for (String required : new String[]{ "Data.db", "Partitions.db", "Rows.db", "Statistics.db", "Filter.db", "CompressionInfo.db", "Digest.crc32", "TOC.txt" })
                assertTrue(v + " lacks " + required, names.contains("bb-1-bti-" + required));
            // the SAI components: aa naming on 6.8 (SAI_...), ca naming on 6.9 (SAI+ca+...)
            String saiMarker = v == DseVersion.DSE_6_8_65 ? "bb-1-bti-SAI_t_v_sai_" : "bb-1-bti-SAI+ca+t_v_sai+";
            assertTrue(v + " lacks SAI components " + saiMarker, names.stream().anyMatch(n -> n.startsWith(saiMarker)));
            // the TOC lists exactly the components present
            List<String> toc = Files.readAllLines(DseFixtures.sstableDirectory(v).resolve("bb-1-bti-TOC.txt"));
            for (String n : names)
                assertTrue(v + " TOC lacks " + n, toc.contains(n.substring("bb-1-bti-".length())));
            for (String entry : toc)
                assertTrue(v + " TOC lists missing component " + entry, names.contains("bb-1-bti-" + entry));
        }
        assertEquals(DseFixtures.COLLECTION_TABLE_COUNT_STAR,
                     DseFixtures.COLLECTION_TABLE_LIVE_REGULAR_ROWS + DseFixtures.COLLECTION_TABLE_STATIC_ONLY_PARTITIONS);
    }

    @Test
    public void viewFixtureIsWhatTheReadmeSays() throws IOException
    {
        for (List<Path> components : Arrays.asList(DseFixtures.viewSSTableComponents(), DseFixtures.viewBaseSSTableComponents()))
        {
            Path dir = components.get(0).getParent();
            List<String> names = components.stream().map(p -> p.getFileName().toString().substring("bb-1-bti-".length())).collect(Collectors.toList());
            List<String> toc = Files.readAllLines(dir.resolve("bb-1-bti-TOC.txt"));
            assertEquals(dir + ": TOC and files", names.stream().sorted().collect(Collectors.toList()), toc.stream().sorted().collect(Collectors.toList()));
        }

        // DSE's own dump of the view sstable: every row has a primary key liveness and one cell of the hidden column
        // .v, empty, with the row's timestamp (sstabledump omits a cell timestamp equal to the row's) and no TTL or
        // deletion; the rows are the ones, in the order, DSE answered for SELECT *
        JsonNode dump;
        try (InputStream in = new GZIPInputStream(Files.newInputStream(DseFixtures.viewSSTableDump())))
        {
            dump = JsonUtils.JSON_OBJECT_MAPPER.readTree(in);
        }
        List<String> dumped = new ArrayList<>();
        for (JsonNode partition : dump)
        {
            String v = partition.get("partition").get("key").get(0).asText();
            for (JsonNode row : partition.get("rows"))
            {
                assertEquals("row", row.get("type").asText());
                assertTrue(row.toString(), row.get("liveness_info").has("tstamp"));
                assertFalse(row.toString(), row.get("liveness_info").has("ttl"));
                assertFalse(row.toString(), row.has("deletion_info"));
                JsonNode cells = row.get("cells");
                assertEquals(row.toString(), 1, cells.size());
                JsonNode cell = cells.get(0);
                assertEquals("\".v\"", cell.get("name").asText());
                assertEquals("", cell.get("value").asText());
                assertEquals(row.toString(), 2, cell.size());
                dumped.add(v + ',' + row.get("clustering").get(0).asInt() + ',' + row.get("clustering").get(1).asInt());
            }
        }
        List<String> answered = DseFixtures.viewSelectStar().stream().map(r -> r[0] + "," + r[1] + ',' + r[2]).collect(Collectors.toList());
        assertEquals(5000, answered.size());
        assertEquals(answered, dumped);
    }

    @Test
    public void dse6926PaxosSSTableIsWhatTheReadmeSays() throws IOException
    {
        List<Path> components = DseFixtures.dse6926PaxosSSTableComponents();
        Path dir = DseFixtures.dse6926PaxosSSTableDirectory();
        List<String> names = components.stream().map(p -> p.getFileName().toString().substring("bb-4-bti-".length())).sorted().collect(Collectors.toList());
        List<String> toc = Files.readAllLines(dir.resolve("bb-4-bti-TOC.txt")).stream().sorted().collect(Collectors.toList());
        assertEquals(dir + ": TOC and files", names, toc);
        // Digest.crc32 holds the CRC32 of Data.db in decimal
        CRC32 crc = new CRC32();
        crc.update(Files.readAllBytes(dir.resolve("bb-4-bti-Data.db")));
        String digest = new String(Files.readAllBytes(dir.resolve("bb-4-bti-Digest.crc32")), StandardCharsets.US_ASCII).trim();
        assertEquals("1808493471", digest);
        assertEquals(Long.parseLong(digest), crc.getValue());
    }

    @Test
    public void handshakesCarryTheDseMagicAndRelativeVersion() throws IOException
    {
        byte[] baseTimestamp = "BASE_TIMESTAMP".getBytes(StandardCharsets.US_ASCII);
        for (DseVersion v : DseVersion.values())
        {
            List<Handshake> handshakes = DseFixtures.handshakes(v);
            assertEquals(2, handshakes.size());
            for (Handshake h : handshakes)
            {
                assertEquals(8, h.msg1.length);
                assertArrayEquals(HANDSHAKE_MAGIC, Arrays.copyOf(h.msg1, 4));
                // flags: relative version in bits 24-31, 0xFF in bits 8-15 (A12)
                int flags = ByteBuffer.wrap(h.msg1, 4, 4).getInt();
                assertEquals(v.relativeMessagingVersion, flags >>> 24);
                assertEquals(0xFF, (flags >>> 8) & 0xFF);
                // msg2: relative << 8 as a 4-byte int
                assertEquals(4, h.msg2.length);
                assertEquals(v.relativeMessagingVersion << 8, ByteBuffer.wrap(h.msg2).getInt());
                // msg3 repeats the version, then a 1-byte-length IPv4 address of the client
                assertEquals(v.relativeMessagingVersion << 8, ByteBuffer.wrap(h.msg3, 0, 4).getInt());
                assertEquals(4, h.msg3[4]);
                String address = (h.msg3[5] & 0xFF) + "." + (h.msg3[6] & 0xFF) + "." + (h.msg3[7] & 0xFF) + "." + (h.msg3[8] & 0xFF);
                assertEquals(h.client, address);
                // then the parameter block: 02, 000e "BASE_TIMESTAMP", 10, an 8-byte millisecond timestamp
                assertEquals(9 + 1 + 2 + baseTimestamp.length + 1 + 8, h.msg3.length);
                ByteBuffer params = ByteBuffer.wrap(h.msg3, 9, h.msg3.length - 9);
                assertEquals(0x02, params.get());
                assertEquals(baseTimestamp.length, params.getShort());
                byte[] name = new byte[baseTimestamp.length];
                params.get(name);
                assertArrayEquals(baseTimestamp, name);
                assertEquals(0x10, params.get());
                assertEquals("BASE_TIMESTAMP of " + h.client + " in " + v, (long) BASE_TIMESTAMPS.get(v.dir + ' ' + h.client), params.getLong());
                // frame1 is exactly one frame: a 4-byte length and that many bytes, a gossip SYN of the lab cluster
                assertEquals(4 + ByteBuffer.wrap(h.frame1).getInt(), h.frame1.length);
                String frame = new String(h.frame1, StandardCharsets.ISO_8859_1);
                assertTrue(frame.contains("\u0000\u0007dse-lab"));
                assertTrue(frame.contains("org.apache.cassandra.dht.Murmur3Partitioner"));
            }
        }
    }

    @Test
    public void commitLogSegmentOf6865HasDseVersion680() throws IOException
    {
        assertTrue(Files.isDirectory(DseFixtures.commitLogDirectory(DseVersion.DSE_6_8_65)));
        assertCommitLogVersion680(DseVersion.DSE_6_8_65);
    }

    @Test
    public void gossipStatesOfTheCapturedNode() throws IOException
    {
        List<DseFixtures.GossipState> states = DseFixtures.gossipStates(DseVersion.DSE_6_9_26);
        assertEquals(18, states.size());
        assertTrue(states.stream().anyMatch(s -> s.name.equals("NET_VERSION") && s.value.equals("1536")));
        assertTrue(states.stream().anyMatch(s -> s.name.equals("RELEASE_VERSION") && s.value.equals(DseVersion.DSE_6_9_26.releaseVersion)));
        assertTrue(states.stream().anyMatch(s -> s.name.equals("DSE_GOSSIP_STATE") && s.value.contains("\"dse_version\":\"6.9.26\"")));
    }

    @Test
    public void commitLogSegmentOf6926HasDseVersion680() throws IOException
    {
        assertTrue(Files.isDirectory(DseFixtures.commitLogDirectory(DseVersion.DSE_6_9_26)));
        assertCommitLogVersion680(DseVersion.DSE_6_9_26);
    }

    private static void assertCommitLogVersion680(DseVersion v) throws IOException
    {
        // the version and the segment id that start the uncompressed segment, read straight from the gzip stream
        byte[] head = new byte[12];
        try (InputStream in = DseFixtures.openCommitLogSegment(v))
        {
            assertEquals(12, in.readNBytes(head, 0, 12));
        }
        ByteBuffer header = ByteBuffer.wrap(head);
        assertEquals("commit log version of " + v, 680, header.getInt());
        // CommitLog-680-<id>.log.gz
        String name = DseFixtures.commitLogSegmentGz(v).getFileName().toString();
        long id = Long.parseLong(name.substring("CommitLog-680-".length(), name.length() - ".log.gz".length()));
        assertEquals("segment id of " + v, id, header.getLong());
    }

    @Test
    public void hintsFileHeaderMatchesItsName() throws IOException
    {
        assertHintsHeader(DseVersion.DSE_6_8_65, HINTS_HOST_ID, HINTS_TIMESTAMP);

        // the host id is the one of a peer in the 6.8.65 peers file (msgpack [int64 msb, int64 lsb])
        ByteBuffer hostId = ByteBuffer.allocate(19);
        hostId.put((byte) 0x92).put((byte) 0xD3).putLong(HINTS_HOST_ID.getMostSignificantBits())
              .put((byte) 0xD3).putLong(HINTS_HOST_ID.getLeastSignificantBits());
        String peers = new String(Files.readAllBytes(DseFixtures.nodesPeers(DseVersion.DSE_6_8_65)), StandardCharsets.ISO_8859_1);
        assertTrue(peers.contains(new String(hostId.array(), StandardCharsets.ISO_8859_1)));
    }

    @Test
    public void hintsFileHeaderOf6926MatchesItsName() throws IOException
    {
        assertHintsHeader(DseVersion.DSE_6_9_26, HINTS_HOST_ID_6_9_26, HINTS_TIMESTAMP_6_9_26);
    }

    private static void assertHintsHeader(DseVersion v, UUID hostId, long timestamp) throws IOException
    {
        assertTrue(Files.isDirectory(DseFixtures.hintsDirectory(v)));
        Path hints = DseFixtures.hintsFile(v);
        assertEquals(hostId + "-" + timestamp + "-v1.hints", hints.getFileName().toString());
        ByteBuffer header = ByteBuffer.wrap(Files.readAllBytes(hints), 0, HINTS_HEADER_SIZE);
        // 0xFFFFFFFF, not a Cassandra hints descriptor version
        assertEquals("hints descriptor version of " + v, 0xFFFFFFFF, header.getInt());
        // the timestamp and the host id of the file name
        assertEquals(timestamp, header.getLong());
        assertEquals(hostId, new UUID(header.getLong(), header.getLong()));
        // the parameters: length 2, crc, "{}", crc
        assertEquals(2, header.getInt());
        // the two crcs are those of Cassandra's HintsDescriptor: CRC32 over the fields above, each long fed as its low
        // then its high 32 bits, then continued over the parameters
        CRC32 crc = new CRC32();
        updateChecksumInt(crc, 0xFFFFFFFF);
        for (long l : new long[]{ timestamp, hostId.getMostSignificantBits(), hostId.getLeastSignificantBits() })
        {
            updateChecksumInt(crc, (int) l);
            updateChecksumInt(crc, (int) (l >>> 32));
        }
        updateChecksumInt(crc, 2);
        assertEquals("crc of the fixed fields of the hints header of " + v, (int) crc.getValue(), header.getInt());
        assertEquals('{', header.get());
        assertEquals('}', header.get());
        crc.update(new byte[]{ '{', '}' });
        assertEquals("crc of the hints header of " + v, (int) crc.getValue(), header.getInt());
        assertFalse(header.hasRemaining());
    }

    /**
     * The records of both hints files check out against their CRC32s to the last byte of the file (see
     * {@link DseFixtures#hintsRecords}), and the hints are for the fixture table and for the permissions DSE grants on
     * it (and, on 6.8.65, for DSE's nodesync table). How many there are is not pinned: the 6.9.26 file holds the hints
     * of two runs of the fixture playbook.
     */
    @Test
    public void hintsRecordsAreFramedWithCrc32() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            Map<UUID, List<byte[]>> byTable = hintsByFirstTable(v);
            UUID fixtureTable = DseFixtures.fixtureTableId(v);
            Set<UUID> expected = v == DseVersion.DSE_6_8_65
                                 ? ImmutableSet.of(fixtureTable, DseFixtures.ROLE_PERMISSIONS_TABLE_ID, DseFixtures.NODESYNC_STATUS_TABLE_ID)
                                 : ImmutableSet.of(fixtureTable, DseFixtures.ROLE_PERMISSIONS_TABLE_ID);
            assertEquals("tables hinted in " + v, expected, byTable.keySet());

            // values of partition 25 (row ck2) and of the two rows of partition 100, as the playbook wrote them
            String fixtureHints = byTable.get(fixtureTable).stream()
                                         .map(b -> new String(b, StandardCharsets.ISO_8859_1))
                                         .collect(Collectors.joining());
            for (String value : new String[]{ "Street25", "Avenue25", "tuple25", "val50", "val199", "val200" })
                assertTrue(v + " hints lack " + value, fixtureHints.contains(value));
        }
    }

    /**
     * {@link DseFixtures#writeDseHintsFile} with the host id and timestamp of a fixture file gives back its bytes, but for
     * the creation time of every hint and the two CRC32s of every record: the header (with its two CRC32s) is DSE's own.
     */
    @Test
    public void writtenDseHintsFileIsTheFixtureButForTheCreationTimes() throws IOException
    {
        long creationTime = 1790400000000L;
        for (DseVersion v : DseVersion.values())
        {
            UUID hostId = v == DseVersion.DSE_6_8_65 ? HINTS_HOST_ID : HINTS_HOST_ID_6_9_26;
            long timestamp = v == DseVersion.DSE_6_8_65 ? HINTS_TIMESTAMP : HINTS_TIMESTAMP_6_9_26;
            Path written = DseFixtures.writeDseHintsFile(v, folder.newFolder().toPath(), hostId, timestamp, creationTime);
            assertEquals(DseFixtures.hintsFile(v).getFileName(), written.getFileName());

            byte[] fixture = Files.readAllBytes(DseFixtures.hintsFile(v));
            byte[] bytes = Files.readAllBytes(written);
            assertEquals("size of the file written for " + v, fixture.length, bytes.length);
            assertArrayEquals("header of the file written for " + v, Arrays.copyOf(fixture, HINTS_HEADER_SIZE), Arrays.copyOf(bytes, HINTS_HEADER_SIZE));

            // hintsRecords checks both CRC32s of every record
            List<byte[]> original = DseFixtures.hintsRecords(v);
            List<byte[]> rewritten = DseFixtures.hintsRecords(written);
            assertEquals(original.size(), rewritten.size());
            for (int i = 0; i < original.size(); i++)
            {
                assertEquals(creationTime, ByteBuffer.wrap(rewritten.get(i)).getLong(0));
                assertArrayEquals("hint " + i + " of " + v + " past its creation time",
                                  Arrays.copyOfRange(original.get(i), Long.BYTES, original.get(i).length),
                                  Arrays.copyOfRange(rewritten.get(i), Long.BYTES, rewritten.get(i).length));
            }
        }
    }

    /** Groups the hints of a DSE hints file by the table id of their partition update. */
    private static Map<UUID, List<byte[]>> hintsByFirstTable(DseVersion v) throws IOException
    {
        Map<UUID, List<byte[]>> byTable = new HashMap<>();
        for (byte[] hint : DseFixtures.hintsRecords(v))
            byTable.computeIfAbsent(DseFixtures.hintTableId(hint), k -> new ArrayList<>()).add(hint);
        return byTable;
    }

    /** A hints file cut inside a record fails with the offset of that record, whether cut in its size or in its hint. */
    @Test
    public void aCutHintsFileFailsWithTheOffsetOfTheRecord() throws IOException
    {
        byte[] bytes = Files.readAllBytes(DseFixtures.hintsFile(DseVersion.DSE_6_9_26));
        // the second record starts after the 42-byte header and the first record (size, crc, hint, crc)
        int second = HINTS_HEADER_SIZE + 4 + 4 + DseFixtures.hintsRecords(DseVersion.DSE_6_9_26).get(0).length + 4;
        assertCutFails(Arrays.copyOf(bytes, second + 2), "hints record at " + second + " in ", " truncated in its size");
        assertCutFails(Arrays.copyOf(bytes, second + 8 + 10), "hints record at " + second + " in ", " truncated in its hint");
    }

    private void assertCutFails(byte[] cut, String prefix, String suffix) throws IOException
    {
        Path file = folder.newFile().toPath();
        Files.write(file, cut);
        AssertionError failure = null;
        try
        {
            DseFixtures.hintsRecords(file);
        }
        catch (AssertionError e)
        {
            failure = e;
        }
        assertNotNull("a hints file cut at " + cut.length + " was read", failure);
        assertTrue(failure.getMessage(), failure.getMessage().startsWith(prefix) && failure.getMessage().contains(suffix));
    }
}
