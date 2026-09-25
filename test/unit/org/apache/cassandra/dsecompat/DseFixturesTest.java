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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.DseFixtures.Handshake;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Sanity checks of the DSE artefacts under {@code test/data/dse-compat}: every later compatibility
 * test relies on these files being what the README says they are.
 */
public class DseFixturesTest
{
    private static final byte[] HANDSHAKE_MAGIC = { (byte) 0xCA, 0x55, 0x2D, (byte) 0xFA };

    @Test
    public void nodeFilesAreMsgpackMaps() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            byte[] local = Files.readAllBytes(DseFixtures.nodesLocal(v));
            // map16 with 29 entries, as both versions write it
            assertEquals("map16 marker in " + v, (byte) 0xDE, local[0]);
            assertEquals(29, ((local[1] & 0xFF) << 8) | (local[2] & 0xFF));
            assertTrue(new String(local, java.nio.charset.StandardCharsets.ISO_8859_1).contains(v.releaseVersion));

            byte[] peers = Files.readAllBytes(DseFixtures.nodesPeers(v));
            // an array (fixarray) of map16 entries with 20 keys
            assertEquals("fixarray marker in " + v, 0x90, peers[0] & 0xF0);
            assertEquals((byte) 0xDE, peers[1]);
            assertEquals(20, ((peers[2] & 0xFF) << 8) | (peers[3] & 0xFF));
        }
        byte[] empty = Files.readAllBytes(DseFixtures.nodesPeersEmpty());
        assertArrayEquals(new byte[]{ (byte) 0x80 }, empty);
        assertTrue(new String(Files.readAllBytes(DseFixtures.nodesLocalAfterTruncate()),
                              java.nio.charset.StandardCharsets.ISO_8859_1).contains("truncated_at"));
    }

    @Test
    public void sstablesAreCompleteTrieBbSets() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            List<Path> components = DseFixtures.sstableComponents(v);
            List<String> names = components.stream().map(p -> p.getFileName().toString()).collect(java.util.stream.Collectors.toList());
            for (String required : new String[]{ "Data.db", "Partitions.db", "Rows.db", "Statistics.db", "Filter.db", "CompressionInfo.db", "Digest.crc32", "TOC.txt" })
                assertTrue(v + " lacks " + required, names.contains("bb-1-bti-" + required));
            // the SAI components: aa naming on 6.8 (SAI_...), ca naming on 6.9 (SAI+ca+...)
            String saiMarker = v == DseVersion.DSE_6_8_65 ? "bb-1-bti-SAI_t_v_sai_" : "bb-1-bti-SAI+ca+t_v_sai+";
            assertTrue(v + " lacks SAI components " + saiMarker, names.stream().anyMatch(n -> n.startsWith(saiMarker)));
            // the TOC lists every component present
            List<String> toc = Files.readAllLines(DseFixtures.sstableDirectory(v).resolve("bb-1-bti-TOC.txt"));
            for (String n : names)
                assertTrue(v + " TOC lacks " + n, toc.contains(n.substring("bb-1-bti-".length())));
        }
    }

    @Test
    public void handshakesCarryTheDseMagicAndRelativeVersion() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            List<Handshake> handshakes = DseFixtures.handshakes(v);
            assertEquals(2, handshakes.size());
            for (Handshake h : handshakes)
            {
                assertEquals(8, h.msg1.length);
                assertArrayEquals(HANDSHAKE_MAGIC, java.util.Arrays.copyOf(h.msg1, 4));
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
                assertNotNull(h.frame1);
            }
        }
    }

    @Test
    public void commitLogSegmentHasDseVersion680() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            Path dir = DseFixtures.ROOT.resolve("commitlog").resolve(v.dir);
            if (!Files.isDirectory(dir))
                continue; // the 6.9.26 segment arrives with the collector's next answer
            Path segment = DseFixtures.unpackCommitLogSegment(v, Files.createTempDirectory("dse-cl"));
            byte[] head = new byte[4];
            try (java.io.InputStream in = Files.newInputStream(segment))
            {
                assertEquals(4, in.read(head));
            }
            assertEquals("commit log version of " + v, 680, ByteBuffer.wrap(head).getInt());
        }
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
    public void hintsFileExistsPerVersion() throws IOException
    {
        for (DseVersion v : DseVersion.values())
        {
            Path dir = DseFixtures.ROOT.resolve("hints").resolve(v.dir);
            if (!Files.isDirectory(dir))
                continue; // see above
            Path hints = DseFixtures.hintsFile(v);
            assertTrue(Files.size(hints) > 0);
        }
    }
}
