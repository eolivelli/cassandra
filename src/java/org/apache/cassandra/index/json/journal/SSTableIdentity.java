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

package org.apache.cassandra.index.json.journal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.Hex;

/**
 * What the journal keeps of an sstable to know it again after a restart: its id, the length of its data file and a
 * check value, that of its digest component or, without one, a checksum of its statistics. A change of its metadata
 * in place changes none of them.
 */
public final class SSTableIdentity
{
    private static final Logger logger = LoggerFactory.getLogger(SSTableIdentity.class);

    private static final Map<Component, KnownSSTable.CheckKind> DIGESTS = new LinkedHashMap<>();

    static
    {
        DIGESTS.put(SSTableFormat.Components.DIGEST, KnownSSTable.CheckKind.DIGEST_CRC32);
        DIGESTS.put(SSTableFormat.Components.DIGEST_CRC32C, KnownSSTable.CheckKind.DIGEST_CRC32C);
        DIGESTS.put(SSTableFormat.Components.DIGEST_CRC64NVME, KnownSSTable.CheckKind.DIGEST_CRC64NVME);
    }

    private SSTableIdentity()
    {
    }

    /**
     * Reads the digest component of the sstable. One that cannot be read is replaced by the statistics: the sstable is
     * then taken for another one once its digest can be read again, and its ranges are built again.
     *
     * @param sstable under a reference, or new and not committed yet
     */
    public static KnownSSTable of(SSTableReader sstable)
    {
        KnownSSTable.CheckKind kind = KnownSSTable.CheckKind.STATISTICS;
        String check = null;
        for (Map.Entry<Component, KnownSSTable.CheckKind> digest : DIGESTS.entrySet())
        {
            if (check != null || !sstable.components().contains(digest.getKey()))
                continue;
            check = read(sstable, digest.getKey());
            if (check != null)
                kind = digest.getValue();
        }
        if (check == null)
        {
            ByteBuffer first = sstable.getFirst().getKey();
            ByteBuffer last = sstable.getLast().getKey();
            check = KnownSSTable.statisticsCheck(first, last, sstable.getMinTimestamp(), sstable.getMaxTimestamp(),
                                                 sstable.getTotalRows());
        }
        return new KnownSSTable(sstable.descriptor.id, sstable.onDiskLength(), CodedValue.of(kind), check,
                                sstable.getFirst().getToken(), sstable.getLast().getToken());
    }

    private static String read(SSTableReader sstable, Component digest)
    {
        Path file = sstable.descriptor.fileFor(digest).toPath();
        try
        {
            long size = Files.size(file);
            if (size > 0 && size <= KnownSSTable.MAX_CHECK_BYTES)
                return Hex.bytesToHex(Files.readAllBytes(file));
            logger.warn("The digest {} has {} bytes, the JSON index does not use it", file, size);
        }
        catch (IOException e)
        {
            logger.warn("The digest {} cannot be read, the JSON index does not use it", file, e);
        }
        return null;
    }
}
