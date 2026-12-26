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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.vint.VIntCoding;

/**
 * Sstables of one data directory that a truncate drops. Startup does not count the ids of a data directory that is
 * missing.
 */
public final class TruncatedSSTables extends JournalValue
{
    private final String dataDirectory;
    private final List<SSTableId> ids;

    /**
     * @param dataDirectory the data directory of the table where the sstables are, as the node configured it
     */
    public TruncatedSSTables(String dataDirectory, List<SSTableId> ids)
    {
        this.dataDirectory = Objects.requireNonNull(dataDirectory);
        this.ids = Ids.list(ids);
    }

    public String dataDirectory()
    {
        return dataDirectory;
    }

    public List<SSTableId> ids()
    {
        return ids;
    }

    /**
     * @return the ids in consecutive pieces of the same directory, each under this many bytes once serialized: one
     * item each in a checkpoint
     */
    List<TruncatedSSTables> split(int maxBytes)
    {
        int directoryBytes = dataDirectory.getBytes(StandardCharsets.UTF_8).length;
        // the directory, its length and that of the list
        long fixed = directoryBytes + VIntCoding.computeUnsignedVIntSize(directoryBytes) + 10;
        List<TruncatedSSTables> pieces = new ArrayList<>(1);
        int from = 0;
        long bytes = fixed;
        for (int i = 0; i < ids.size(); i++)
        {
            long idBytes = serializedSize(ids.get(i));
            if (bytes + idBytes > maxBytes && i > from)
            {
                pieces.add(new TruncatedSSTables(dataDirectory, ids.subList(from, i)));
                from = i;
                bytes = fixed;
            }
            bytes += idBytes;
        }
        pieces.add(from == 0 ? this : new TruncatedSSTables(dataDirectory, ids.subList(from, ids.size())));
        return pieces;
    }

    private static long serializedSize(SSTableId id)
    {
        int length = id instanceof UnknownSSTableId ? ((UnknownSSTableId) id).bytes().length : id.asBytes().remaining();
        // the kind, at most a byte for a known one, the length and the bytes
        int kind = id instanceof UnknownSSTableId
                   ? VIntCoding.computeUnsignedVIntSize(((UnknownSSTableId) id).kind())
                   : 1;
        return kind + VIntCoding.computeUnsignedVIntSize(length) + length;
    }

    /**
     * @return the ids of both, which are of the same directory
     */
    TruncatedSSTables join(TruncatedSSTables next)
    {
        if (!dataDirectory.equals(next.dataDirectory))
            throw new IllegalArgumentException("Two directories: " + dataDirectory + ", " + next.dataDirectory);
        List<SSTableId> all = new ArrayList<>(ids.size() + next.ids.size());
        all.addAll(ids);
        all.addAll(next.ids);
        return new TruncatedSSTables(dataDirectory, all);
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "dataDirectory", dataDirectory, "ids", ids };
    }
}
