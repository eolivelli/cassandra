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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.Objects;
import java.util.function.IntPredicate;

/**
 * The vectors of a segment that share a graph node. All numbers are big endian and have four bytes:
 * <pre>
 * the number of the lists, L, and of the entries of all of them, E
 * L ordinals, ascending: the node of each list
 * L ends: where the entries of each list end, the first list beginning at 0
 * E entries: the ordinals of the vectors of the lists; the highest bit is set for the first of each run
 * E - L ordinals, ascending: the vectors without a node of their own
 * E - L numbers: the list of each of them
 * </pre>
 * They take 12 bytes for each vector without a node, and 12 for each list. A run is a part of a list whose vectors have
 * the same bytes, in the order of token then key bytes. The order of the runs of a list has no meaning.
 */
public final class SharedNodes
{
    private static final long NODES_START = VectorFileHeader.BYTES + 2L * Integer.BYTES;

    private final MappedFile file;
    private final int lists;
    private final int entries;
    private final long endsStart;
    private final long entriesStart;
    private final long withoutNodeStart;
    private final long listsStart;

    private SharedNodes(MappedFile file, int lists, int entries)
    {
        this.file = file;
        this.lists = lists;
        this.entries = entries;
        this.endsStart = NODES_START + lists * (long) Integer.BYTES;
        this.entriesStart = endsStart + lists * (long) Integer.BYTES;
        this.withoutNodeStart = entriesStart + entries * (long) Integer.BYTES;
        this.listsStart = withoutNodeStart + (entries - lists) * (long) Integer.BYTES;
    }

    static void write(VectorFileWriter out, SharedNodeLists shared) throws IOException
    {
        int lists = shared.nodes.size();
        int entries = shared.entries.size();
        out.writeInt(lists);
        out.writeInt(entries);
        for (int i = 0; i < lists; i++)
            out.writeInt(shared.nodes.get(i));
        for (int i = 0; i < lists; i++)
            out.writeInt(shared.ends.get(i));
        IntPieces listOf = new IntPieces(shared.highest() + 1);
        int list = 0;
        for (int i = 0; i < entries; i++)
        {
            if (i == shared.ends.get(list))
                list++;
            int entry = shared.entries.get(i);
            out.writeInt(entry);
            listOf.set(entry & ~SharedNodeLists.RUN, list);
        }
        BitSet withoutNode = shared.withoutNode();
        for (int i = withoutNode.nextSetBit(0); i >= 0; i = withoutNode.nextSetBit(i + 1))
            out.writeInt(i);
        for (int i = withoutNode.nextSetBit(0); i >= 0; i = withoutNode.nextSetBit(i + 1))
            out.writeInt(listOf.get(i));
    }

    /** The checksum of the file must have been checked. */
    static SharedNodes open(ReadFile source) throws IOException
    {
        Path path = source.path();
        MappedFile file = new MappedFile(source);
        try
        {
            if (file.length() < NODES_START)
                throw new CorruptVectorFileException(path + " ends before its first list");
            int lists = file.getInt(VectorFileHeader.BYTES);
            int entries = file.getInt(VectorFileHeader.BYTES + Integer.BYTES);
            if (lists <= 0 || entries < 2L * lists || file.length() != NODES_START + 3L * entries * Integer.BYTES)
                throw new CorruptVectorFileException(path + " has " + file.length() + " bytes, which are not " + lists
                                                     + " lists with " + entries + " entries");
            return new SharedNodes(file, lists, entries);
        }
        catch (IOException | RuntimeException | Error e)
        {
            file.close();
            throw e;
        }
    }

    MappedFile file()
    {
        return file;
    }

    /** @return the number of nodes that several vectors share, each of which has a list */
    public int lists()
    {
        return lists;
    }

    /** @return the number of vectors without a node of their own */
    public int vectorsWithoutNode()
    {
        return entries - lists;
    }

    /** @return the ordinal of the vector that has the node of the list */
    public int node(int list)
    {
        return number(NODES_START, Objects.checkIndex(list, lists));
    }

    /** @return the first entry of the list */
    public int start(int list)
    {
        return Objects.checkIndex(list, lists) == 0 ? 0 : number(endsStart, list - 1);
    }

    /** @return the entry after the last one of the list */
    public int end(int list)
    {
        return number(endsStart, Objects.checkIndex(list, lists));
    }

    /** @return the ordinal of the vector of the entry */
    public int ordinal(int entry)
    {
        return number(entriesStart, Objects.checkIndex(entry, entries)) & ~SharedNodeLists.RUN;
    }

    /** @return whether the bytes of the vector are others than those of the one before it, or it is the first of a list */
    public boolean startsRun(int entry)
    {
        return number(entriesStart, Objects.checkIndex(entry, entries)) < 0;
    }

    /** @return the list of the node, -1 when only its own vector has it */
    public int listOfNode(int node)
    {
        return find(NODES_START, lists, node);
    }

    /** @return a vector with the same bytes as that of the node of the list, -1 when all of these are damaged */
    int equalToNode(int list, IntPredicate isDamaged)
    {
        int node = node(list);
        boolean isRunOfNode = false;
        int other = -1;
        for (int entry = start(list); entry < end(list); entry++)
        {
            if (startsRun(entry))
            {
                if (isRunOfNode)
                    return -1;
                other = -1;
            }
            int ordinal = ordinal(entry);
            if (ordinal == node)
                isRunOfNode = true;
            else if (other < 0 && !isDamaged.test(ordinal))
                other = ordinal;
            if (isRunOfNode && other >= 0)
                return other;
        }
        return -1;
    }

    /** @return the node of a vector without one of its own, the ordinal itself for every other vector */
    public int nodeOf(int ordinal)
    {
        int index = find(withoutNodeStart, entries - lists, ordinal);
        return index < 0 ? ordinal : node(number(listsStart, index));
    }

    private int number(long start, int index)
    {
        return file.getInt(start + index * (long) Integer.BYTES);
    }

    /** @return the index of the number in an ascending part of the file, -1 when it is absent */
    private int find(long start, int count, int value)
    {
        int low = 0;
        int high = count - 1;
        while (low <= high)
        {
            int middle = low + high >>> 1;
            int found = number(start, middle);
            if (found == value)
                return middle;
            if (found < value)
                low = middle + 1;
            else
                high = middle - 1;
        }
        return -1;
    }
}
