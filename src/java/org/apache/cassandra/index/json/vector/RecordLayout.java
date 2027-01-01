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
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.function.IntPredicate;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.PageAlignment;
import io.github.jbellis.jvector.graph.disk.feature.SeparatedFeature;

/**
 * Where the records of the nodes are in a graph file: in groups of whole pages when the file is aligned, else one after
 * the other. A record has the number of its node, {@link #NO_NODE} for an ordinal without one, then the stored vector of
 * the ordinal, then what belongs to the node: the codes of the neighbours, if any, and the neighbours.
 * <p>
 * jvector does not tell: its {@code L0Layout} and the offset of the first record are not public. They follow from what
 * is: the features, the degree, and the position to which a view seeks for a feature of a node. This is done once, when
 * the segment is written; then the manifest has the numbers.
 */
final class RecordLayout
{
    /** What a record has as its node when the ordinal has none. */
    static final int NO_NODE = -1;

    final long firstRecord;
    final int recordBytes;
    final int recordsPerGroup;
    final int groupBytes;
    /** The number of records. */
    final int size;

    RecordLayout(long firstRecord, int recordBytes, int recordsPerGroup, int groupBytes, int size)
    {
        this.firstRecord = firstRecord;
        this.recordBytes = recordBytes;
        this.recordsPerGroup = recordsPerGroup;
        this.groupBytes = groupBytes;
        this.size = size;
    }

    static RecordLayout of(OnDiskGraphIndex graph) throws IOException
    {
        int inlineBytes = 0;
        FeatureId vector = null;
        for (Map.Entry<FeatureId, ? extends Feature> feature : graph.getFeatures().entrySet())
        {
            FeatureId id = feature.getKey();
            if (feature.getValue() instanceof SeparatedFeature || id.isHeaderOnly())
                continue;
            if (inlineBytes == 0 && (id == FeatureId.NVQ_VECTORS || id == FeatureId.INLINE_VECTORS))
                vector = id;
            inlineBytes += feature.getValue().featureSize();
        }
        if (vector == null)
            throw new CorruptVectorFileException("The records of the graph do not begin with their vectors");
        // the node, the features, the number of neighbours, the neighbours
        int recordBytes = Integer.BYTES + inlineBytes + Integer.BYTES + graph.getDegree(0) * Integer.BYTES;

        int recordsPerGroup = 1;
        int groupBytes = recordBytes;
        PageAlignment alignment = (PageAlignment) graph.getFeatures().get(FeatureId.PAGE_ALIGNMENT);
        if (alignment != null)
        {
            int page = alignment.pageBytes();
            recordsPerGroup = Math.max(1, page / recordBytes);
            groupBytes = (recordBytes + page - 1) / page * page;
        }

        try (OnDiskGraphIndex.View view = graph.getView())
        {
            long firstRecord = position(view, 0, vector) - Integer.BYTES;
            RecordLayout layout = new RecordLayout(firstRecord, recordBytes, recordsPerGroup, groupBytes,
                                                   graph.getIdUpperBound());
            for (int i = 0; i < layout.samples(); i++)
            {
                int ordinal = layout.sample(i);
                if (position(view, ordinal, vector) != layout.storedVector(ordinal))
                    throw new CorruptVectorFileException("The record of vector " + ordinal + " is not where it is expected");
            }
            return layout;
        }
    }

    private static long position(OnDiskGraphIndex.View view, int ordinal, FeatureId feature) throws IOException
    {
        return view.featureReaderForNode(ordinal, feature).getPosition();
    }

    /** The records of the first group, the first of the next one and the last tell every distance. */
    private int samples()
    {
        return Math.min(recordsPerGroup + 1, size) + 1;
    }

    private int sample(int i)
    {
        return i < samples() - 1 ? i : size - 1;
    }

    /**
     * Reads the nodes of a few records.
     *
     * @param hasNode by ordinal
     */
    void check(ReadFile file, IntPredicate hasNode) throws IOException
    {
        ByteBuffer node = ByteBuffer.allocate(Integer.BYTES);
        for (int i = 0; i < samples(); i++)
        {
            int ordinal = sample(i);
            node.clear();
            file.readFully(node, start(ordinal));
            checkNode(node.getInt(0), hasNode.test(ordinal) ? ordinal : NO_NODE);
        }
    }

    static void checkNode(int found, long expected) throws IOException
    {
        if (found != expected)
            throw new CorruptVectorFileException("The record of node " + expected + " is that of " + found);
    }

    long start(long ordinal)
    {
        return firstRecord + ordinal / recordsPerGroup * groupBytes + ordinal % recordsPerGroup * recordBytes;
    }

    /** @return the position of the stored vector of the ordinal */
    long storedVector(long ordinal)
    {
        return start(ordinal) + Integer.BYTES;
    }

    /** @return the end of the last record */
    long end()
    {
        return start(size - 1) + recordBytes;
    }

    /** @return the ordinal whose record has the position, -1 for none */
    long ordinalAt(long position)
    {
        long offset = position - firstRecord;
        if (offset < 0)
            return -1;
        long inGroup = offset % groupBytes / recordBytes;
        long ordinal = offset / groupBytes * recordsPerGroup + inGroup;
        return inGroup < recordsPerGroup && ordinal < size ? ordinal : -1;
    }

    @Override
    public boolean equals(Object other)
    {
        if (!(other instanceof RecordLayout))
            return false;
        RecordLayout layout = (RecordLayout) other;
        return firstRecord == layout.firstRecord && recordBytes == layout.recordBytes
               && recordsPerGroup == layout.recordsPerGroup && groupBytes == layout.groupBytes && size == layout.size;
    }

    @Override
    public int hashCode()
    {
        return Long.hashCode(firstRecord) + 31 * recordBytes + size;
    }

    @Override
    public String toString()
    {
        return size + " records of " + recordBytes + " bytes from " + firstRecord + ", " + recordsPerGroup + " in "
               + groupBytes + " bytes";
    }
}
