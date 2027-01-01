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
import java.util.Map;

import io.github.jbellis.jvector.disk.RandomAccessReader;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.PageAlignment;
import io.github.jbellis.jvector.graph.disk.feature.SeparatedFeature;

/**
 * Where the records of the nodes are in a graph file. jvector does not tell: its {@code L0Layout} and the offset of the
 * first record are not public. They follow from what is: the features, the degree, and the position to which a view
 * seeks for a feature of a node.
 */
final class RecordLayout
{
    final int recordBytes;
    private final long firstRecord;
    private final int recordsPerGroup;
    private final int groupBytes;
    private final int nodes;

    /**
     * @param inline a feature that every record has
     */
    RecordLayout(OnDiskGraphIndex graph, FeatureId inline) throws IOException
    {
        int inlineBytes = 0;
        for (Map.Entry<FeatureId, ? extends Feature> feature : graph.getFeatures().entrySet())
        {
            if (!(feature.getValue() instanceof SeparatedFeature) && !feature.getKey().isHeaderOnly())
                inlineBytes += feature.getValue().featureSize();
        }
        // the node, the features, the number of neighbours, the neighbours
        recordBytes = Integer.BYTES + inlineBytes + Integer.BYTES + graph.getDegree(0) * Integer.BYTES;
        nodes = graph.getIdUpperBound();

        PageAlignment alignment = (PageAlignment) graph.getFeatures().get(FeatureId.PAGE_ALIGNMENT);
        if (alignment == null)
        {
            recordsPerGroup = 1;
            groupBytes = recordBytes;
        }
        else
        {
            int page = alignment.pageBytes();
            recordsPerGroup = Math.max(1, page / recordBytes);
            groupBytes = (recordBytes + page - 1) / page * page;
        }

        try (OnDiskGraphIndex.View view = graph.getView())
        {
            // the list of the neighbours ends the record
            RandomAccessReader reader = view.featureReaderForNode(0, inline);
            int neighbours = view.getNeighborsIterator(0, 0).size();
            firstRecord = reader.getPosition() + (graph.getDegree(0) - neighbours) * (long) Integer.BYTES - recordBytes;
            long toFeature = position(view, 0, inline) - firstRecord;
            // the distance of the records in a group, that of the groups, and the end
            for (int node = 1; node <= Math.min(recordsPerGroup, nodes - 1); node++)
                check(view, node, inline, toFeature);
            check(view, nodes - 1, inline, toFeature);
        }
    }

    private void check(OnDiskGraphIndex.View view, int node, FeatureId inline, long toFeature) throws IOException
    {
        if (position(view, node, inline) != start(node) + toFeature)
            throw new IOException("The record of node " + node + " is not where it is expected");
    }

    private static long position(OnDiskGraphIndex.View view, int node, FeatureId feature) throws IOException
    {
        return view.featureReaderForNode(node, feature).getPosition();
    }

    long start(long node)
    {
        return firstRecord + node / recordsPerGroup * groupBytes + node % recordsPerGroup * recordBytes;
    }

    /** @return the node whose record has the position, -1 for none */
    long nodeAt(long position)
    {
        long offset = position - firstRecord;
        if (offset < 0)
            return -1;
        long inGroup = offset % groupBytes / recordBytes;
        long node = offset / groupBytes * recordsPerGroup + inGroup;
        return inGroup < recordsPerGroup && node < nodes ? node : -1;
    }
}
