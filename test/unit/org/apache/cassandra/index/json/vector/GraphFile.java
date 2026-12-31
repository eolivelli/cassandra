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
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.EnumMap;
import java.util.Map;
import java.util.function.IntFunction;

import io.github.jbellis.jvector.disk.ReaderSupplier;
import io.github.jbellis.jvector.disk.ReaderSupplierFactory;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.disk.feature.SeparatedVectors;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.apache.cassandra.index.json.vector.VectorData.TYPES;

/**
 * A graph file as a segment of a vector store has it: format 7, page aligned, NVQ vectors in the records and full
 * vectors apart.
 */
final class GraphFile implements AutoCloseable
{
    static final int PAGE_BYTES = 4096;

    final OnDiskGraphIndex graph;
    final FileChannel channel;
    final RecordLayout layout;
    /** What a manifest records of the full vectors. */
    final long vectorsOffset;
    final long vectorsLength;
    private final ReaderSupplier supplier;

    GraphFile(Path path) throws IOException
    {
        supplier = ReaderSupplierFactory.open(path);
        graph = OnDiskGraphIndex.load(supplier);
        channel = FileChannel.open(path, StandardOpenOption.READ);
        layout = new RecordLayout(graph, FeatureId.NVQ_VECTORS);
        vectorsOffset = ((SeparatedVectors) graph.getFeatures().get(FeatureId.SEPARATED_VECTORS)).getOffset();
        vectorsLength = graph.getIdUpperBound() * (long) graph.getDimension() * Float.BYTES;
    }

    static void write(Path path, ImmutableGraphIndex graph, RandomAccessVectorValues vectors) throws IOException
    {
        // the mean is that of unit vectors: close to zero
        NVQuantization nvq = NVQuantization.create(TYPES.createFloatVector(vectors.dimension()), 1);
        OnDiskGraphIndexWriter.Builder builder = new OnDiskGraphIndexWriter.Builder(graph, path);
        builder.withPageAlignment(PAGE_BYTES)
               .with(new NVQ(nvq))
               .with(new SeparatedVectors(vectors.dimension(), 0));
        try (OnDiskGraphIndexWriter writer = builder.build())
        {
            Map<FeatureId, IntFunction<Feature.State>> states = new EnumMap<>(FeatureId.class);
            states.put(FeatureId.NVQ_VECTORS, node -> new NVQ.State(nvq.encode(vectors.getVector(node))));
            states.put(FeatureId.SEPARATED_VECTORS, node -> new InlineVectors.State(vectors.getVector(node)));
            writer.write(states);
        }
    }

    FullVectors fullVectors() throws IOException
    {
        return new FullVectors(channel, vectorsOffset, vectorsLength, graph.getDimension());
    }

    /**
     * Searches of one thread.
     */
    final class Searcher implements AutoCloseable
    {
        final RecordReader records;
        final BoundedView view;
        private final OnDiskGraphIndex.View graphView;
        private final GraphSearcher searcher;

        /**
         * @param beam the largest one
         */
        Searcher(int beam)
        {
            records = new RecordReader(channel, layout, beam + beam / 4);
            graphView = graph.new View(records);
            view = new BoundedView(graphView);
            searcher = new ViewSearcher(view);
        }

        /**
         * @param codes scores the neighbours
         * @return the nodes that were found, scored with their NVQ vectors, at most {@code beam}
         */
        SearchResult search(VectorFloat<?> query, ScoreFunction codes, int beam, Bits accepted, int maxExpanded, long deadlineNanos)
        {
            records.clear();
            view.start(maxExpanded, deadlineNanos);
            return searcher.search(new DefaultSearchScoreProvider(codes, graphView.rerankerFor(query, COSINE)), beam, beam,
                                   Float.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, accepted);
        }

        @Override
        public void close() throws IOException
        {
            searcher.close();
        }
    }

    /**
     * The constructor that takes a view is for subclasses. The public one opens a view of the graph, which would have to
     * be closed after another one takes its place.
     */
    static final class ViewSearcher extends GraphSearcher
    {
        ViewSearcher(ImmutableGraphIndex.View view)
        {
            super(view);
        }
    }

    @Override
    public void close() throws IOException
    {
        channel.close();
        graph.close();
        supplier.close();
    }
}
