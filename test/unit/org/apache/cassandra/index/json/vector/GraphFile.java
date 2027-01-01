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
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.EnumMap;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import com.sun.nio.file.ExtendedOpenOption;

import io.github.jbellis.jvector.disk.ReaderSupplier;
import io.github.jbellis.jvector.disk.ReaderSupplierFactory;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.OrdinalMapper;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.disk.feature.SeparatedVectors;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.quantization.PQVectors;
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
    /** Nobody compares the checksums of these files. */
    static final RecordReader.Vectors ALL_INTACT = (ordinal, stored) -> true;

    final OnDiskGraphIndex graph;
    final ReadFile file;
    /** {@code null} when the page cache is used. */
    private final FileChannel uncached;
    final RecordLayout layout;
    /** What a manifest records of the full vectors. */
    final long vectorsOffset;
    final long vectorsLength;
    private final ReaderSupplier supplier;

    GraphFile(Path path) throws IOException
    {
        this(path, false);
    }

    /**
     * @param withoutCache whether the searches read the records from the disk, whatever the page cache has
     */
    GraphFile(Path path, boolean withoutCache) throws IOException
    {
        supplier = ReaderSupplierFactory.open(path);
        graph = OnDiskGraphIndex.load(supplier);
        file = new ReadFile(path);
        uncached = withoutCache ? FileChannel.open(path, StandardOpenOption.READ, ExtendedOpenOption.DIRECT) : null;
        layout = RecordLayout.of(graph);
        vectorsOffset = ((SeparatedVectors) graph.getFeatures().get(FeatureId.SEPARATED_VECTORS)).getOffset();
        vectorsLength = graph.getIdUpperBound() * (long) graph.getDimension() * Float.BYTES;
    }

    static void write(Path path, ImmutableGraphIndex graph, RandomAccessVectorValues vectors) throws IOException
    {
        write(path, graph, vectors, null, true);
    }

    /**
     * @param fused the codes that each record has for the neighbours of its node, null for none
     */
    static void write(Path path, ImmutableGraphIndex graph, RandomAccessVectorValues vectors, PQVectors fused, boolean aligned)
    throws IOException
    {
        // the mean is that of unit vectors: close to zero
        NVQuantization nvq = NVQuantization.create(TYPES.createFloatVector(vectors.dimension()), 1);
        OnDiskGraphIndexWriter.Builder builder = new OnDiskGraphIndexWriter.Builder(graph, path);
        if (aligned)
            builder.withPageAlignment(PAGE_BYTES);
        if (graph.size(0) < graph.getIdUpperBound())
            builder.withMapper(new SameOrdinals(graph));
        builder.with(new NVQ(nvq));
        if (fused != null)
            builder.with(new FusedPQ(graph.getDegree(0), fused.getCompressor()));
        builder.with(new SeparatedVectors(vectors.dimension(), 0));
        try (OnDiskGraphIndexWriter writer = builder.build();
             ImmutableGraphIndex.View view = graph.getView())
        {
            Map<FeatureId, IntFunction<Feature.State>> states = new EnumMap<>(FeatureId.class);
            states.put(FeatureId.NVQ_VECTORS, node -> new NVQ.State(nvq.encode(vectors.getVector(node))));
            if (fused != null)
                states.put(FeatureId.FUSED_PQ, node -> new FusedPQ.State(view, fused, node));
            states.put(FeatureId.SEPARATED_VECTORS, node -> new InlineVectors.State(vectors.getVector(node)));
            writer.write(states);
        }
    }

    /** Each node keeps its ordinal, and the ordinals without a node get an empty record. */
    private static final class SameOrdinals extends OrdinalMapper.IdentityMapper
    {
        private final ImmutableGraphIndex graph;

        SameOrdinals(ImmutableGraphIndex graph)
        {
            super(graph.getIdUpperBound() - 1);
            this.graph = graph;
        }

        @Override
        public int newToOld(int ordinal)
        {
            return graph.containsNode(ordinal) ? ordinal : OMITTED;
        }
    }

    FullVectors fullVectors() throws IOException
    {
        return new FullVectors(file, vectorsOffset, vectorsLength, graph.getDimension());
    }

    /**
     * Reads whole pages of a file that is open for direct reads.
     */
    private final class DirectReader extends RecordReader
    {
        private final ByteBuffer pages;

        DirectReader(int kept)
        {
            super(file, layout, new StoredVectors(graph.getDimension()), graph.getDegree(0), kept, ALL_INTACT, new AtomicLong());
            // a record can begin at the end of a page
            pages = ByteBuffer.allocateDirect((layout.recordBytes / PAGE_BYTES + 3) * PAGE_BYTES).alignedSlice(PAGE_BYTES);
        }

        @Override
        void read(ReadFile unused, ByteBuffer record, long position) throws IOException
        {
            int inPage = (int) (position % PAGE_BYTES);
            int end = inPage + record.remaining();
            pages.clear().limit((end + PAGE_BYTES - 1) / PAGE_BYTES * PAGE_BYTES);
            // the last page can end before its size
            while (pages.position() < end && uncached.read(pages, position - inPage + pages.position()) >= 0) ;
            pages.position(inPage).limit(end);
            record.put(pages);
        }
    }

    /**
     * Searches of one thread.
     */
    final class Searcher implements AutoCloseable
    {
        final RecordReader reader;
        final BoundedView view;
        private final OnDiskGraphIndex.View graphView;
        private final GraphSearcher searcher;

        Searcher(int beam)
        {
            this(beam, System::nanoTime, null);
        }

        /**
         * @param beam the largest one
         * @param clock that of the deadlines
         * @param pooled a searcher that is moved to this graph and that the caller closes, null for a new one
         */
        Searcher(int beam, LongSupplier clock, GraphSearcher pooled)
        {
            int kept = beam + beam / 4;
            reader = uncached == null ? new RecordReader(file, layout, new StoredVectors(graph.getDimension()), graph.getDegree(0), kept,
                                                         ALL_INTACT, new AtomicLong())
                                      : new DirectReader(kept);
            graphView = graph.new View(reader);
            view = new BoundedView(graphView, clock);
            searcher = pooled == null ? new ViewSearcher(view) : pooled;
            if (pooled != null)
                pooled.setView(view);
        }

        /** @return the scores by the codes that the records have for the neighbours of their node */
        ScoreFunction fusedScores(VectorFloat<?> query)
        {
            FusedPQ fused = (FusedPQ) graph.getFeatures().get(FeatureId.FUSED_PQ);
            return fused.approximateScoreFunctionFor(query, COSINE, graphView, graphView.rerankerFor(query, COSINE));
        }

        /**
         * @param codes scores the neighbours
         * @return the nodes that were found, scored with their NVQ vectors, at most {@code beam}. After the deadline
         * nothing is read any more: a node without a record in memory keeps the score of its code
         */
        SearchResult search(VectorFloat<?> query, ScoreFunction codes, int beam, Bits accepted, int maxExpanded, long deadlineNanos)
        {
            reader.clear();
            view.start(maxExpanded, deadlineNanos);
            ScoreFunction.ExactScoreFunction nvq = graphView.rerankerFor(query, COSINE);
            ScoreFunction.ExactScoreFunction inTime = node ->
                reader.has(node) || !view.isPastDeadline() ? nvq.similarityTo(node) : codes.similarityTo(node);
            return searcher.search(new DefaultSearchScoreProvider(codes, inTime), beam, beam,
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
        if (uncached != null)
            uncached.close();
        file.close();
        graph.close();
        supplier.close();
    }
}
