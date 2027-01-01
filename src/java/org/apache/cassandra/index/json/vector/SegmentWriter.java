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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntFunction;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskSequentialGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.OrdinalMapper;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.disk.feature.SeparatedVectors;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import org.apache.cassandra.index.json.vector.SegmentEntry.CodePlacement;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * Writes the files of one segment. The graph file is the header of the store, then a graph as jvector writes it, with
 * its records aligned to pages when that pays: in each record the NVQ vector, or the full one when that is not larger,
 * and the full vectors apart, by ordinal.
 * <p>
 * An ordinal without a node is in a list of shared nodes. It has an empty record, and its full vector is in its place as
 * that of any other.
 */
public final class SegmentWriter
{
    private static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();
    private static final int PAGE_BYTES = 4096;
    /** How far from 1 the length of a vector can be for it to count as 1. */
    private static final double UNIT_LENGTH_TOLERANCE = 1e-3;

    private final StoreDirectory directory;
    private final long number;
    private final VectorSource vectors;
    private final ImmutableGraphIndex graph;
    private final int size;
    private OrdinalMapper nodes;
    private SharedNodeLists sharedNodes = new SharedNodeLists();
    private CodePlacement placement = CodePlacement.NONE;
    @Nullable
    private Codebook codebook;
    private IntFunction<ByteSequence<?>> codes;

    private boolean areUnitLength = true;
    private boolean isUsed;
    private final List<Path> created = new ArrayList<>();

    SegmentWriter(StoreDirectory directory, long number, VectorSource vectors, ImmutableGraphIndex graph)
    {
        this.directory = directory;
        this.number = number;
        this.vectors = vectors;
        this.graph = graph;
        this.size = vectors.size();
        this.nodes = new OrdinalMapper.IdentityMapper(size - 1)
        {
            @Override
            public int newToOld(int ordinal)
            {
                return graph.containsNode(ordinal) ? ordinal : OMITTED;
            }
        };
    }

    /**
     * @param nodes maps the nodes of the graph to the ordinals of their vectors ({@code oldToNew}) and back. Without it
     * they are the same
     */
    public SegmentWriter nodes(OrdinalMapper nodes)
    {
        this.nodes = nodes;
        return this;
    }

    public SegmentWriter sharedNodes(SharedNodeLists sharedNodes)
    {
        this.sharedNodes = sharedNodes;
        return this;
    }

    /**
     * Writes a file with the codes.
     *
     * @param codes by ordinal; each is used before the next call
     */
    public SegmentWriter codes(Codebook codebook, IntFunction<ByteSequence<?>> codes)
    {
        return codes(CodePlacement.FILE, codebook, codes);
    }

    /**
     * Writes into the record of each node the codes of its neighbours.
     *
     * @param codes by ordinal
     */
    public SegmentWriter codesInRecords(Codebook codebook, IntFunction<ByteSequence<?>> codes)
    {
        return codes(CodePlacement.RECORDS, codebook, codes);
    }

    private SegmentWriter codes(CodePlacement placement, Codebook codebook, IntFunction<ByteSequence<?>> codes)
    {
        this.placement = placement;
        this.codebook = codebook;
        this.codes = codes;
        return this;
    }

    /**
     * Writes and syncs the files, reads them back to check them, and opens the segment. No manifest lists it yet: it is
     * to be added to a {@link VectorStoreFiles.Change}, or released. After a failure no file is left. It can be called
     * once.
     *
     * @throws IllegalStateException when the store is closed, also if that happens meanwhile
     * @throws CorruptVectorFileException when the source is damaged
     */
    public VectorSegment write() throws IOException
    {
        if (isUsed)
            throw new IllegalStateException("Segment " + number + " of " + directory.path + " was written already");
        isUsed = true;
        directory.checkUsable();
        ReadFile.checkNotInterrupted();
        sharedNodes.finish();
        check();
        SegmentEntry entry;
        try
        {
            entry = writeFiles();
            vectors.finish();
            VectorFiles.syncDirectory(directory.path);
        }
        catch (IOException | RuntimeException | Error e)
        {
            directory.deleteNew(created);
            // jvector's suppliers cannot throw the exceptions of the source
            if (e instanceof UncheckedIOException)
                throw ((UncheckedIOException) e).getCause();
            throw e;
        }
        return openWritten(directory, entry, codebook, null, this::checkRuns);
    }

    private interface Check
    {
        void check(VectorSegment segment) throws IOException;
    }

    private static VectorSegment openWritten(StoreDirectory directory, SegmentEntry entry, @Nullable Codebook codebook,
                                             @Nullable List<Path> ownPaths, Check check) throws IOException
    {
        directory.checkUsable();
        VectorSegment segment = VectorSegment.open(directory, entry, codebook, SharedFiles.Listing.NEW, ownPaths);
        try
        {
            if (segment.verify() != FileState.READY)
                throw new IOException("Segment " + entry.number + " of " + directory.path + " is not what was written",
                                      segment.failure());
            check.check(segment);
            segment.loadInMemory();
            directory.checkUsable();
            return segment;
        }
        catch (IOException | RuntimeException | Error e)
        {
            segment.release();
            throw e;
        }
    }

    /**
     * Encodes the vectors of a segment with a codebook, into a new file. Everything else stays that of the segment.
     *
     * @param codesNumber that of the new file
     * @return the segment with the new codes, which replaces the other one in a change
     */
    static VectorSegment withCodes(StoreDirectory directory, VectorSegment segment, Codebook codebook, long codesNumber)
    throws IOException
    {
        Set<VectorSegment.Part> damaged = new HashSet<>(segment.damagedParts());
        damaged.remove(VectorSegment.Part.CODES);
        if (segment.entry.codePlacement == CodePlacement.RECORDS || !damaged.isEmpty())
            throw new IllegalArgumentException("Segment " + segment.number() + " of " + directory.path
                                               + " cannot get new codes: they are in the records, or its graph is damaged");
        VectorSource vectors = segment.newSource();
        Path path = directory.file(Kind.CODES, codesNumber);
        List<Path> created = new ArrayList<>();
        FileSum codes;
        try (VectorFileWriter out = new VectorFileWriter(path, Kind.CODES, directory.id, codesNumber))
        {
            created.add(path);
            for (int i = 0; i < vectors.size(); i++)
                TYPES.writeByteSequence(out, codebook.quantization().encode(vectors.vector(i)));
            vectors.finish();
            codes = out.finish();
            VectorFiles.syncDirectory(directory.path);
        }
        catch (IOException | RuntimeException | Error e)
        {
            directory.deleteNew(created);
            throw e;
        }
        return openWritten(directory, segment.entry.withCodes(codebook.number(), codesNumber, codes), codebook,
                           List.of(path), written -> {});
    }

    /**
     * A search takes a run for one vector, and its order for that of token then key.
     */
    private void checkRuns(VectorSegment segment) throws IOException
    {
        SharedNodes shared = segment.sharedNodes();
        if (shared == null)
            return;
        FullVectors written = segment.fullVectors();
        for (int list = 0; list < shared.lists(); list++)
        {
            ByteBuffer first = null;
            for (int entry = shared.start(list); entry < shared.end(list); entry++)
            {
                int ordinal = shared.ordinal(entry);
                written.read(ordinal);
                if (shared.startsRun(entry))
                {
                    first = ByteBuffer.allocate(written.bytes().remaining()).put(written.bytes());
                    first.flip();
                    continue;
                }
                int previous = shared.ordinal(entry - 1);
                if (!first.equals(written.bytes()))
                    throw new IllegalArgumentException("Vector " + ordinal + " is in a run and has other bytes");
                int order = Long.compare(segment.tokens().get(previous), segment.tokens().get(ordinal));
                if (order == 0)
                    order = Arrays.compareUnsigned(segment.keys().get(previous).array(), segment.keys().get(ordinal).array());
                if (order > 0)
                    throw new IllegalArgumentException("Vector " + ordinal + " comes before vector " + previous
                                                       + " in the order of their tokens and keys");
            }
        }
    }

    private void check()
    {
        if (size == 0)
            throw new IllegalArgumentException("A segment has at least one vector");
        if (graph.getDimension() != directory.dimension)
            throw new IllegalArgumentException("The graph has the dimension " + graph.getDimension() + ", not "
                                               + directory.dimension);
        for (int i = 0; i < size; i++)
        {
            if (i > 0 && Long.compareUnsigned(vectors.id(i - 1), vectors.id(i)) >= 0)
                throw new IllegalArgumentException("The id of vector " + i + " does not follow the one before it");
        }
        if (sharedNodes.highest() >= size)
            throw new IllegalArgumentException("Vector " + sharedNodes.highest() + " shares a node, and there are " + size);
        BitSet withoutNode = sharedNodes.withoutNode();
        for (int i = 0; i < size; i++)
        {
            if ((nodes.newToOld(i) == OrdinalMapper.OMITTED) != withoutNode.get(i))
                throw new IllegalArgumentException("Vector " + i
                                                   + (withoutNode.get(i) ? " has a node and is listed with that of another"
                                                                         : " has no node and is in no list"));
        }
        for (int i = 0; i < size; i++)
        {
            if (!withoutNode.get(i) && nodes.oldToNew(nodes.newToOld(i)) != i)
                throw new IllegalArgumentException("The node of vector " + i + " is mapped to vector "
                                                   + nodes.oldToNew(nodes.newToOld(i)));
        }
        if (graph.size(0) != size - withoutNode.cardinality())
            throw new IllegalArgumentException("The graph has " + graph.size(0) + " nodes for "
                                               + (size - withoutNode.cardinality()) + " vectors");
    }

    /** What is written into a file behind its header. */
    private interface Content
    {
        void write(VectorFileWriter out) throws IOException;
    }

    private FileSum write(Kind kind, Content content) throws IOException
    {
        directory.checkUsable();
        Path path = directory.file(kind, number);
        try (VectorFileWriter out = new VectorFileWriter(path, kind, directory.id, number))
        {
            created.add(path);
            content.write(out);
            return out.finish();
        }
    }

    private SegmentEntry writeFiles() throws IOException
    {
        FileSum ids = write(Kind.IDS, out -> {
            for (int i = 0; i < size; i++)
                out.writeLong(vectors.id(i));
        });
        FileSum tokens = write(Kind.TOKENS, out -> {
            for (int i = 0; i < size; i++)
                out.writeLong(vectors.token(i));
        });
        FileSum keys = write(Kind.KEYS, out -> SegmentKeys.write(out, vectors));
        FileSum codeFile = placement == CodePlacement.FILE ? write(Kind.CODES, this::writeCodes) : null;
        FileSum sharedFile = sharedNodes.isEmpty() ? null
                                                   : write(Kind.SHARED_NODES, out -> SharedNodes.write(out, sharedNodes));

        FullVectorsFeature full = new FullVectorsFeature();
        FileSum graphFile = write(Kind.GRAPH, out -> writeGraph(out, full));
        try (ReadFile file = directory.open(Kind.GRAPH, number);
             OnDiskGraphIndex written = VectorSegment.loadGraph(file, directory.similarity))
        {
            RecordLayout layout = RecordLayout.of(written);
            int header = VectorSegment.headerChecksum(file, layout, full.getOffset(), full.length());
            return new SegmentEntry(number, size, graph.size(0), areUnitLength, placement,
                                    codebook == null ? SegmentEntry.NO_CODEBOOK : codebook.number(), graphFile, header,
                                    full.getOffset(), full.checksum, layout, ids, tokens, keys, number, codeFile,
                                    sharedFile);
        }
    }

    private void writeCodes(VectorFileWriter out) throws IOException
    {
        for (int i = 0; i < size; i++)
        {
            ByteSequence<?> code = codes.apply(i);
            if (code.length() != codebook.codeBytes())
                throw new IllegalArgumentException("The code of vector " + i + " has " + code.length() + " bytes, not "
                                                   + codebook.codeBytes());
            TYPES.writeByteSequence(out, code);
        }
    }

    private void writeGraph(VectorFileWriter out, FullVectorsFeature full) throws IOException
    {
        full.out = out;
        int dimension = directory.dimension;
        OnDiskSequentialGraphIndexWriter.Builder builder = new OnDiskSequentialGraphIndexWriter.Builder(graph, out);
        builder.withMapper(new Ordinals(full));
        builder.withSimilarity(directory.similarity);
        builder.withPageAlignment(PAGE_BYTES);
        Map<FeatureId, IntFunction<Feature.State>> states = new EnumMap<>(FeatureId.class);

        // the mean of the vectors would need a pass over them, and NVQ keeps the bounds of each vector anyway
        NVQuantization nvq = NVQuantization.create(TYPES.createFloatVector(dimension), 1);
        if (nvq.compressedVectorSize() < dimension * Float.BYTES)
        {
            builder.with(new NVQ(nvq));
            states.put(FeatureId.NVQ_VECTORS, node -> new NVQ.State(nvq.encode(vector(nodes.oldToNew(node)))));
        }
        else
        {
            builder.with(new InlineVectors(dimension));
            states.put(FeatureId.INLINE_VECTORS, node -> new InlineVectors.State(vector(nodes.oldToNew(node))));
        }
        builder.with(full);
        states.put(FeatureId.SEPARATED_VECTORS, ordinal -> new InlineVectors.State(fullVector(ordinal)));

        try (ImmutableGraphIndex.View view = graph.getView())
        {
            if (placement == CodePlacement.RECORDS)
            {
                builder.with(new FusedPQ(graph.getDegree(0), codebook.quantization()));
                IntFunction<ByteSequence<?>> byNode = node -> codes.apply(nodes.oldToNew(node));
                states.put(FeatureId.FUSED_PQ, node -> new FusedPQ.State(view, byNode, node));
            }
            try (OnDiskSequentialGraphIndexWriter writer = builder.build())
            {
                writer.write(states);
            }
        }
        full.checksum = out.sectionChecksum();
    }

    private VectorFloat<?> vector(int ordinal)
    {
        try
        {
            return vectors.vector(ordinal);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private VectorFloat<?> fullVector(int ordinal)
    {
        VectorFloat<?> vector = vector(ordinal);
        areUnitLength &= Math.abs(Math.sqrt(VectorUtil.dotProduct(vector, vector)) - 1) <= UNIT_LENGTH_TOLERANCE;
        return vector;
    }

    /**
     * jvector sets the offset of the feature right before it writes the vectors, all of them one after the other.
     */
    private final class FullVectorsFeature extends SeparatedVectors
    {
        private VectorFileWriter out;
        private boolean isBeingWritten;
        private int checksum;

        private FullVectorsFeature()
        {
            super(directory.dimension, 0);
        }

        private long length()
        {
            return size * (long) directory.dimension * Float.BYTES;
        }

        @Override
        public void setOffset(long offset)
        {
            super.setOffset(offset);
            isBeingWritten = true;
            try
            {
                out.startSection(length());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
    }

    /**
     * For the records an ordinal without a node is omitted. For the full vectors no ordinal is, and they are asked for
     * by ordinal and not by node: jvector would write zeros for those without one.
     */
    private final class Ordinals implements OrdinalMapper
    {
        private final FullVectorsFeature full;

        private Ordinals(FullVectorsFeature full)
        {
            this.full = full;
        }

        @Override
        public int maxOrdinal()
        {
            return size - 1;
        }

        @Override
        public int oldToNew(int node)
        {
            return nodes.oldToNew(node);
        }

        @Override
        public int newToOld(int ordinal)
        {
            return full.isBeingWritten ? ordinal : nodes.newToOld(ordinal);
        }
    }
}
