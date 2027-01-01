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

import org.agrona.collections.Int2IntHashMap;
import org.agrona.collections.IntArrayList;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskSequentialGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.OrdinalMapper;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import org.apache.cassandra.index.json.vector.SegmentEntry.CodePlacement;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * Writes the files of one segment. The graph file is the header of the store, then a graph as jvector writes it, with
 * its records aligned to pages when that pays: in each record the {@link StoredVectors stored vector}, as the source
 * gives it.
 * <p>
 * An ordinal without a node is in a list of shared nodes. Its record has its stored vector at the place where every other
 * one has it, no node and no neighbours.
 */
public final class SegmentWriter
{
    private static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();
    private static final int PAGE_BYTES = 4096;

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
        return openWritten(directory, entry, codebook, null, null, segment -> {
            if (segment.verify() != FileState.READY || segment.hasNewDamage() || !segment.areIdsTwice())
                throw new IOException("Segment " + number + " of " + directory.path + " is not what was written",
                                      segment.failure());
            checkRuns(segment);
        });
    }

    private interface Check
    {
        void check(VectorSegment segment) throws IOException;
    }

    private static VectorSegment openWritten(StoreDirectory directory, SegmentEntry entry, @Nullable Codebook codebook,
                                             @Nullable List<Path> ownPaths, @Nullable VectorSegment replaced, Check check)
    throws IOException
    {
        directory.checkUsable();
        VectorSegment segment = VectorSegment.open(directory, entry, codebook, SharedFiles.Listing.NEW, ownPaths);
        try
        {
            check.check(segment);
            if (replaced != null)
                segment.shareMappings(replaced);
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
     * Encodes the stored vectors of a segment with a codebook, into a new file. Everything else stays that of the segment.
     * The vectors that are found damaged are listed in the new entry, and have a code of zeros.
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
                                               + " cannot get new codes: they are in the records, or its " + damaged
                                               + " are damaged");
        // the new entry vouches for them again
        segment.checkNames();
        if (segment.entry.sharedNodes != null)
            segment.check(Kind.SHARED_NODES, segment.entry.sharedNodes);
        StoredVectorReader vectors = segment.newVectorReader();
        ByteSequence<?> noCode = TYPES.createByteSequence(codebook.codeBytes());
        return withNewFiles(directory, files -> {
            FileSum codes = files.write(Kind.CODES, codesNumber, out -> {
                for (int i = 0; i < segment.size(); i++)
                {
                    ByteBuffer stored = vectors.readForWalks(i);
                    TYPES.writeByteSequence(out, stored == null ? noCode : codebook.encode(stored));
                }
            });
            if (segment.damagedParts().contains(VectorSegment.Part.GRAPH))
                throw new CorruptVectorFileException("Segment " + segment.number() + " of " + directory.path
                                                     + " has to be built again", segment.failure());
            return segment.entryWithNewDamage().withCodes(codebook.number(), codesNumber, codes);
        }, codebook, segment);
    }

    /**
     * Writes the tokens and the keys of a segment again, as the documents say. The vectors that no document names get
     * none, and those that had none before stay without: their ids can be somewhere else by now.
     *
     * @param namesNumber that of the new files
     * @param maxUnnamed the vectors without a name that the segment can have
     * @return the segment with the new files, which replaces the other one in a change
     */
    static VectorSegment withNames(StoreDirectory directory, VectorSegment segment, VectorNames names, long namesNumber,
                                   int maxUnnamed) throws IOException
    {
        SegmentIds ids = segment.ids();
        Int2IntHashMap inRuns = new Int2IntHashMap(-1);
        if (segment.entry.sharedNodes != null && !segment.damagedParts().contains(VectorSegment.Part.SHARED_NODES))
            namesInRuns(segment.sharedNodes(), ids, names, inRuns);
        IntArrayList unnamed = new IntArrayList();
        return withNewFiles(directory, files -> {
            FileSum tokens = files.write(Kind.TOKENS, namesNumber, out -> {
                for (int i = 0; i < ids.size(); i++)
                {
                    VectorNames.Name name = names.find(ids.get(i));
                    if (name == null || segment.entry.unnamed.contains(i))
                        unnamed.addInt(i);
                    if (unnamed.size() > maxUnnamed)
                        throw new TooManyUnnamedVectorsException("Segment " + segment.number() + " of " + directory.path
                                                                 + " has more than " + maxUnnamed + " vectors without a name");
                    out.writeLong(nameOf(i, name, ids, names, inRuns).token);
                }
            });
            FileSum keys = files.write(Kind.KEYS, namesNumber, out -> SegmentKeys.write(out, ids.size(), i ->
                nameOf(i, names.find(ids.get(i)), ids, names, inRuns).key));
            return segment.entry.withNames(namesNumber, tokens, keys, OrdinalSet.of(unnamed.toIntArray()));
        }, segment.codebook(), segment);
    }

    private static VectorNames.Name nameOf(int ordinal, @Nullable VectorNames.Name name, SegmentIds ids, VectorNames names,
                                           Int2IntHashMap inRuns) throws IOException
    {
        if (name != null)
            return name;
        int other = inRuns.get(ordinal);
        return other < 0 ? VectorNames.NONE : names.find(ids.get(other));
    }

    /**
     * A run is searched by token and key, so a vector without a name gets that of one beside it.
     *
     * @param inRuns gets, by vector without a name, the other one
     */
    private static void namesInRuns(SharedNodes shared, SegmentIds ids, VectorNames names, Int2IntHashMap inRuns)
    throws IOException
    {
        for (int list = 0; list < shared.lists(); list++)
        {
            int named = -1;
            for (int entry = shared.end(list) - 1; entry >= shared.start(list); entry--)
            {
                int ordinal = shared.ordinal(entry);
                if (names.find(ids.get(ordinal)) != null)
                    named = ordinal;
                else if (named >= 0)
                    inRuns.put(ordinal, named);
                if (shared.startsRun(entry))
                    named = -1;
            }
            // those after the last one with a name
            for (int entry = shared.start(list); entry < shared.end(list); entry++)
            {
                int ordinal = shared.ordinal(entry);
                if (shared.startsRun(entry))
                    named = -1;
                if (names.find(ids.get(ordinal)) != null)
                    named = ordinal;
                else if (named >= 0 && !inRuns.containsKey(ordinal))
                    inRuns.put(ordinal, named);
            }
        }
    }

    /** @return the segment without the vectors that were found damaged since its entry was made */
    static VectorSegment withoutDamaged(StoreDirectory directory, VectorSegment segment) throws IOException
    {
        return openWritten(directory, segment.entryWithNewDamage(), segment.codebook(), List.of(), segment,
                           written -> written.inheritDamage(segment, null));
    }

    private interface NewFiles
    {
        /** @return the entry with the files */
        SegmentEntry write(FileWriter files) throws IOException;
    }

    private interface FileWriter
    {
        FileSum write(Kind kind, long number, Content content) throws IOException;
    }

    /** Writes some files of a segment again. They are read back, and not the others. After a failure none is left. */
    private static VectorSegment withNewFiles(StoreDirectory directory, NewFiles content, @Nullable Codebook codebook,
                                              VectorSegment segment) throws IOException
    {
        Map<Kind, FileSum> sums = new EnumMap<>(Kind.class);
        List<Path> created = new ArrayList<>();
        SegmentEntry entry;
        try
        {
            entry = content.write((kind, number, bytes) -> {
                FileSum sum = write(directory, kind, number, bytes, created);
                sums.put(kind, sum);
                return sum;
            });
            VectorFiles.syncDirectory(directory.path);
        }
        catch (IOException | RuntimeException | Error e)
        {
            directory.deleteNew(created);
            throw e;
        }
        return openWritten(directory, entry, codebook, created, segment, written -> {
            for (Map.Entry<Kind, FileSum> file : sums.entrySet())
                written.check(file.getKey(), file.getValue());
            written.inheritDamage(segment, sums.containsKey(Kind.CODES) ? VectorSegment.Part.CODES : VectorSegment.Part.NAMES);
            if (entry.sharedNodes != null && !written.damagedParts().contains(VectorSegment.Part.SHARED_NODES))
                checkOrderOfRuns(written);
        });
    }

    /**
     * A search takes a run for one vector, and its order for that of token then key.
     */
    private void checkRuns(VectorSegment segment) throws IOException
    {
        SharedNodes shared = segment.sharedNodes();
        if (shared == null)
            return;
        StoredVectorReader written = segment.newVectorReader();
        ByteBuffer first = ByteBuffer.allocate(directory.vectors.bytes());
        for (int list = 0; list < shared.lists(); list++)
        {
            for (int entry = shared.start(list); entry < shared.end(list); entry++)
            {
                int ordinal = shared.ordinal(entry);
                ByteBuffer stored = written.read(ordinal);
                if (shared.startsRun(entry))
                {
                    first.clear();
                    first.put(stored).flip();
                    continue;
                }
                if (!first.equals(stored))
                    throw new IllegalArgumentException("Vector " + ordinal + " is in a run and has other bytes");
            }
        }
        checkOrderOfRuns(segment);
    }

    private static void checkOrderOfRuns(VectorSegment segment) throws IOException
    {
        SharedNodes shared = segment.sharedNodes();
        for (int list = 0; list < shared.lists(); list++)
        {
            for (int entry = shared.start(list); entry < shared.end(list); entry++)
            {
                if (shared.startsRun(entry))
                    continue;
                int ordinal = shared.ordinal(entry);
                int previous = shared.ordinal(entry - 1);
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
        return write(directory, kind, number, content, created);
    }

    private static FileSum write(StoreDirectory directory, Kind kind, long number, Content content, List<Path> created)
    throws IOException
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
        FileSum tokens = write(Kind.TOKENS, out -> {
            for (int i = 0; i < size; i++)
                out.writeLong(vectors.token(i));
        });
        FileSum keys = write(Kind.KEYS, out -> SegmentKeys.write(out, size, vectors::key));
        FileSum codeFile = placement == CodePlacement.FILE ? write(Kind.CODES, this::writeCodes) : null;
        FileSum sharedFile = sharedNodes.isEmpty() ? null
                                                   : write(Kind.SHARED_NODES, out -> SharedNodes.write(out, sharedNodes));

        // the checksums of the stored vectors go to the file of the ids while the records are written
        FileSum[] sums = new FileSum[2];
        directory.checkUsable();
        List<Path> copies = directory.copies(Kind.IDS, number);
        try (VectorFileWriter first = newIds(copies.get(0));
             VectorFileWriter second = newIds(copies.get(1)))
        {
            sums[0] = writeGraph(checksum -> {
                first.writeInt(checksum);
                second.writeInt(checksum);
            });
            sums[1] = first.finish();
            second.finish();
        }
        try (ReadFile file = directory.open(Kind.GRAPH, number);
             OnDiskGraphIndex written = VectorSegment.loadGraph(file, directory.similarity))
        {
            RecordLayout layout = RecordLayout.of(written);
            return new SegmentEntry(number, size, graph.size(0), vectors.areUnitLength(), placement,
                                    codebook == null ? SegmentEntry.NO_CODEBOOK : codebook.number(), sums[0],
                                    VectorSegment.headerChecksum(file, layout), layout, sums[1], number, tokens, keys,
                                    number, codeFile, sharedFile, OrdinalSet.EMPTY, OrdinalSet.EMPTY);
        }
    }

    /** @return the file with its first part */
    private VectorFileWriter newIds(Path path) throws IOException
    {
        VectorFileWriter out = new VectorFileWriter(path, Kind.IDS, directory.id, number);
        try
        {
            created.add(path);
            for (int i = 0; i < size; i++)
                out.writeLong(vectors.id(i));
            return out;
        }
        catch (IOException | RuntimeException | Error e)
        {
            SharedFiles.close(out);
            throw e;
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

    private interface Checksums
    {
        /** Called for each stored vector, in the order of the ordinals. */
        void accept(int checksum) throws IOException;
    }

    private FileSum writeGraph(Checksums checksums) throws IOException
    {
        Path path = directory.file(Kind.GRAPH, number);
        try (RecordWriter out = new RecordWriter(path, checksums))
        {
            created.add(path);
            writeGraph(out);
            return out.finish();
        }
    }

    private void writeGraph(RecordWriter out) throws IOException
    {
        OnDiskSequentialGraphIndexWriter.Builder builder = new OnDiskSequentialGraphIndexWriter.Builder(graph, out);
        builder.withMapper(new Ordinals(out));
        builder.withSimilarity(directory.similarity);
        builder.withPageAlignment(PAGE_BYTES);
        Map<FeatureId, IntFunction<Feature.State>> states = new EnumMap<>(FeatureId.class);
        Feature stored = directory.vectors.newFeature();
        builder.with(stored);
        states.put(stored.id(), node -> (StoredVectors.Record) () -> out.writeStored(nodes.oldToNew(node)));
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
    }

    /**
     * The file of the graph, with the stored vectors apart from its checksum. jvector writes zeros where an ordinal without
     * a node has its stored vector: these are replaced.
     */
    private final class RecordWriter extends VectorFileWriter
    {
        private final Checksums checksums;
        /** The ordinal whose stored vector comes next. */
        private int next;
        /** Where that of {@link #next} begins when it has no node, -1 when it has one. */
        private long zerosStart = -1;

        private RecordWriter(Path path, Checksums checksums) throws IOException
        {
            super(path, Kind.GRAPH, directory.id, number);
            this.checksums = checksums;
        }

        private ByteBuffer writeStored(int ordinal) throws IOException
        {
            if (ordinal != next)
                throw new IllegalStateException("The record of vector " + ordinal + " is written in the place of that of "
                                                + next);
            next++;
            zerosStart = -1;
            ByteBuffer stored = vectors.stored(ordinal);
            if (stored.remaining() != directory.vectors.bytes())
                throw new IllegalArgumentException("The stored vector " + ordinal + " has " + stored.remaining() + " bytes, not "
                                                   + directory.vectors.bytes());
            writeApart(stored);
            checksums.accept(StoredVectors.checksum(stored));
            return stored;
        }

        /** Called at the start of the record of an ordinal without a node. */
        private void startWithoutNode()
        {
            zerosStart = position() + Integer.BYTES;
        }

        @Override
        public void write(byte[] bytes) throws IOException
        {
            if (position() == zerosStart)
                writeStored(next);
            else
                super.write(bytes);
        }
    }

    /** That of the caller. jvector asks for the node of an ordinal right before it writes the record. */
    private final class Ordinals implements OrdinalMapper
    {
        private final RecordWriter out;

        private Ordinals(RecordWriter out)
        {
            this.out = out;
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
            int node = nodes.newToOld(ordinal);
            if (node == OMITTED)
                out.startWithoutNode();
            return node;
        }
    }
}
