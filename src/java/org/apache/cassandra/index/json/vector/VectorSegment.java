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
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntConsumer;
import java.util.function.IntPredicate;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.vector.SegmentEntry.CodePlacement;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * An immutable part of a store: its vectors by ordinal, which is the rank of their id, and a graph to search them. The
 * files of the graph, the ids, the tokens and the keys always exist; that of the codes only when the records do not
 * have them, and that of the shared nodes only when a node is shared. The graph file has the stored vector of each
 * ordinal, and there is no other copy of the vectors in a store.
 * <p>
 * A vector can be absent although the segment has its ordinal: its stored bytes are damaged, or no document named it
 * when the keys were written again. Its id is not found, and it never comes back in this segment. A walk does not go on
 * from a damaged one, unless it is the node of others: then an equal vector of these takes its place, and where there is
 * none all of them are absent. The segment stays in use without these.
 * <p>
 * The accessors are for whoever holds a reference. Those that return a reader, or a source, give one thread its own.
 * They throw an {@link IllegalStateException} for what is damaged or was not read.
 */
public final class VectorSegment extends SharedFiles
{
    /** What can be made again. */
    public enum Part
    {
        /** The neighbours, or where a walk begins: another segment is made from the stored vectors. */
        GRAPH,
        /** Made again by {@link VectorStoreFiles#newCodes}, and the graph stays. */
        CODES,
        /** Another segment is made from the stored vectors. */
        SHARED_NODES,
        /** The tokens or the keys: made again by {@link VectorStoreFiles#newNames}. */
        NAMES
    }

    /** With more damaged vectors than this the graph has to be built again, without them. */
    static final int MAX_DAMAGED_VECTORS = 10_000;
    /** With more vectors without a name than this the segment has to be built again: 400 kB of heap. */
    static final int MAX_UNNAMED_VECTORS = 100_000;

    final SegmentEntry entry;
    /** What was written for this object, and not taken from an earlier one of the same segment. */
    private final List<Path> ownPaths;
    private volatile Set<Part> damagedParts = Collections.emptySet();
    /** Those that the entry does not have. Written under this. */
    private volatile OrdinalSet newlyDamaged = OrdinalSet.EMPTY;

    private volatile SegmentIds ids;
    /** The copy that {@link #ids} maps. */
    private volatile Path idsPath;
    /** Mappings of a damaged copy of the ids, which somebody can still read. Guarded by this. */
    private final List<SegmentIds> replacedIds = new ArrayList<>();
    @Nullable
    private SegmentTokens tokens;
    @Nullable
    private SegmentKeys keys;
    private ReadFile graphFile;
    private OnDiskGraphIndex graph;
    @Nullable
    private final Codebook codebook;
    @Nullable
    private MappedCodes codes;
    @Nullable
    private SharedNodes sharedNodes;

    private VectorSegment(StoreDirectory directory, SegmentEntry entry, @Nullable Codebook codebook, Listing listing,
                          @Nullable List<Path> ownPaths)
    {
        super(directory, listing);
        this.entry = entry;
        this.codebook = codebook;
        this.ownPaths = ownPaths == null ? paths() : ownPaths;
        directory.opened(paths());
    }

    /**
     * Opens the files. Their lengths, their headers and what the manifest has of the graph are checked, and the
     * checksums of what is small or read at once: the ids, the shared nodes and the header of the graph. The others are
     * by {@link #verify}, and those of the vectors also when they are copied. A damaged copy of the ids is written again.
     *
     * @param codebook that of the entry, in any state, {@code null} when it has none
     * @param ownPaths the files that are deleted when no manifest gets the segment, {@code null} for all
     * @return the segment, in the state in which its files are
     */
    static VectorSegment open(StoreDirectory directory, SegmentEntry entry, @Nullable Codebook codebook, Listing listing,
                              @Nullable List<Path> ownPaths) throws UnsupportedVectorStoreException
    {
        VectorSegment segment = new VectorSegment(directory, entry, codebook, listing, ownPaths);
        try
        {
            segment.open();
        }
        catch (UnsupportedVectorStoreException | RuntimeException | Error e)
        {
            segment.release();
            throw e;
        }
        catch (IOException e)
        {
            segment.closeFiles();
            segment.fail(FileState.of(e), e);
        }
        return segment;
    }

    private interface Action
    {
        void run() throws IOException;
    }

    /** @throws IOException when the segment is lost or cannot be read */
    private void open() throws IOException
    {
        openIds(false);
        // a header that is damaged does not matter for the vectors: they are read at the places that the manifest gives
        graphFile = new ReadFile(path(Kind.GRAPH));
        unlessDamaged(Part.NAMES, this::openNames);
        unlessDamaged(Part.GRAPH, this::openGraph);
        if (entry.sharedNodes != null)
            unlessDamaged(Part.SHARED_NODES, this::openSharedNodes);
        if (!damagedParts.contains(Part.GRAPH) && !damagedParts.contains(Part.SHARED_NODES))
            unlessDamaged(Part.GRAPH, this::checkRecords);
        if (graph != null)
        {
            checkUseful(entry.damaged.size(), entry.damaged);
            OrdinalSet unreachable = withoutNode(entry.damaged);
            if (unreachable == null || !entry.damaged.containsAll(unreachable))
                damaged(Part.GRAPH, new CorruptVectorFileException("The damaged nodes in " + path(Kind.GRAPH)
                                                                   + " have too many other vectors"));
        }
        if (entry.codes != null)
            unlessDamaged(Part.CODES, this::openCodes);
    }

    private void unlessDamaged(Part part, Action action) throws IOException
    {
        try
        {
            action.run();
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            damaged(part, e);
        }
    }

    private synchronized void damaged(Part part, IOException e)
    {
        EnumSet<Part> parts = EnumSet.of(part);
        parts.addAll(damagedParts);
        damagedParts = Collections.unmodifiableSet(parts);
        if (state() == FileState.READY)
            fail(FileState.REBUILDABLE, e);
    }

    /**
     * Opens an intact copy, unless the one that is open is intact.
     *
     * @param isEachRead as that of {@link TwoCopies#intact}
     */
    private void openIds(boolean isEachRead) throws IOException
    {
        List<Path> intact = TwoCopies.intact(directory, Kind.IDS, entry.number, entry.ids, isEachRead);
        if (ids != null && intact.contains(idsPath))
            return;
        SegmentIds opened;
        try (ReadFile file = new ReadFile(intact.get(0)))
        {
            opened = SegmentIds.open(file, entry.vectors);
        }
        synchronized (this)
        {
            if (ids != null)
            {
                replacedIds.add(ids);
                ids.file().unlock();
            }
            ids = opened;
            idsPath = intact.get(0);
        }
    }

    /** Reads both copies of the ids. */
    boolean areIdsTwice() throws IOException
    {
        return TwoCopies.intact(directory, Kind.IDS, entry.number, entry.ids, true).size() == 2;
    }

    private void openNames() throws IOException
    {
        SegmentTokens opened;
        try (ReadFile file = directory.open(Kind.TOKENS, entry.namesNumber))
        {
            VectorFiles.checkLength(file, entry.tokens);
            opened = SegmentTokens.open(file, entry.vectors);
        }
        try (ReadFile file = directory.open(Kind.KEYS, entry.namesNumber))
        {
            VectorFiles.checkLength(file, entry.keys);
            keys = SegmentKeys.open(file, entry.vectors);
            tokens = opened;
        }
        finally
        {
            if (tokens == null)
                opened.file().close();
        }
    }

    private void openGraph() throws IOException
    {
        Path path = graphFile.path();
        VectorFileHeader.check(graphFile, Kind.GRAPH, directory.id, entry.number);
        VectorFiles.checkLength(graphFile, entry.graph);
        if (headerChecksum(graphFile, entry.layout) != entry.graphHeaderChecksum)
            throw new CorruptVectorFileException("The header of the graph in " + path + " does not match its checksum");
        OnDiskGraphIndex loaded = loadGraph(graphFile, directory.similarity);
        RecordLayout layout = RecordLayout.of(loaded);
        if (loaded.getDimension() != directory.dimension || loaded.size(0) != entry.nodes || !layout.equals(entry.layout))
            throw new CorruptVectorFileException(path + " has " + loaded.size(0) + " nodes of dimension "
                                                 + loaded.getDimension() + " in " + layout + ", not " + entry.nodes
                                                 + " of dimension " + directory.dimension + " in " + entry.layout);
        boolean hasCodes = loaded.getFeatures().containsKey(FeatureId.FUSED_PQ);
        if (hasCodes && entry.codePlacement != CodePlacement.RECORDS || !hasCodes && entry.codePlacement == CodePlacement.RECORDS)
            throw new CorruptVectorFileException("The records of " + path + (hasCodes ? " have codes" : " have no codes"));
        graph = loaded;
    }

    private void openSharedNodes() throws IOException
    {
        SharedNodes opened;
        try (ReadFile file = directory.open(Kind.SHARED_NODES, entry.number))
        {
            VectorFiles.checkSum(file, entry.sharedNodes);
            opened = SharedNodes.open(file);
        }
        if (opened.vectorsWithoutNode() != entry.vectors - entry.nodes)
        {
            opened.file().close();
            throw new CorruptVectorFileException(path(Kind.SHARED_NODES) + " has the nodes of " + opened.vectorsWithoutNode()
                                                 + " vectors, not of " + (entry.vectors - entry.nodes));
        }
        sharedNodes = opened;
    }

    private void checkRecords() throws IOException
    {
        SharedNodes shared = sharedNodes;
        IntPredicate hasNode = ordinal -> shared == null || shared.nodeOf(ordinal) == ordinal;
        entry.layout.check(graphFile, hasNode);
    }

    private void openCodes() throws IOException
    {
        if (codebook == null || codebook.state() != FileState.READY)
        {
            String message = "The codebook " + entry.codebook + " of segment " + entry.number + " of " + directory.path
                             + " cannot be used";
            if (codebook != null && codebook.state() == FileState.UNREADABLE)
                throw new IOException(message, codebook.failure());
            throw new CorruptVectorFileException(message, codebook == null ? null : codebook.failure());
        }
        try (ReadFile file = directory.open(Kind.CODES, entry.codesNumber))
        {
            VectorFiles.checkLength(file, entry.codes);
            codes = MappedCodes.open(file, codebook, codeSimilarity(), entry.vectors);
        }
    }

    /** jvector wraps what it cannot load in exceptions of its own. */
    static OnDiskGraphIndex loadGraph(ReadFile file, VectorSimilarityFunction similarity) throws IOException
    {
        try
        {
            return OnDiskGraphIndex.load(() -> new HeaderReader(file), VectorFileHeader.BYTES, similarity);
        }
        catch (RuntimeException e)
        {
            for (Throwable cause = e; cause != null; cause = cause.getCause())
            {
                if (cause instanceof OperationStoppedException)
                    throw (OperationStoppedException) cause;
                if (cause instanceof IOException && !(cause instanceof CorruptVectorFileException))
                    throw (IOException) cause;
            }
            throw new CorruptVectorFileException("The graph in " + file.path() + " cannot be loaded", e);
        }
    }

    /** @return the checksum of the file without the records */
    static int headerChecksum(ReadFile file, RecordLayout layout) throws IOException
    {
        CRC32C crc = new CRC32C();
        VectorFiles.update(crc, file, 0, layout.firstRecord);
        VectorFiles.update(crc, file, layout.end(), file.size());
        return (int) crc.getValue();
    }

    private Path path(Kind kind)
    {
        return directory.file(kind, number(kind));
    }

    private long number(Kind kind)
    {
        switch (kind)
        {
            case CODES:
                return entry.codesNumber;
            case TOKENS:
            case KEYS:
                return entry.namesNumber;
            default:
                return entry.number;
        }
    }

    /** @return why a part, or an accessor, has nothing to give */
    private IllegalStateException unavailable()
    {
        String parts = damagedParts.isEmpty() ? "" : " without " + damagedParts;
        return new IllegalStateException("Segment " + entry.number + " of " + directory.path + " is " + state() + parts
                                         + (failure() == null ? ", or closed" : ""));
    }

    private <T> T available(@Nullable T opened)
    {
        if (opened == null)
            throw unavailable();
        return opened;
    }

    public long number()
    {
        return entry.number;
    }

    /** @return what is damaged of a segment that is {@link FileState#REBUILDABLE} */
    public Set<Part> damagedParts()
    {
        return damagedParts;
    }

    /** @return the number of vectors: their ordinals are below it */
    public int size()
    {
        return entry.vectors;
    }

    /** @return the number of nodes of the graph, which vectors can share */
    public int nodes()
    {
        return entry.nodes;
    }

    /** @return whether the length of every vector is 1, but for rounding */
    public boolean areUnitLength()
    {
        return entry.areUnitLength;
    }

    /**
     * @return the similarity by which codes are compared, in the records too: a code does not keep the length of its
     * vector, so that where all lengths are 1 the cosine is nearer to the dot product of the vectors than that of the codes
     */
    public VectorSimilarityFunction codeSimilarity()
    {
        return entry.areUnitLength && directory.similarity == VectorSimilarityFunction.DOT_PRODUCT
               ? VectorSimilarityFunction.COSINE : directory.similarity;
    }

    /** @return the ids, ascending, those of absent vectors included */
    public SegmentIds ids()
    {
        return available(ids);
    }

    /** @return the ordinal of the vector with the id, -1 when it is not here, or absent */
    public int find(long id)
    {
        int ordinal = ids().find(id);
        return ordinal < 0 || isAbsent(ordinal) ? -1 : ordinal;
    }

    /** @return whether the vector cannot be used: no search returns it and nothing copies it */
    public boolean isAbsent(int ordinal)
    {
        return entry.damaged.contains(ordinal) || entry.unnamed.contains(ordinal);
    }

    /** @return whether the stored vector is damaged, or that of its node: also when the manifest does not list it yet */
    boolean isDamaged(int ordinal)
    {
        return entry.damaged.contains(ordinal) || newlyDamaged.contains(ordinal);
    }

    /** @return a vector with the bytes of a node that others share, -1 when no intact one is known */
    int equalToNode(int node)
    {
        SharedNodes shared = sharedNodes;
        int list = shared == null ? -1 : shared.listOfNode(node);
        return list < 0 ? -1 : shared.equalToNode(list, this::isDamaged);
    }

    /**
     * @return the vectors that no walk finds without the damaged ones, as no equal one can take the place of their node;
     * {@code null} when they are too many to be listed
     */
    @Nullable
    private OrdinalSet withoutNode(OrdinalSet damaged)
    {
        SharedNodes shared = sharedNodes;
        if (shared == null)
            return OrdinalSet.EMPTY;
        IntArrayList without = new IntArrayList();
        for (int i = 0; i < damaged.size(); i++)
        {
            int list = shared.listOfNode(damaged.get(i));
            if (list < 0 || shared.equalToNode(list, damaged::contains) >= 0)
                continue;
            if (without.size() + shared.end(list) - shared.start(list) > MAX_DAMAGED_VECTORS)
                return null;
            for (int entry = shared.start(list); entry < shared.end(list); entry++)
                without.addInt(shared.ordinal(entry));
        }
        return OrdinalSet.of(without.toIntArray());
    }

    /**
     * @return the entry with what was found damaged since it was made, and with the vectors that had such a node. When
     * these are too many they are left out: the graph is then damaged
     * @throws CorruptVectorFileException when no vector is left
     */
    SegmentEntry entryWithNewDamage() throws CorruptVectorFileException
    {
        OrdinalSet damaged = entry.damaged.with(newlyDamaged);
        if (damaged.size() >= entry.vectors)
            throw new CorruptVectorFileException(path(Kind.GRAPH) + " has no stored vector that is intact");
        OrdinalSet without = withoutNode(damaged);
        OrdinalSet all = without == null ? damaged : damaged.with(without);
        return entry.withDamaged(all.size() > MAX_DAMAGED_VECTORS || all.size() >= entry.vectors ? damaged : all);
    }

    /** Calls back with each ordinal whose vector is absent. */
    void forEachAbsent(IntConsumer ordinals)
    {
        OrdinalSet absent = entry.damaged.with(entry.unnamed);
        for (int i = 0; i < absent.size(); i++)
            ordinals.accept(absent.get(i));
    }

    /**
     * @return whether stored vectors were found damaged that the manifest does not list yet: see {@link
     * VectorStoreFiles#withoutDamaged}
     */
    public boolean hasNewDamage()
    {
        return !newlyDamaged.isEmpty();
    }

    OrdinalSet newlyDamaged()
    {
        return newlyDamaged;
    }

    /**
     * Notes that a stored vector is damaged.
     *
     * @return what to throw
     */
    CorruptVectorFileException damagedVector(int ordinal, @Nullable IOException cause)
    {
        noteDamaged(ordinal);
        return new CorruptVectorFileException("The stored vector " + ordinal + " in " + path(Kind.GRAPH) + " is damaged",
                                              cause);
    }

    void noteDamaged(int ordinal)
    {
        if (!isDamaged(ordinal))
            damagedVectors(OrdinalSet.of(ordinal));
    }

    private void damagedVectors(OrdinalSet ordinals)
    {
        int count;
        synchronized (this)
        {
            // beyond the limit the graph is built again, whatever the others are
            if (newlyDamaged.size() <= MAX_DAMAGED_VECTORS)
                newlyDamaged = newlyDamaged.with(ordinals);
            count = entry.damaged.size() + newlyDamaged.size();
        }
        checkUseful(count, ordinals);
    }

    /** With too many of them, or without the node where the walks begin, the graph is of no use any more. */
    private void checkUseful(int count, OrdinalSet ordinals)
    {
        if (count > MAX_DAMAGED_VECTORS || graph != null && ordinals.contains(entryNode()))
            damaged(Part.GRAPH, new CorruptVectorFileException(count + " stored vectors in " + path(Kind.GRAPH)
                                                               + " are damaged, or that of the first node"));
    }

    /**
     * Takes over what is known of a segment that this one replaces.
     *
     * @param repaired what was written again for this one, {@code null} for nothing
     */
    void inheritDamage(VectorSegment replaced, @Nullable Part repaired)
    {
        for (Part part : replaced.damagedParts())
        {
            if (part != repaired)
                damaged(part, replaced.failure());
        }
        OrdinalSet unlisted = replaced.newlyDamaged;
        if (!entry.damaged.containsAll(unlisted))
            damagedVectors(unlisted);
    }

    /**
     * Takes the mappings of the files that are also those of another object of the segment, with their locked memory: there
     * can be no room to lock them twice. Nobody reads this object yet.
     */
    void shareMappings(VectorSegment other)
    {
        SegmentIds otherIds;
        Path otherPath;
        synchronized (other)
        {
            otherIds = other.ids;
            otherPath = other.idsPath;
        }
        if (ids != null && otherIds != null && idsPath.equals(otherPath) && otherIds.file().share())
        {
            ids.file().close();
            ids = otherIds;
        }
        MappedCodes otherCodes = other.codes;
        if (codes != null && otherCodes != null && entry.codesNumber == other.entry.codesNumber && otherCodes.file().share())
        {
            codes.file().close();
            codes = otherCodes;
        }
        SharedNodes otherNodes = other.sharedNodes;
        if (sharedNodes != null && otherNodes != null && otherNodes.file().share())
        {
            sharedNodes.file().close();
            sharedNodes = otherNodes;
        }
    }

    private int entryNode()
    {
        try (OnDiskGraphIndex.View view = graph.getView())
        {
            return view.entryNode().node;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    public SegmentTokens tokens()
    {
        return available(tokens);
    }

    public SegmentKeys keys()
    {
        return available(keys);
    }

    /** @return a reader of the stored vectors that checks each: also of a segment that is {@link FileState#REBUILDABLE} */
    public StoredVectorReader newVectorReader()
    {
        return new StoredVectorReader(this, available(graphFile), directory.vectors.bytes());
    }

    public OnDiskGraphIndex graph()
    {
        return available(graph);
    }

    /**
     * The reader goes on over a stored vector that is damaged, and notes it: see {@link #hasNewDamage}. It throws a {@link
     * CorruptVectorFileException} when a record cannot be that of its node: the segment is then to be verified.
     *
     * @param kept the records that stay in memory
     * @return the reader for a {@code View} of the graph
     */
    public RecordReader newRecordReader(int kept)
    {
        return new RecordReader(graphFile, entry.layout, directory.vectors, graph().getDegree(0), kept, newVectorReader(),
                                directory.nativeBytes);
    }

    /** @return the codes by ordinal, {@code null} when there are none or the records have them */
    @Nullable
    public MappedCodes codes()
    {
        return entry.codes == null ? null : available(codes);
    }

    /** @return the codebook of the codes, in any state, {@code null} when there are none */
    @Nullable
    public Codebook codebook()
    {
        return codebook;
    }

    /** @return {@code null} when each vector has its node */
    @Nullable
    public SharedNodes sharedNodes()
    {
        return entry.sharedNodes == null ? null : available(sharedNodes);
    }

    /**
     * The tokens and the keys are verified now and by {@link VectorSource#finish}, and each vector when it is read. What is
     * found damaged is noted here. A vector that is {@linkplain #isAbsent absent} cannot be read.
     *
     * @return the vectors, to write another segment: also of one whose graph, codes or shared nodes are damaged
     */
    public VectorSource newSource() throws IOException
    {
        StoredVectorReader vectors = newVectorReader();
        SegmentIds sourceIds = ids();
        SegmentTokens sourceTokens = tokens();
        SegmentKeys sourceKeys = keys();
        checkNames();
        return new VectorSource()
        {
            @Override
            public int size()
            {
                return entry.vectors;
            }

            @Override
            public long id(int ordinal)
            {
                return sourceIds.get(ordinal);
            }

            @Override
            public long token(int ordinal)
            {
                return sourceTokens.get(ordinal);
            }

            @Override
            public Bytes key(int ordinal) throws IOException
            {
                return sourceKeys.get(ordinal);
            }

            @Override
            public ByteBuffer stored(int ordinal) throws IOException
            {
                return vectors.read(ordinal);
            }

            @Override
            public boolean areUnitLength()
            {
                return entry.areUnitLength;
            }

            @Override
            public void finish() throws IOException
            {
                checkNames();
            }
        };
    }

    /** Compares the files of the tokens and the keys with their checksums. */
    void checkNames() throws IOException
    {
        try
        {
            check(Kind.TOKENS, entry.tokens);
            check(Kind.KEYS, entry.keys);
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            damaged(Part.NAMES, e);
            throw e;
        }
    }

    void check(Kind kind, FileSum sum) throws IOException
    {
        try (ReadFile file = directory.open(kind, number(kind)))
        {
            VectorFiles.checkSum(file, sum);
        }
    }

    /**
     * Reads every file, and compares the checksums; not the codebook, which has {@link Codebook#verify}. What is damaged
     * changes the state, but for stored vectors: see {@link #hasNewDamage}. A damaged copy of the ids is written again.
     * Whoever uses the segment can go on.
     *
     * @return the state
     * @throws IOException when a file cannot be read, which says nothing of its content
     */
    public FileState verify() throws IOException
    {
        if (state() == FileState.LOST || state() == FileState.UNREADABLE)
            return state();
        try
        {
            SegmentIds before = ids;
            openIds(true);
            if (ids != before)
                load(ids.file());
            verifyGraph();
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            fail(FileState.LOST, e);
            return state();
        }
        unlessDamaged(Part.NAMES, () -> {
            check(Kind.TOKENS, entry.tokens);
            check(Kind.KEYS, entry.keys);
        });
        if (entry.codes != null)
            unlessDamaged(Part.CODES, () -> check(Kind.CODES, entry.codes));
        if (entry.sharedNodes != null)
            unlessDamaged(Part.SHARED_NODES, () -> check(Kind.SHARED_NODES, entry.sharedNodes));
        return state();
    }

    /** @throws CorruptVectorFileException when no stored vector is intact */
    private void verifyGraph() throws IOException
    {
        SegmentIds checksums = ids;
        RecordLayout layout = entry.layout;
        int vectorBytes = directory.vectors.bytes();
        CRC32C rest = new CRC32C();
        IntArrayList damaged = new IntArrayList();
        int count = 0;
        long length;
        try (ReadFile file = new ReadFile(path(Kind.GRAPH)))
        {
            length = file.size();
            SequentialReader reader = new SequentialReader(file, vectorBytes);
            for (int ordinal = 0; ordinal < entry.vectors; ordinal++)
            {
                reader.update(rest, layout.storedVector(ordinal));
                ByteBuffer vector = reader.next(vectorBytes);
                if (vector != null && StoredVectors.checksum(vector) == checksums.checksum(ordinal))
                    continue;
                count++;
                // beyond that the numbers of the others do not matter, as the graph is built again
                if (damaged.size() <= MAX_DAMAGED_VECTORS && !entry.damaged.contains(ordinal))
                    damaged.addInt(ordinal);
            }
            reader.update(rest, length);
        }
        if (count == entry.vectors)
            throw new CorruptVectorFileException(path(Kind.GRAPH) + " has no stored vector that is intact");
        if (!damaged.isEmpty())
            damagedVectors(OrdinalSet.of(damaged.toIntArray()));
        if (length != entry.graph.length || (int) rest.getValue() != entry.graph.checksum)
            damaged(Part.GRAPH, new CorruptVectorFileException(path(Kind.GRAPH) + " does not match its checksum"));
    }

    /** @return the files that searches read at every step: the ids, the codes and the shared nodes */
    private List<MappedFile> residentFiles()
    {
        List<MappedFile> files = new ArrayList<>(3);
        if (ids != null)
            files.add(ids.file());
        if (codes != null)
            files.add(codes.file());
        if (sharedNodes != null)
            files.add(sharedNodes.file());
        return files;
    }

    /**
     * Locks in memory what is not locked yet of the files that searches read at every step. It blocks while they are
     * read from the disk. It can be called again when memory comes free.
     */
    public void lockInMemory()
    {
        for (MappedFile file : residentFiles())
            file.lock(directory.locker);
    }

    /** Locks the files that searches read at every step, and reads those that are not locked. It blocks meanwhile. */
    void loadInMemory()
    {
        for (MappedFile file : residentFiles())
            load(file);
    }

    private void load(MappedFile file)
    {
        if (!file.lock(directory.locker))
            file.readAhead();
    }

    /** @return the bytes that are locked in memory */
    public long lockedBytes()
    {
        long bytes = 0;
        for (MappedFile file : residentFiles())
            bytes += file.lockedBytes();
        return bytes;
    }

    /** @return the bytes that should be locked in memory and are not */
    public long unlockedBytes()
    {
        long bytes = 0;
        for (MappedFile file : residentFiles())
            bytes += file.mappedBytes() - file.lockedBytes();
        return bytes;
    }

    /** @return why there are {@link #unlockedBytes}, {@code null} when there are none or nobody has tried */
    @Nullable
    public String lockFailure()
    {
        for (MappedFile file : residentFiles())
        {
            if (file.lockFailure() != null)
                return file.lockFailure();
        }
        return null;
    }

    @Override
    List<Path> paths()
    {
        List<Path> paths = new ArrayList<>(List.of(path(Kind.GRAPH), path(Kind.TOKENS), path(Kind.KEYS)));
        paths.addAll(directory.copies(Kind.IDS, entry.number));
        if (entry.codes != null)
            paths.add(path(Kind.CODES));
        if (entry.sharedNodes != null)
            paths.add(path(Kind.SHARED_NODES));
        return paths;
    }

    @Override
    List<Path> ownPaths()
    {
        return ownPaths;
    }

    @Override
    void closeFiles()
    {
        close(graph);
        graph = null;
        if (codes != null)
            codes.file().close();
        codes = null;
        if (sharedNodes != null)
            sharedNodes.file().close();
        sharedNodes = null;
        if (ids != null)
            ids.file().close();
        ids = null;
        synchronized (this)
        {
            for (SegmentIds replaced : replacedIds)
                replaced.file().close();
            replacedIds.clear();
        }
        if (tokens != null)
            tokens.file().close();
        tokens = null;
        if (keys != null)
            keys.file().close();
        keys = null;
        close(graphFile);
        graphFile = null;
    }
}
