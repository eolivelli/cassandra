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
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.vector.SegmentEntry.CodePlacement;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * An immutable part of a store: its vectors by ordinal, which is the rank of their id, and a graph to search them. The
 * files of the graph, the ids, the tokens and the keys always exist; that of the codes only when the records do not
 * have them, and that of the shared nodes only when a node is shared.
 * <p>
 * The accessors are for whoever holds a reference. Those that return a reader, or a source, give one thread its own.
 * They throw an {@link IllegalStateException} for what is damaged or was not read.
 */
public final class VectorSegment extends SharedFiles
{
    /** What can be made again from the vectors. */
    public enum Part
    {
        GRAPH, CODES, SHARED_NODES
    }

    final SegmentEntry entry;
    /** What was written for this object, and not taken from an earlier one of the same segment. */
    private final List<Path> ownPaths;
    private volatile Set<Part> damagedParts = Collections.emptySet();

    private LongColumn ids;
    private LongColumn tokens;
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
     * by {@link #verify}, and those of the vectors also when another segment is made from them.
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
        openVectors();
        unlessDamaged(Part.GRAPH, this::openGraph);
        if (entry.sharedNodes != null)
            unlessDamaged(Part.SHARED_NODES, this::openSharedNodes);
        if (damagedParts.isEmpty())
            unlessDamaged(Part.GRAPH, this::checkRecords);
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

    private void openVectors() throws IOException
    {
        try (ReadFile file = directory.open(Kind.IDS, entry.number))
        {
            VectorFiles.checkSum(file, entry.ids);
            ids = LongColumn.open(file, entry.vectors);
        }
        try (ReadFile file = directory.open(Kind.TOKENS, entry.number))
        {
            VectorFiles.checkLength(file, entry.tokens);
            tokens = LongColumn.open(file, entry.vectors);
        }
        try (ReadFile file = directory.open(Kind.KEYS, entry.number))
        {
            VectorFiles.checkLength(file, entry.keys);
            keys = SegmentKeys.open(file, entry.vectors);
        }
        // a header that is damaged does not matter here: the vectors are read at the offset in the manifest
        graphFile = new ReadFile(path(Kind.GRAPH));
        fullVectors();
    }

    private void openGraph() throws IOException
    {
        Path path = graphFile.path();
        VectorFileHeader.check(graphFile, Kind.GRAPH, directory.id, entry.number);
        VectorFiles.checkLength(graphFile, entry.graph);
        if (headerChecksum(graphFile, entry.layout, entry.fullVectorsOffset, entry.fullVectorsLength(directory.dimension))
            != entry.graphHeaderChecksum)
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
            codes = MappedCodes.open(file, codebook, directory.similarity, entry.vectors);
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

    /** @return the checksum of the file without the records and the full vectors */
    static int headerChecksum(ReadFile file, RecordLayout layout, long fullVectorsOffset, long fullVectorsLength)
    throws IOException
    {
        CRC32C crc = new CRC32C();
        VectorFiles.update(crc, file, 0, layout.firstRecord);
        VectorFiles.update(crc, file, layout.start(layout.size - 1) + layout.recordBytes, fullVectorsOffset);
        VectorFiles.update(crc, file, fullVectorsOffset + fullVectorsLength, file.size());
        return (int) crc.getValue();
    }

    private Path path(Kind kind)
    {
        return directory.file(kind, kind == Kind.CODES ? entry.codesNumber : entry.number);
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

    /** @return the ids, ascending */
    public LongColumn ids()
    {
        return available(ids);
    }

    public LongColumn tokens()
    {
        return available(tokens);
    }

    public SegmentKeys keys()
    {
        return available(keys);
    }

    /** Nothing new is to use it: segments will keep no vectors in full precision, and then it goes. */
    public FullVectors fullVectors() throws IOException
    {
        return new FullVectors(available(graphFile), entry.fullVectorsOffset, entry.fullVectorsLength(directory.dimension),
                               directory.dimension);
    }

    public OnDiskGraphIndex graph()
    {
        return available(graph);
    }

    /**
     * The reader throws a {@link CorruptVectorFileException} when a record cannot be that of its node: the segment is
     * then to be verified.
     *
     * @param kept the records that stay in memory
     * @return the reader for a {@code View} of the graph
     */
    public RecordReader newRecordReader(int kept)
    {
        return new RecordReader(graphFile, entry.layout, graph().getDegree(0), kept);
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
     * The tokens and the keys are verified first, and the vectors while they are read: {@link VectorSource#finish} tells
     * whether what was read is intact. Damage makes this segment {@link FileState#LOST}. Vectors that the caller leaves
     * out are read too.
     *
     * @return the vectors, to write another segment: also of one that is {@link FileState#REBUILDABLE}
     */
    public VectorSource newSource() throws IOException
    {
        FullVectors vectors = fullVectors();
        LongColumn sourceIds = ids();
        LongColumn sourceTokens = tokens();
        SegmentKeys sourceKeys = keys();
        unlessLost(() -> {
            check(Kind.TOKENS, entry.tokens);
            check(Kind.KEYS, entry.keys);
        });
        return new VectorSource()
        {
            private CRC32C crc = new CRC32C();
            /** The first vector that the checksum does not have. */
            private int next;
            private VectorFloat<?> last;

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
            public VectorFloat<?> vector(int ordinal) throws IOException
            {
                Objects.checkIndex(ordinal, entry.vectors);
                if (ordinal == next - 1)
                    return last;
                if (ordinal < next)
                {
                    finish();
                    crc = new CRC32C();
                    next = 0;
                }
                readTo(ordinal);
                return last;
            }

            private void readTo(int ordinal) throws IOException
            {
                while (next <= ordinal)
                {
                    last = vectors.read(next);
                    crc.update(vectors.bytes());
                    next++;
                }
            }

            @Override
            public void finish() throws IOException
            {
                readTo(entry.vectors - 1);
                unlessLost(() -> checkFullVectors((int) crc.getValue()));
            }
        };
    }

    private void checkFullVectors(int checksum) throws CorruptVectorFileException
    {
        if (checksum != entry.fullVectorsChecksum)
            throw new CorruptVectorFileException("The vectors in " + path(Kind.GRAPH) + " do not match their checksum");
    }

    private void unlessLost(Action action) throws IOException
    {
        try
        {
            action.run();
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            fail(FileState.LOST, e);
            throw e;
        }
    }

    private void check(Kind kind, FileSum sum) throws IOException
    {
        try (ReadFile file = directory.open(kind, kind == Kind.CODES ? entry.codesNumber : entry.number))
        {
            VectorFiles.checkSum(file, sum);
        }
    }

    /**
     * Reads every file, and compares the checksums; not the codebook, which has {@link Codebook#verify}. What is damaged
     * changes the state. Whoever uses the segment can go on.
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
            check(Kind.IDS, entry.ids);
            check(Kind.TOKENS, entry.tokens);
            check(Kind.KEYS, entry.keys);
            try (ReadFile file = new ReadFile(path(Kind.GRAPH)))
            {
                long length = entry.fullVectorsLength(directory.dimension);
                checkFullVectors(VectorFiles.checksum(file, entry.fullVectorsOffset, length));
            }
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            fail(FileState.LOST, e);
            return state();
        }
        unlessDamaged(Part.GRAPH, () -> check(Kind.GRAPH, entry.graph));
        if (entry.codes != null)
            unlessDamaged(Part.CODES, () -> check(Kind.CODES, entry.codes));
        if (entry.sharedNodes != null)
            unlessDamaged(Part.SHARED_NODES, () -> check(Kind.SHARED_NODES, entry.sharedNodes));
        return state();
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
        {
            if (!file.lock(directory.locker))
                file.readAhead();
        }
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
        List<Path> paths = new ArrayList<>(List.of(path(Kind.GRAPH), path(Kind.IDS), path(Kind.TOKENS), path(Kind.KEYS)));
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
