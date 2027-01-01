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
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * An immutable part of a store: its vectors by ordinal, which is the rank of their id, and a graph to search them. The
 * files of the graph, the ids, the tokens and the keys always exist; that of the codes only when the records do not
 * have them, and that of the shared nodes only when a node is shared.
 * <p>
 * The accessors are for whoever holds a reference. Those that return a reader, or a source, give one thread its own.
 */
public final class VectorSegment extends SharedFiles
{
    public enum State
    {
        /** It can be searched. */
        READY,
        /** The graph, the codes or the shared nodes are damaged, the vectors, ids, tokens and keys are not. */
        REBUILDABLE,
        /** Vectors, ids, tokens or keys are damaged: nothing of the segment can be used. */
        LOST
    }

    private final StoreDirectory directory;
    final SegmentEntry entry;
    private State state = State.READY;
    @Nullable
    private IOException failure;

    private LongColumn ids;
    private LongColumn tokens;
    private SegmentKeys keys;
    private FileChannel graphFile;
    private OnDiskGraphIndex graph;
    @Nullable
    private final Codebook codebook;
    @Nullable
    private MappedCodes codes;
    @Nullable
    private SharedNodes sharedNodes;

    private VectorSegment(StoreDirectory directory, SegmentEntry entry, @Nullable Codebook codebook)
    {
        this.directory = directory;
        this.entry = entry;
        this.codebook = codebook;
    }

    /**
     * Opens the files. Their lengths, their headers and what the manifest has of the graph are checked, and the
     * checksums of what is small or read at once: the ids, the shared nodes and the header of the graph. Only when one
     * of these checks fails is every checksum that tells whether the vectors can be saved.
     *
     * @param codebook that of the entry, {@code null} when it has none or when it cannot be read
     * @return the segment, in the state in which its files are
     * @throws IOException when a file cannot be read, which says nothing of its content
     */
    static VectorSegment open(StoreDirectory directory, SegmentEntry entry, @Nullable Codebook codebook) throws IOException
    {
        VectorSegment segment = new VectorSegment(directory, entry, codebook);
        try
        {
            segment.open();
            return segment;
        }
        catch (IOException | RuntimeException | Error e)
        {
            segment.closeFiles();
            throw e;
        }
    }

    private void open() throws IOException
    {
        try
        {
            openVectors();
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            fail(State.LOST, e);
            return;
        }
        try
        {
            openGraph();
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            fail(areVectorsIntact() ? State.REBUILDABLE : State.LOST, e);
        }
        lockInMemory();
    }

    private void fail(State state, IOException failure)
    {
        this.state = state;
        this.failure = failure;
        closeGraph();
        if (state == State.LOST)
            closeFiles();
    }

    private void openVectors() throws IOException
    {
        try (FileChannel file = directory.open(Kind.IDS, entry.number))
        {
            VectorFiles.checkSum(file, path(Kind.IDS), entry.ids);
            ids = LongColumn.open(file, path(Kind.IDS), entry.vectors);
        }
        try (FileChannel file = directory.open(Kind.TOKENS, entry.number))
        {
            VectorFiles.checkLength(file, path(Kind.TOKENS), entry.tokens);
            tokens = LongColumn.open(file, path(Kind.TOKENS), entry.vectors);
        }
        try (FileChannel file = directory.open(Kind.KEYS, entry.number))
        {
            VectorFiles.checkLength(file, path(Kind.KEYS), entry.keys);
            keys = SegmentKeys.open(file, path(Kind.KEYS), entry.vectors);
        }
        // a header that is damaged does not matter here: the vectors are read at the offset in the manifest
        graphFile = FileChannel.open(path(Kind.GRAPH));
        fullVectors();
    }

    private void openGraph() throws IOException
    {
        Path path = path(Kind.GRAPH);
        VectorFileHeader.check(graphFile, path, Kind.GRAPH, directory.id, entry.number);
        VectorFiles.checkLength(graphFile, path, entry.graph);
        if (headerChecksum(graphFile, entry.layout, entry.fullVectorsOffset, entry.fullVectorsLength(directory.dimension))
            != entry.graphHeaderChecksum)
            throw new CorruptVectorFileException("The header of the graph in " + path + " does not match its checksum");
        graph = loadGraph(graphFile, path, directory.similarity);
        RecordLayout layout = RecordLayout.of(graph);
        if (graph.getDimension() != directory.dimension || graph.size(0) != entry.nodes || !layout.equals(entry.layout))
            throw new CorruptVectorFileException(path + " has " + graph.size(0) + " nodes of dimension " + graph.getDimension()
                                                 + " in " + layout + ", not " + entry.nodes + " of dimension "
                                                 + directory.dimension + " in " + entry.layout);
        boolean hasCodes = graph.getFeatures().containsKey(FeatureId.FUSED_PQ);
        if (hasCodes != (entry.codePlacement == SegmentEntry.CodePlacement.RECORDS))
            throw new CorruptVectorFileException("The records of " + path + (hasCodes ? " have codes" : " have no codes"));

        if (entry.sharedNodes != null)
        {
            try (FileChannel file = directory.open(Kind.SHARED_NODES, entry.number))
            {
                VectorFiles.checkSum(file, path(Kind.SHARED_NODES), entry.sharedNodes);
                sharedNodes = SharedNodes.open(file, path(Kind.SHARED_NODES));
            }
            if (sharedNodes.vectorsWithoutNode() != entry.vectors - entry.nodes)
                throw new CorruptVectorFileException(path(Kind.SHARED_NODES) + " has the nodes of "
                                                     + sharedNodes.vectorsWithoutNode() + " vectors, not of "
                                                     + (entry.vectors - entry.nodes));
        }
        SharedNodes shared = sharedNodes;
        layout.check(graphFile, ordinal -> shared == null || shared.nodeOf(ordinal) == ordinal);

        if (entry.codePlacement != SegmentEntry.CodePlacement.NONE && codebook == null)
            throw new CorruptVectorFileException("The codebook " + entry.codebook + " of segment " + entry.number
                                                 + " of " + directory.path + " cannot be read");
        if (entry.codes != null)
        {
            try (FileChannel file = directory.open(Kind.CODES, entry.number))
            {
                VectorFiles.checkLength(file, path(Kind.CODES), entry.codes);
                codes = MappedCodes.open(file, path(Kind.CODES), codebook, directory.similarity, entry.vectors);
            }
        }
    }

    /** jvector wraps what it cannot load in exceptions of its own. */
    static OnDiskGraphIndex loadGraph(FileChannel file, Path path, VectorSimilarityFunction similarity) throws IOException
    {
        try
        {
            return OnDiskGraphIndex.load(() -> new ChannelReader(file), VectorFileHeader.BYTES, similarity);
        }
        catch (RuntimeException e)
        {
            for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause())
            {
                if (cause instanceof IOException && !(cause instanceof CorruptVectorFileException))
                    throw (IOException) cause;
            }
            throw new CorruptVectorFileException("The graph in " + path + " cannot be loaded", e);
        }
    }

    /** @return the checksum of the file without the records and the full vectors */
    static int headerChecksum(FileChannel file, RecordLayout layout, long fullVectorsOffset, long fullVectorsLength)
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
        return directory.file(kind, entry.number);
    }

    public long number()
    {
        return entry.number;
    }

    public State state()
    {
        return state;
    }

    /** @return why the segment is not {@link State#READY} */
    @Nullable
    public IOException failure()
    {
        return failure;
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
        return ids;
    }

    public LongColumn tokens()
    {
        return tokens;
    }

    public SegmentKeys keys()
    {
        return keys;
    }

    public FullVectors fullVectors() throws IOException
    {
        return new FullVectors(graphFile, entry.fullVectorsOffset, entry.fullVectorsLength(directory.dimension),
                               directory.dimension);
    }

    public OnDiskGraphIndex graph()
    {
        return graph;
    }

    /**
     * @param kept the records that stay in memory
     * @return the reader for a {@code View} of the graph
     */
    public RecordReader newRecordReader(int kept)
    {
        return new RecordReader(graphFile, entry.layout, kept);
    }

    /** @return the codes by ordinal, {@code null} when there are none or the records have them */
    @Nullable
    public MappedCodes codes()
    {
        return codes;
    }

    /** @return the codebook of the codes, {@code null} when there are none */
    @Nullable
    public Codebook codebook()
    {
        return codebook;
    }

    /** @return {@code null} when each vector has its node */
    @Nullable
    public SharedNodes sharedNodes()
    {
        return sharedNodes;
    }

    /** @return the vectors, to write another segment: also of one that is {@link State#REBUILDABLE} */
    public VectorSource newSource() throws IOException
    {
        FullVectors vectors = fullVectors();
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
                return ids.get(ordinal);
            }

            @Override
            public long token(int ordinal)
            {
                return tokens.get(ordinal);
            }

            @Override
            public Bytes key(int ordinal) throws IOException
            {
                return keys.get(ordinal);
            }

            @Override
            public VectorFloat<?> vector(int ordinal) throws IOException
            {
                return vectors.read(ordinal);
            }
        };
    }

    /**
     * Reads every file, and compares the checksums. The state of the open segment does not change.
     *
     * @return the state in which the files are
     */
    public State verify() throws IOException
    {
        if (!areVectorsIntact())
            return State.LOST;
        boolean isGraphIntact = isIntact(Kind.GRAPH, entry.graph)
                                && (entry.codes == null || isIntact(Kind.CODES, entry.codes))
                                && (entry.sharedNodes == null || isIntact(Kind.SHARED_NODES, entry.sharedNodes))
                                && (codebook == null) == (entry.codebook == SegmentEntry.NO_CODEBOOK)
                                && (codebook == null || isIntact(Kind.CODEBOOK, entry.codebook, codebook.entry.file));
        return isGraphIntact ? State.READY : State.REBUILDABLE;
    }

    private boolean areVectorsIntact() throws IOException
    {
        long length = entry.fullVectorsLength(directory.dimension);
        try (FileChannel file = FileChannel.open(path(Kind.GRAPH)))
        {
            if (VectorFiles.checksum(file, entry.fullVectorsOffset, length) != entry.fullVectorsChecksum)
                return false;
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            return false;
        }
        return isIntact(Kind.IDS, entry.ids) && isIntact(Kind.TOKENS, entry.tokens) && isIntact(Kind.KEYS, entry.keys);
    }

    private boolean isIntact(Kind kind, FileSum sum) throws IOException
    {
        return isIntact(kind, entry.number, sum);
    }

    private boolean isIntact(Kind kind, long number, FileSum sum) throws IOException
    {
        try (FileChannel file = directory.open(kind, number))
        {
            VectorFiles.checkSum(file, directory.file(kind, number), sum);
            return true;
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            return false;
        }
    }

    /** @return the files that searches read at every step: the ids, the codes and the shared nodes */
    private List<MappedFile> residentFiles()
    {
        if (state != State.READY)
            return List.of();
        List<MappedFile> files = new ArrayList<>(3);
        files.add(ids.file());
        if (codes != null)
            files.add(codes.file());
        if (sharedNodes != null)
            files.add(sharedNodes.file());
        return files;
    }

    /**
     * Locks in memory what is not locked yet of the files that searches read at every step. It blocks while they are
     * read from the disk. It is called when the segment is opened, and can be called again when memory comes free.
     */
    public void lockInMemory()
    {
        for (MappedFile file : residentFiles())
            file.lock(directory.locker);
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

    /** @return why there are {@link #unlockedBytes}, {@code null} when there are none */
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

    private void closeGraph()
    {
        close(graph);
        graph = null;
        if (codes != null)
            codes.file().close();
        codes = null;
        if (sharedNodes != null)
            sharedNodes.file().close();
        sharedNodes = null;
    }

    @Override
    void closeFiles()
    {
        closeGraph();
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
