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
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.disk.ByteBufferReader;
import io.github.jbellis.jvector.quantization.MutablePQVectors;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.types.ByteSequence;

import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

/**
 * What the training of a kind of code gives. Product quantization ({@value #PQ}) is the only kind. The file has, after
 * the header, what jvector writes of it for its format {@value #JVECTOR_FORMAT}; there are two copies of it. A code is
 * one byte for each subspace: the number of its centroid.
 * <p>
 * It is in memory, so that no file is open.
 */
public final class Codebook extends SharedFiles
{
    public static final String PQ = "pq";
    /** The version of the encoding of {@link #PQ}: that of the file and that of the codes. */
    static final int PQ_ENCODING = 1;
    private static final int JVECTOR_FORMAT = 7;

    final Entry entry;
    /** {@code null} unless the state is {@link FileState#READY}. */
    @Nullable
    private final ProductQuantization quantization;

    private Codebook(StoreDirectory directory, Listing listing, Entry entry, @Nullable ProductQuantization quantization)
    {
        super(directory, listing);
        this.entry = entry;
        this.quantization = quantization;
        directory.opened(paths());
    }

    /** What the manifest records of a codebook. */
    static final class Entry
    {
        final long number;
        final String kind;
        final int encoding;
        final int codeBytes;
        final long training;
        final long trainedVectors;
        final FileSum file;

        Entry(long number, String kind, int encoding, int codeBytes, long training, long trainedVectors, FileSum file)
        {
            this.number = number;
            this.kind = kind;
            this.encoding = encoding;
            this.codeBytes = codeBytes;
            this.training = training;
            this.trainedVectors = trainedVectors;
            this.file = file;
        }
    }

    public long number()
    {
        return entry.number;
    }

    public String kind()
    {
        return entry.kind;
    }

    public int codeBytes()
    {
        return entry.codeBytes;
    }

    /** @return the number of the training, the same in every store that has its codebook; a later one is higher */
    public long training()
    {
        return entry.training;
    }

    /** @return how many vectors the index had at the training */
    public long trainedVectors()
    {
        return entry.trainedVectors;
    }

    /** @throws IllegalStateException when the codebook is not {@link FileState#READY} */
    public ProductQuantization quantization()
    {
        if (quantization == null)
            throw new IllegalStateException("The codebook " + entry.number + " of " + directory.path + " is " + state());
        return quantization;
    }

    /** @return the code of a stored vector. The same bytes always get the same code */
    ByteSequence<?> encode(ByteBuffer stored) throws IOException
    {
        return quantization().encode(directory.vectors.decode(stored));
    }

    /**
     * Encodes stored vectors for the construction of a graph, in pieces: one array for the codes of a large segment would
     * need more room in one place than the heap often has.
     *
     * @return the codes by ordinal
     */
    public PQVectors encodeAll(VectorSource vectors) throws IOException
    {
        MutablePQVectors codes = new MutablePQVectors(quantization());
        for (int i = 0; i < vectors.size(); i++)
            codes.encodeAndSet(i, directory.vectors.decode(vectors.stored(i)));
        return codes;
    }

    /** Writes and syncs both copies. After a failure no file is left. */
    static Codebook write(StoreDirectory directory, long number, ProductQuantization quantization, long training,
                          long trainedVectors) throws IOException
    {
        List<Path> created = new ArrayList<>();
        try
        {
            FileSum file = null;
            for (Path copy : directory.copies(Kind.CODEBOOK, number))
            {
                try (VectorFileWriter out = new VectorFileWriter(copy, Kind.CODEBOOK, directory.id, number))
                {
                    created.add(copy);
                    quantization.write(out, JVECTOR_FORMAT);
                    file = out.finish();
                }
            }
            VectorFiles.syncDirectory(directory.path);
            return new Codebook(directory, Listing.NEW, new Entry(number, PQ, PQ_ENCODING, quantization.getSubspaceCount(),
                                                                  training, trainedVectors, file), quantization);
        }
        catch (IOException | RuntimeException | Error e)
        {
            directory.deleteNew(created);
            throw e;
        }
    }

    /**
     * Opens what a manifest lists, in the state in which its files are, and repairs a copy.
     */
    static Codebook open(StoreDirectory directory, Entry entry, Listing listing) throws UnsupportedVectorStoreException
    {
        try
        {
            TwoCopies<ProductQuantization> copies = read(directory, entry);
            copies.repair(directory);
            return new Codebook(directory, listing, entry, copies.value);
        }
        catch (UnsupportedVectorStoreException e)
        {
            throw e;
        }
        catch (IOException e)
        {
            Codebook codebook = new Codebook(directory, listing, entry, null);
            codebook.fail(FileState.of(e), e);
            return codebook;
        }
    }

    private static TwoCopies<ProductQuantization> read(StoreDirectory directory, Entry entry) throws IOException
    {
        return TwoCopies.read(directory, Kind.CODEBOOK, entry.number,
                              (content, path) -> parse(content, path, entry, directory.dimension));
    }

    private static ProductQuantization parse(ByteBuffer content, Path path, Entry entry, int dimension) throws IOException
    {
        CRC32C crc = new CRC32C();
        crc.update(content.duplicate());
        FileSum sum = new FileSum(content.capacity(), (int) crc.getValue());
        if (!sum.equals(entry.file))
            throw new CorruptVectorFileException(path + " is " + sum + ", not " + entry.file);
        content.position(VectorFileHeader.BYTES);
        ProductQuantization quantization = ProductQuantization.load(new ByteBufferReader(content));
        if (quantization.getSubspaceCount() != entry.codeBytes || quantization.getOriginalDimension() != dimension)
            throw new CorruptVectorFileException(path + " makes codes of " + quantization.getSubspaceCount()
                                                 + " bytes of vectors of dimension " + quantization.getOriginalDimension()
                                                 + ", not of " + entry.codeBytes + " bytes of dimension " + dimension);
        return quantization;
    }

    /**
     * Reads both copies, and writes a damaged one again. The codebook in memory stays as it is.
     *
     * @return {@link FileState#LOST} when neither copy is intact
     */
    public FileState verify() throws IOException
    {
        try
        {
            read(directory, entry).repair(directory);
            return FileState.READY;
        }
        catch (CorruptVectorFileException | NoSuchFileException e)
        {
            return FileState.LOST;
        }
    }

    @Override
    List<Path> paths()
    {
        return directory.copies(Kind.CODEBOOK, entry.number);
    }

    @Override
    void closeFiles()
    {
    }
}
