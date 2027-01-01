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

import io.github.jbellis.jvector.quantization.ProductQuantization;

/**
 * What the training of a kind of code gives. Product quantization ({@value #PQ}) is the only kind. The file has, after
 * the header, what jvector writes of it for its format {@value #JVECTOR_FORMAT}. A code is one byte for each subspace:
 * the number of its centroid.
 */
public final class Codebook
{
    public static final String PQ = "pq";
    /** The version of the encoding of {@link #PQ}: that of the file and that of the codes. */
    static final int PQ_ENCODING = 1;
    private static final int JVECTOR_FORMAT = 7;

    final Entry entry;
    private final ProductQuantization quantization;

    private Codebook(Entry entry, ProductQuantization quantization)
    {
        this.entry = entry;
        this.quantization = quantization;
    }

    /** What the manifest records of a codebook. */
    static final class Entry
    {
        final long number;
        final String kind;
        final int encoding;
        final int codeBytes;
        final FileSum file;

        Entry(long number, String kind, int encoding, int codeBytes, FileSum file)
        {
            this.number = number;
            this.kind = kind;
            this.encoding = encoding;
            this.codeBytes = codeBytes;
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

    public ProductQuantization quantization()
    {
        return quantization;
    }

    static Codebook write(Path path, StoreId store, long number, ProductQuantization quantization) throws IOException
    {
        try (VectorFileWriter out = new VectorFileWriter(path, VectorFileHeader.Kind.CODEBOOK, store, number))
        {
            quantization.write(out, JVECTOR_FORMAT);
            return new Codebook(new Entry(number, PQ, PQ_ENCODING, quantization.getSubspaceCount(), out.finish()),
                                quantization);
        }
    }

    static Codebook open(Path path, StoreId store, Entry entry, int dimension) throws IOException
    {
        try (FileChannel file = FileChannel.open(path, StandardOpenOption.READ))
        {
            VectorFileHeader.check(file, path, VectorFileHeader.Kind.CODEBOOK, store, entry.number);
            VectorFiles.checkSum(file, path, entry.file);
            ChannelReader in = new ChannelReader(file);
            in.seek(VectorFileHeader.BYTES);
            ProductQuantization quantization = ProductQuantization.load(in);
            if (quantization.getSubspaceCount() != entry.codeBytes || quantization.getOriginalDimension() != dimension)
                throw new CorruptVectorFileException(path + " makes codes of " + quantization.getSubspaceCount()
                                                     + " bytes of vectors of dimension " + quantization.getOriginalDimension()
                                                     + ", not of " + entry.codeBytes + " bytes of dimension " + dimension);
            return new Codebook(entry, quantization);
        }
    }
}
