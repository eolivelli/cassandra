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
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * What the manifest records of a segment.
 */
final class SegmentEntry
{
    /** Where the codes that a walk compares are. */
    enum CodePlacement
    {
        /** There are none: a walk compares the vectors of the records. */
        NONE(0),
        /** In a file of their own, by ordinal. */
        FILE(1),
        /** In the record of each node, those of its neighbours. */
        RECORDS(2);

        final int code;

        CodePlacement(int code)
        {
            this.code = code;
        }

        static CodePlacement of(int code) throws CorruptVectorFileException
        {
            for (CodePlacement placement : values())
            {
                if (placement.code == code)
                    return placement;
            }
            throw new CorruptVectorFileException("No placement of codes has the number " + code);
        }
    }

    static final long NO_CODEBOOK = -1;

    final long number;
    final int vectors;
    final int nodes;
    /** Whether the length of every vector is 1, but for rounding. */
    final boolean areUnitLength;
    final CodePlacement codePlacement;
    /** {@link #NO_CODEBOOK} without codes. */
    final long codebook;
    final FileSum graph;
    /** The checksum of the graph file without its records and its full vectors: what jvector loads. */
    final int graphHeaderChecksum;
    final long fullVectorsOffset;
    final int fullVectorsChecksum;
    final RecordLayout layout;
    final FileSum ids;
    final FileSum tokens;
    final FileSum keys;
    /** That of the code file: another than {@link #number} when the codes were made again. */
    final long codesNumber;
    @Nullable
    final FileSum codes;
    @Nullable
    final FileSum sharedNodes;

    SegmentEntry(long number, int vectors, int nodes, boolean areUnitLength, CodePlacement codePlacement, long codebook,
                 FileSum graph, int graphHeaderChecksum, long fullVectorsOffset, int fullVectorsChecksum,
                 RecordLayout layout, FileSum ids, FileSum tokens, FileSum keys, long codesNumber,
                 @Nullable FileSum codes, @Nullable FileSum sharedNodes)
    {
        this.number = number;
        this.vectors = vectors;
        this.nodes = nodes;
        this.areUnitLength = areUnitLength;
        this.codePlacement = codePlacement;
        this.codebook = codebook;
        this.graph = graph;
        this.graphHeaderChecksum = graphHeaderChecksum;
        this.fullVectorsOffset = fullVectorsOffset;
        this.fullVectorsChecksum = fullVectorsChecksum;
        this.layout = layout;
        this.ids = ids;
        this.tokens = tokens;
        this.keys = keys;
        this.codesNumber = codesNumber;
        this.codes = codes;
        this.sharedNodes = sharedNodes;
    }

    /** @return the entry of the same segment with other codes, in a file of their own */
    SegmentEntry withCodes(long codebook, long codesNumber, FileSum codes)
    {
        return new SegmentEntry(number, vectors, nodes, areUnitLength, CodePlacement.FILE, codebook, graph,
                                graphHeaderChecksum, fullVectorsOffset, fullVectorsChecksum, layout, ids, tokens, keys,
                                codesNumber, codes, sharedNodes);
    }

    long fullVectorsLength(int dimension)
    {
        return vectors * (long) dimension * Float.BYTES;
    }

    void write(DataOutputPlus out) throws IOException
    {
        out.writeLong(number);
        out.writeInt(vectors);
        out.writeInt(nodes);
        out.writeBoolean(areUnitLength);
        out.writeByte(codePlacement.code);
        out.writeLong(codebook);
        write(out, graph);
        out.writeInt(graphHeaderChecksum);
        out.writeLong(fullVectorsOffset);
        out.writeInt(fullVectorsChecksum);
        out.writeLong(layout.firstRecord);
        out.writeInt(layout.recordBytes);
        out.writeInt(layout.recordsPerGroup);
        out.writeInt(layout.groupBytes);
        write(out, ids);
        write(out, tokens);
        write(out, keys);
        out.writeLong(codesNumber);
        out.writeBoolean(codes != null);
        if (codes != null)
            write(out, codes);
        out.writeBoolean(sharedNodes != null);
        if (sharedNodes != null)
            write(out, sharedNodes);
    }

    static SegmentEntry read(DataInputPlus in, int dimension) throws IOException
    {
        long number = in.readLong();
        int vectors = in.readInt();
        int nodes = in.readInt();
        boolean areUnitLength = in.readBoolean();
        CodePlacement placement = CodePlacement.of(in.readUnsignedByte());
        long codebook = in.readLong();
        FileSum graph = readSum(in);
        int graphHeaderChecksum = in.readInt();
        long fullVectorsOffset = in.readLong();
        int fullVectorsChecksum = in.readInt();
        RecordLayout layout = new RecordLayout(in.readLong(), in.readInt(), in.readInt(), in.readInt(), vectors);
        SegmentEntry entry = new SegmentEntry(number, vectors, nodes, areUnitLength, placement, codebook, graph,
                                              graphHeaderChecksum, fullVectorsOffset, fullVectorsChecksum, layout,
                                              readSum(in), readSum(in), readSum(in), in.readLong(),
                                              in.readBoolean() ? readSum(in) : null,
                                              in.readBoolean() ? readSum(in) : null);
        entry.check(dimension);
        return entry;
    }

    private void check(int dimension) throws CorruptVectorFileException
    {
        boolean isLayoutValid = layout.firstRecord >= VectorFileHeader.BYTES && layout.recordBytes > 0
                                && layout.recordsPerGroup > 0
                                && layout.groupBytes >= layout.recordsPerGroup * (long) layout.recordBytes;
        if (vectors <= 0 || nodes <= 0 || nodes > vectors || !isLayoutValid
            || fullVectorsOffset < layout.start(vectors - 1) + layout.recordBytes
            || fullVectorsLength(dimension) > graph.length - fullVectorsOffset
            || (codebook == NO_CODEBOOK) != (codePlacement == CodePlacement.NONE)
            || (codes != null) != (codePlacement == CodePlacement.FILE)
            || codes == null && codesNumber != number
            || (sharedNodes != null) != (nodes < vectors))
            throw new CorruptVectorFileException("The entry of segment " + number + " contradicts itself");
    }

    static void write(DataOutputPlus out, FileSum sum) throws IOException
    {
        out.writeLong(sum.length);
        out.writeInt(sum.checksum);
    }

    static FileSum readSum(DataInputPlus in) throws IOException
    {
        return new FileSum(in.readLong(), in.readInt());
    }
}
