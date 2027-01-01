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
    /** The length of the graph file, and its checksum without the stored vectors: each of these has one beside its id. */
    final FileSum graph;
    /** The checksum of the graph file without its records: what jvector loads. */
    final int graphHeaderChecksum;
    final RecordLayout layout;
    final FileSum ids;
    /** That of the files of the tokens and the keys: another than {@link #number} when they were made again. */
    final long namesNumber;
    final FileSum tokens;
    final FileSum keys;
    /** That of the code file: another than {@link #number} when the codes were made again. */
    final long codesNumber;
    @Nullable
    final FileSum codes;
    @Nullable
    final FileSum sharedNodes;
    /** The vectors whose stored bytes are damaged, or those of a node that they share. */
    final OrdinalSet damaged;
    /** The vectors that no document named at one of the times when the tokens and the keys were made again. */
    final OrdinalSet unnamed;

    SegmentEntry(long number, int vectors, int nodes, boolean areUnitLength, CodePlacement codePlacement, long codebook,
                 FileSum graph, int graphHeaderChecksum, RecordLayout layout, FileSum ids, long namesNumber,
                 FileSum tokens, FileSum keys, long codesNumber, @Nullable FileSum codes, @Nullable FileSum sharedNodes,
                 OrdinalSet damaged, OrdinalSet unnamed)
    {
        this.number = number;
        this.vectors = vectors;
        this.nodes = nodes;
        this.areUnitLength = areUnitLength;
        this.codePlacement = codePlacement;
        this.codebook = codebook;
        this.graph = graph;
        this.graphHeaderChecksum = graphHeaderChecksum;
        this.layout = layout;
        this.ids = ids;
        this.namesNumber = namesNumber;
        this.tokens = tokens;
        this.keys = keys;
        this.codesNumber = codesNumber;
        this.codes = codes;
        this.sharedNodes = sharedNodes;
        this.damaged = damaged;
        this.unnamed = unnamed;
    }

    /** @return the entry of the same segment with other codes, in a file of their own */
    SegmentEntry withCodes(long codebook, long codesNumber, FileSum codes)
    {
        return new SegmentEntry(number, vectors, nodes, areUnitLength, CodePlacement.FILE, codebook, graph,
                                graphHeaderChecksum, layout, ids, namesNumber, tokens, keys, codesNumber, codes, sharedNodes,
                                damaged, unnamed);
    }

    /** @return the entry of the same segment with other files of tokens and keys */
    SegmentEntry withNames(long namesNumber, FileSum tokens, FileSum keys, OrdinalSet unnamed)
    {
        return new SegmentEntry(number, vectors, nodes, areUnitLength, codePlacement, codebook, graph, graphHeaderChecksum,
                                layout, ids, namesNumber, tokens, keys, codesNumber, codes, sharedNodes, damaged, unnamed);
    }

    /** @return the entry of the same segment with more damaged vectors */
    SegmentEntry withDamaged(OrdinalSet others)
    {
        return new SegmentEntry(number, vectors, nodes, areUnitLength, codePlacement, codebook, graph, graphHeaderChecksum,
                                layout, ids, namesNumber, tokens, keys, codesNumber, codes, sharedNodes,
                                damaged.with(others), unnamed);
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
        out.writeLong(layout.firstRecord);
        out.writeInt(layout.recordBytes);
        out.writeInt(layout.recordsPerGroup);
        out.writeInt(layout.groupBytes);
        write(out, ids);
        out.writeLong(namesNumber);
        write(out, tokens);
        write(out, keys);
        out.writeLong(codesNumber);
        out.writeBoolean(codes != null);
        if (codes != null)
            write(out, codes);
        out.writeBoolean(sharedNodes != null);
        if (sharedNodes != null)
            write(out, sharedNodes);
        damaged.write(out);
        unnamed.write(out);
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
        RecordLayout layout = new RecordLayout(in.readLong(), in.readInt(), in.readInt(), in.readInt(), vectors);
        SegmentEntry entry = new SegmentEntry(number, vectors, nodes, areUnitLength, placement, codebook, graph,
                                              graphHeaderChecksum, layout, readSum(in), in.readLong(), readSum(in),
                                              readSum(in), in.readLong(), in.readBoolean() ? readSum(in) : null,
                                              in.readBoolean() ? readSum(in) : null, OrdinalSet.read(in, vectors),
                                              OrdinalSet.read(in, vectors));
        entry.check(dimension);
        return entry;
    }

    private void check(int dimension) throws CorruptVectorFileException
    {
        boolean isLayoutValid = layout.firstRecord >= VectorFileHeader.BYTES
                                && layout.recordBytes > Integer.BYTES + new StoredVectors(dimension).bytes()
                                && layout.recordsPerGroup > 0
                                && layout.groupBytes >= layout.recordsPerGroup * (long) layout.recordBytes;
        if (vectors <= 0 || nodes <= 0 || nodes > vectors || !isLayoutValid || layout.end() > graph.length
            || damaged.size() >= vectors
            || (codebook == NO_CODEBOOK) != (codePlacement == CodePlacement.NONE)
            || (codes != null) != (codePlacement == CodePlacement.FILE)
            || codes == null && codesNumber != number
            || namesNumber == number && !unnamed.isEmpty()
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
