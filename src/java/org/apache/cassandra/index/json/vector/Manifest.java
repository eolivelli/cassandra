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

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.CRC32C;

import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;

/**
 * The set of files of a store, which is enough to open it. A version is never changed, and is in two copies: after the
 * header come the length of the content in four bytes, the content, and the CRC32C of the length and the content, which
 * begins with the checksum of the header. The content, in the format of {@link java.io.DataOutput}:
 * <pre>
 * boot counter of the process that wrote it, 8 bytes
 * dimension, 4; next number of a file, 8
 * number of codebooks, 4; for each: number, 8; kind, UTF; version of the encoding, 4; bytes of a code, 4; number of
 *     the training, 8; vectors at the training, 8; length, 8, and checksum, 4, of the file
 * number of segments, 4; for each what {@link SegmentEntry} writes
 * number of logs, 4; for each: number, 8; kind, 1
 * </pre>
 */
final class Manifest
{
    final long version;
    final long bootCounter;
    final int dimension;
    /** No file with this number or a higher one was ever listed. */
    final long nextFile;
    final List<Codebook.Entry> codebooks;
    final List<SegmentEntry> segments;
    final List<VectorLog.Entry> logs;

    Manifest(long version, long bootCounter, int dimension, long nextFile, List<Codebook.Entry> codebooks,
             List<SegmentEntry> segments, List<VectorLog.Entry> logs)
    {
        this.version = version;
        this.bootCounter = bootCounter;
        this.dimension = dimension;
        this.nextFile = nextFile;
        this.codebooks = List.copyOf(codebooks);
        this.segments = List.copyOf(segments);
        this.logs = List.copyOf(logs);
    }

    /** Writes and syncs a new file. */
    void write(Path path, StoreId store) throws IOException
    {
        ByteBuffer content;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeLong(bootCounter);
            out.writeInt(dimension);
            out.writeLong(nextFile);
            out.writeInt(codebooks.size());
            for (Codebook.Entry codebook : codebooks)
            {
                out.writeLong(codebook.number);
                out.writeUTF(codebook.kind);
                out.writeInt(codebook.encoding);
                out.writeInt(codebook.codeBytes);
                out.writeLong(codebook.training);
                out.writeLong(codebook.trainedVectors);
                SegmentEntry.write(out, codebook.file);
            }
            out.writeInt(segments.size());
            for (SegmentEntry segment : segments)
                segment.write(out);
            out.writeInt(logs.size());
            for (VectorLog.Entry log : logs)
            {
                out.writeLong(log.number);
                out.writeByte(log.kind.code);
            }
            content = out.asNewBuffer();
        }
        int seed = VectorFileHeader.encode(VectorFileHeader.Kind.MANIFEST, store, version)
                                   .getInt(VectorFileHeader.CHECKSUM_OFFSET);
        try (VectorFileWriter out = new VectorFileWriter(path, VectorFileHeader.Kind.MANIFEST, store, version))
        {
            out.writeInt(content.remaining());
            out.write(content);
            out.writeInt(checksum(seed, content));
            out.finish();
        }
    }

    private static int checksum(int seed, ByteBuffer content)
    {
        ByteBuffer start = ByteBuffer.allocate(2 * Integer.BYTES);
        start.putInt(seed).putInt(content.remaining()).flip();
        CRC32C crc = new CRC32C();
        crc.update(start);
        crc.update(content.duplicate());
        return (int) crc.getValue();
    }

    /**
     * @throws IOException as {@link TwoCopies#read}, and an {@link UnsupportedVectorStoreException} also when this release
     * does not know a codebook
     */
    static TwoCopies<Manifest> read(StoreDirectory directory, long version) throws IOException
    {
        return TwoCopies.read(directory, VectorFileHeader.Kind.MANIFEST, version,
                              (file, path) -> parse(file, path, directory.id, version));
    }

    /** @param file the whole file, whose header was checked */
    static Manifest parse(ByteBuffer file, Path path, StoreId store, long version) throws IOException
    {
        int length = file.capacity() - VectorFileHeader.BYTES - 2 * Integer.BYTES;
        if (length < 0)
            throw new CorruptVectorFileException(path + " has " + file.capacity() + " bytes");
        file.position(VectorFileHeader.BYTES);
        ByteBuffer body = file.slice();
        ByteBuffer content = body.duplicate();
        content.position(Integer.BYTES).limit(Integer.BYTES + length);
        if (body.getInt(0) != length
            || body.getInt(content.limit()) != checksum(file.getInt(VectorFileHeader.CHECKSUM_OFFSET), content))
            throw new CorruptVectorFileException(path + " does not match its checksum");
        try (DataInputBuffer in = new DataInputBuffer(content, false))
        {
            Manifest manifest = read(in, store, version);
            if (in.available() > 0)
                throw new CorruptVectorFileException(path + " has " + in.available() + " bytes too many");
            return manifest;
        }
        catch (EOFException e)
        {
            throw new CorruptVectorFileException(path + " ends inside an entry", e);
        }
    }

    private static Manifest read(DataInputBuffer in, StoreId store, long version) throws IOException
    {
        long bootCounter = in.readLong();
        int dimension = in.readInt();
        long nextFile = in.readLong();
        if (dimension <= 0)
            throw new CorruptVectorFileException("The store " + store + " has the dimension " + dimension);
        List<Codebook.Entry> codebooks = new ArrayList<>();
        for (int left = in.readInt(); left > 0; left--)
        {
            Codebook.Entry codebook = new Codebook.Entry(in.readLong(), in.readUTF(), in.readInt(), in.readInt(),
                                                         in.readLong(), in.readLong(), SegmentEntry.readSum(in));
            if (!codebook.kind.equals(Codebook.PQ) || codebook.encoding != Codebook.PQ_ENCODING)
                throw new UnsupportedVectorStoreException("The vector store " + store + " has a codebook of the kind '"
                                                          + codebook.kind + "' with version " + codebook.encoding
                                                          + " of its encoding, and this release knows '" + Codebook.PQ
                                                          + "' with version " + Codebook.PQ_ENCODING + " only");
            codebooks.add(codebook);
        }
        List<SegmentEntry> segments = new ArrayList<>();
        for (int left = in.readInt(); left > 0; left--)
            segments.add(SegmentEntry.read(in, dimension));
        List<VectorLog.Entry> logs = new ArrayList<>();
        for (int left = in.readInt(); left > 0; left--)
            logs.add(new VectorLog.Entry(in.readLong(), logKind(in.readUnsignedByte())));
        Manifest manifest = new Manifest(version, bootCounter, dimension, nextFile, codebooks, segments, logs);
        String contradiction = manifest.contradiction();
        if (contradiction != null)
            throw new CorruptVectorFileException("The manifest " + version + " of the store " + store + ": " + contradiction);
        return manifest;
    }

    private static VectorLog.Kind logKind(int code) throws CorruptVectorFileException
    {
        for (VectorLog.Kind kind : VectorLog.Kind.values())
        {
            if (kind.code == code)
                return kind;
        }
        throw new CorruptVectorFileException("No log has the kind " + code);
    }

    /** @return what is wrong with the set of files, {@code null} for nothing */
    String contradiction()
    {
        Set<Long> known = new HashSet<>();
        for (Codebook.Entry codebook : codebooks)
            known.add(codebook.number);
        Set<Long> numbers = new HashSet<>(known);
        int count = codebooks.size() + segments.size() + logs.size();
        for (SegmentEntry segment : segments)
        {
            if (segment.codebook != SegmentEntry.NO_CODEBOOK && !known.contains(segment.codebook))
                return "segment " + segment.number + " needs the codebook " + segment.codebook + ", which is not listed";
            numbers.add(segment.number);
            if (segment.namesNumber != segment.number)
            {
                numbers.add(segment.namesNumber);
                count++;
            }
            if (segment.codesNumber != segment.number)
            {
                numbers.add(segment.codesNumber);
                count++;
            }
        }
        for (VectorLog.Entry log : logs)
            numbers.add(log.number);
        if (numbers.size() != count)
            return "two files have the same number";
        for (long number : numbers)
        {
            if (number <= 0 || number >= nextFile)
                return "file " + number + " is not below the next number " + nextFile;
        }
        return null;
    }
}
