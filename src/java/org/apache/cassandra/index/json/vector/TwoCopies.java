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
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;
import org.apache.cassandra.utils.SyncUtil;

/**
 * A file without which much else is of no use, a manifest, a codebook or the ids of a segment, is kept in two copies with
 * the same bytes. One that is intact is enough, and replaces the other. An object has the content of a small file; the
 * larger one of the ids is only found and repaired, by {@link #intact}.
 */
final class TwoCopies<T>
{
    private static final Logger logger = LoggerFactory.getLogger(TwoCopies.class);

    interface Parser<T>
    {
        /** @param content of the whole file, whose header is checked */
        T parse(ByteBuffer content, Path path) throws IOException;
    }

    /** What the copies hold. */
    final T value;
    private final byte[] content;
    /** The copies that do not. */
    private final List<Path> bad;

    private TwoCopies(T value, byte[] content, List<Path> bad)
    {
        this.value = value;
        this.content = content;
        this.bad = bad;
    }

    /**
     * @throws UnsupportedVectorStoreException when no copy is intact in a format that this release knows
     * @throws CorruptVectorFileException when both are damaged
     * @throws NoSuchFileException when both are missing
     * @throws IOException when one could not be read, and the other is not intact
     */
    static <T> TwoCopies<T> read(StoreDirectory directory, Kind kind, long number, Parser<T> parser) throws IOException
    {
        List<Path> bad = new ArrayList<>();
        IOException failure = null;
        for (Path path : directory.copies(kind, number))
        {
            try
            {
                byte[] content = Files.readAllBytes(path);
                VectorFileHeader.check(ByteBuffer.wrap(content), path, kind, directory.id, number);
                T value = parser.parse(ByteBuffer.wrap(content), path);
                // the second copy is read too, for the repair to know of it
                if (bad.isEmpty() && !isSame(directory.copies(kind, number).get(1), content))
                    bad.add(directory.copies(kind, number).get(1));
                return new TwoCopies<>(value, content, bad);
            }
            catch (IOException e)
            {
                bad.add(path);
                failure = worse(failure, e);
            }
        }
        throw failure;
    }

    /**
     * Finds an intact copy of a file whose checksum is known, and writes a damaged one again from it. Nothing of the file
     * stays in memory.
     *
     * @param isEachRead whether both copies are read whole; else of the second one only the header and the length are
     * checked, when the first one is intact
     * @return the copies that were intact, the first one first
     * @throws IOException as {@link #read}
     */
    static List<Path> intact(StoreDirectory directory, Kind kind, long number, FileSum expected, boolean isEachRead)
    throws IOException
    {
        List<Path> intact = new ArrayList<>();
        List<Path> bad = new ArrayList<>();
        IOException failure = null;
        for (Path path : directory.copies(kind, number))
        {
            try (ReadFile file = new ReadFile(path))
            {
                VectorFileHeader.check(file, kind, directory.id, number);
                if (intact.isEmpty() || isEachRead)
                    VectorFiles.checkSum(file, expected);
                else
                    VectorFiles.checkLength(file, expected);
                intact.add(path);
            }
            catch (IOException e)
            {
                bad.add(path);
                failure = worse(failure, e);
            }
        }
        if (intact.isEmpty())
            throw failure;
        repair(directory, bad, out -> copy(intact.get(0), out, expected));
        return intact;
    }

    private static void copy(Path from, FileChannel to, FileSum expected) throws IOException
    {
        CRC32C crc = new CRC32C();
        try (ReadFile file = new ReadFile(from))
        {
            SequentialReader reader = new SequentialReader(file, 0);
            long left = file.size();
            while (left > 0)
            {
                ByteBuffer bytes = reader.next((int) Math.min(left, 1 << 20));
                left -= bytes.remaining();
                crc.update(bytes.duplicate());
                while (bytes.hasRemaining())
                    to.write(bytes);
            }
        }
        if ((int) crc.getValue() != expected.checksum)
            throw new CorruptVectorFileException(from + " does not match its checksum any more");
    }

    private static boolean isSame(Path path, byte[] content)
    {
        try
        {
            return ByteBuffer.wrap(Files.readAllBytes(path)).equals(ByteBuffer.wrap(content));
        }
        catch (IOException e)
        {
            return false;
        }
    }

    /** What leaves the most hope that the files are still good is what the caller has to know. */
    private static IOException worse(IOException first, IOException second)
    {
        if (first == null)
            return second;
        boolean isSecond = rank(second) > rank(first);
        IOException kept = isSecond ? second : first;
        kept.addSuppressed(isSecond ? first : second);
        return kept;
    }

    private static int rank(IOException e)
    {
        if (e instanceof UnsupportedVectorStoreException)
            return 3;
        if (e instanceof NoSuchFileException)
            return 0;
        return e instanceof CorruptVectorFileException ? 1 : 2;
    }

    /**
     * Puts the intact content in the place of the copies that do not have it.
     *
     * @return whether both copies are intact and durable now
     */
    boolean repair(StoreDirectory directory)
    {
        return repair(directory, bad, out -> {
            ByteBuffer bytes = ByteBuffer.wrap(content);
            while (bytes.hasRemaining())
                out.write(bytes);
        });
    }

    private interface Content
    {
        void write(FileChannel out) throws IOException;
    }

    private static boolean repair(StoreDirectory directory, List<Path> bad, Content content)
    {
        if (bad.isEmpty())
            return true;
        try
        {
            for (Path path : bad)
            {
                logger.warn("{} is damaged or missing, and is written again from its other copy", path);
                Path temporary = StoreDirectory.temporary(path);
                Files.deleteIfExists(temporary);
                try (FileChannel file = FileChannel.open(temporary, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE))
                {
                    content.write(file);
                    SyncUtil.force(file, true);
                }
                Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE);
            }
            VectorFiles.syncDirectory(directory.path);
            return true;
        }
        catch (IOException e)
        {
            logger.warn("Cannot repair {}; the next start of the store tries again", bad, e);
            return false;
        }
    }
}
