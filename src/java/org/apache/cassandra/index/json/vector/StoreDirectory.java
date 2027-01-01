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
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

/**
 * The directory of one incarnation of a store, the names of its files, and what every vector in it has in common. A
 * name is the kind of the file and its number: {@code ids-12}. The files of a segment have the same number.
 */
final class StoreDirectory
{
    static final String TEMPORARY_SUFFIX = ".tmp";
    private static final Pattern FILE_NAME = filePattern();

    final Path path;
    final StoreId id;
    final int dimension;
    final VectorSimilarityFunction similarity;
    final MemoryLocker locker;

    StoreDirectory(Path path, StoreId id, int dimension, VectorSimilarityFunction similarity, MemoryLocker locker)
    {
        this.path = path;
        this.id = id;
        this.dimension = dimension;
        this.similarity = similarity;
        this.locker = locker;
    }

    /** A file whose name is one that the store gives. */
    static final class Listed
    {
        final Path path;
        final VectorFileHeader.Kind kind;
        final long number;
        final boolean isTemporary;

        private Listed(Path path, VectorFileHeader.Kind kind, long number, boolean isTemporary)
        {
            this.path = path;
            this.kind = kind;
            this.number = number;
            this.isTemporary = isTemporary;
        }
    }

    private static Pattern filePattern()
    {
        StringBuilder names = new StringBuilder();
        for (VectorFileHeader.Kind kind : VectorFileHeader.Kind.values())
            names.append(names.length() == 0 ? "" : "|").append(name(kind));
        return Pattern.compile('(' + names.toString() + ")-([1-9]\\d{0,17})(" + Pattern.quote(TEMPORARY_SUFFIX) + ")?");
    }

    private static String name(VectorFileHeader.Kind kind)
    {
        return kind.name().toLowerCase(Locale.ROOT);
    }

    Path file(VectorFileHeader.Kind kind, long number)
    {
        return path.resolve(name(kind) + '-' + number);
    }

    Path temporaryManifest(long version)
    {
        return path.resolve(name(VectorFileHeader.Kind.MANIFEST) + '-' + version + TEMPORARY_SUFFIX);
    }

    /** @return the files of the store in the directory; any other file is not ours */
    List<Listed> list() throws IOException
    {
        List<Listed> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(path))
        {
            for (Path file : stream)
            {
                Matcher matcher = FILE_NAME.matcher(file.getFileName().toString());
                if (matcher.matches())
                    files.add(new Listed(file, VectorFileHeader.Kind.valueOf(matcher.group(1).toUpperCase(Locale.ROOT)),
                                         Long.parseLong(matcher.group(2)), matcher.group(3) != null));
            }
        }
        return files;
    }

    /** Opens a file of a segment for reading, and checks its header. */
    FileChannel open(VectorFileHeader.Kind kind, long number) throws IOException
    {
        Path file = file(kind, number);
        FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
        try
        {
            VectorFileHeader.check(channel, file, kind, id, number);
            return channel;
        }
        catch (IOException | RuntimeException | Error e)
        {
            SharedFiles.close(channel);
            throw e;
        }
    }
}
