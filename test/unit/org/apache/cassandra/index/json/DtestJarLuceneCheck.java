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

package org.apache.cassandra.index.json;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.JarFile;

import org.apache.cassandra.index.json.engine.ShardKeyPostingsFormat;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;

/**
 * Loads by name every Lucene codec and format registered in the class path, and reads a file through
 * {@link MMapDirectory}. The target {@code dtest-jar} runs it twice: with the class path of the build and
 * {@code --write <file>}, which writes the list of codecs and formats, then with only the dtest jar in the class path
 * and the file, which fails when one of the list is not in the jar, or when the jar is not a multi-release one: Lucene
 * needs that only on some JDKs, but it is checked on all of them. Both runs fail when the format of the JSON index is
 * not registered.
 * <p>
 * It is compiled into the dtest jar and needs nothing else, so it can check the jar on another JDK:
 * <pre>
 * java -cp build/dtest-&lt;version&gt;.jar org.apache.cassandra.index.json.DtestJarLuceneCheck \
 *      build/dtest-jar-lucene.txt
 * </pre>
 */
public class DtestJarLuceneCheck
{
    public static void main(String[] args) throws Exception
    {
        Set<String> registered = loadRegistered();
        String own = describe(new ShardKeyPostingsFormat());
        if (!registered.contains(own))
            throw new AssertionError("The format of the JSON index is not registered: " + own);
        if (args.length == 2 && args[0].equals("--write"))
        {
            Files.write(Paths.get(args[1]), registered);
            return;
        }
        if (args.length != 1)
            throw new IllegalArgumentException("Usage: [--write] <file with the list of codecs and formats>");

        Set<String> missing = new TreeSet<>(Files.readAllLines(Paths.get(args[0])));
        if (missing.isEmpty())
            throw new AssertionError(args[0] + " is empty");
        missing.removeAll(registered);
        if (!missing.isEmpty())
            throw new AssertionError("Not registered in the class path: " + missing);

        checkMultiRelease();
        System.out.println("Loaded " + registered.size() + " Lucene codecs and formats, read a file with " +
                           openWithMMapDirectory());
    }

    private static void checkMultiRelease() throws Exception
    {
        URI location = DtestJarLuceneCheck.class.getProtectionDomain().getCodeSource().getLocation().toURI();
        try (JarFile jar = new JarFile(Paths.get(location).toFile()))
        {
            if (!jar.isMultiRelease())
                throw new AssertionError(jar.getName() + " is not a multi-release jar");
        }
    }

    /** @return the kind, name and class of each registered codec and format, all of them loaded by name */
    private static Set<String> loadRegistered()
    {
        Set<String> loaded = new TreeSet<>();
        for (String name : Codec.availableCodecs())
            loaded.add(describe("Codec", name, Codec.forName(name)));
        for (String name : PostingsFormat.availablePostingsFormats())
            loaded.add(describe("PostingsFormat", name, PostingsFormat.forName(name)));
        for (String name : DocValuesFormat.availableDocValuesFormats())
            loaded.add(describe("DocValuesFormat", name, DocValuesFormat.forName(name)));
        for (KnnVectorsFormat format : ServiceLoader.load(KnnVectorsFormat.class))
            loaded.add(describe("KnnVectorsFormat", format.getName(), KnnVectorsFormat.forName(format.getName())));
        return loaded;
    }

    private static String describe(PostingsFormat format)
    {
        return describe("PostingsFormat", format.getName(), format);
    }

    private static String describe(String kind, String name, Object loaded)
    {
        return kind + ' ' + name + ' ' + loaded.getClass().getName();
    }

    /** @return the class Lucene chose on this JDK to read the mapped file */
    private static String openWithMMapDirectory() throws IOException
    {
        Path path = Files.createTempDirectory("dtest-jar-lucene");
        try (MMapDirectory directory = new MMapDirectory(path))
        {
            try (IndexOutput out = directory.createOutput("file", IOContext.DEFAULT))
            {
                out.writeLong(42);
            }
            try (IndexInput in = directory.openInput("file", IOContext.DEFAULT))
            {
                long value = in.readLong();
                if (value != 42)
                    throw new AssertionError("Read " + value + " instead of 42");
                return in.getClass().getName();
            }
            finally
            {
                directory.deleteFile("file");
            }
        }
        finally
        {
            Files.delete(path);
        }
    }
}
