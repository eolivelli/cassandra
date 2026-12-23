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
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.index.Index;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Only the {@code engine} package of the JSON index may use Lucene. The compiled classes are checked, so a mention in a
 * comment is allowed.
 */
public class LuceneUsageTest
{
    private static final String INDEX_PACKAGE = "org/apache/cassandra/index/json";

    @Test
    public void testOnlyTheEngineUsesLucene() throws Exception
    {
        Set<String> scanned = new TreeSet<>();
        List<String> violations = classesUsingLucene(Index.class, INDEX_PACKAGE, scanned);
        Assume.assumeFalse("The JSON index has no class outside its engine package", scanned.isEmpty());
        assertThat(violations).as("classes of the JSON index outside its engine package that use org.apache.lucene")
                              .isEmpty();
    }

    @Test
    public void testViolationIsFound() throws Exception
    {
        Set<String> scanned = new TreeSet<>();
        String fixture = INDEX_PACKAGE + "/fixture/";
        assertThat(classesUsingLucene(LuceneUsageTest.class, INDEX_PACKAGE + "/fixture", scanned))
        .containsExactlyInAnyOrder(fixture + "UsesLucene.class", fixture + "NestedClassUsesLucene$Nested.class",
                                   fixture + "NamesLucene.class");
        assertThat(scanned).contains(fixture + "NoLucene.class", fixture + "NestedClassUsesLucene.class")
                           .doesNotContain(fixture + "engine/EngineUsesLucene.class");
    }

    /**
     * @param neighbour a class of the directory or jar to look in
     * @param scanned receives the classes of the package and its sub-packages, {@code engine} excluded
     * @return those that refer to Lucene
     */
    private static List<String> classesUsingLucene(Class<?> neighbour, String packagePath, Set<String> scanned)
    throws Exception
    {
        Path path = Paths.get(neighbour.getProtectionDomain().getCodeSource().getLocation().toURI());
        if (Files.isDirectory(path))
            return classesUsingLucene(path, packagePath, scanned);

        try (FileSystem jar = FileSystems.newFileSystem(path, (ClassLoader) null))
        {
            return classesUsingLucene(jar.getPath("/"), packagePath, scanned);
        }
    }

    private static List<String> classesUsingLucene(Path root, String packagePath, Set<String> scanned)
    throws IOException
    {
        Path directory = root.resolve(packagePath);
        if (!Files.exists(directory))
            return List.of();

        Path engine = directory.resolve("engine");
        try (Stream<Path> files = Files.walk(directory))
        {
            List<Path> classes = files.filter(file -> file.toString().endsWith(".class") && !file.startsWith(engine))
                                      .collect(Collectors.toList());
            List<String> violations = new ArrayList<>();
            for (Path file : classes)
            {
                String name = root.relativize(file).toString();
                scanned.add(name);
                // names of types and strings are plain ASCII in the constant pool of a class file
                String content = new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1);
                if (content.contains("org/apache/lucene") || content.contains("org.apache.lucene"))
                    violations.add(name);
            }
            return violations;
        }
    }
}
