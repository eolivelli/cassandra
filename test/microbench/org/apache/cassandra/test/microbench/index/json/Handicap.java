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

package org.apache.cassandra.test.microbench.index.json;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * CPU time added to every write of the nodes, by a Byteman rule and without a change of their code: a comparison must find
 * such a build slower.
 */
class Handicap
{
    static final Handicap NONE = new Handicap(null, null);

    private final Path directory;
    private final Path byteman;

    private Handicap(Path directory, Path byteman)
    {
        this.directory = directory;
        this.byteman = byteman;
    }

    /** @param directory an empty directory for the rule and the class that it calls */
    static Handicap ofEachWrite(int micros, Path directory) throws Exception
    {
        String name = BusyWait.class.getName();
        Path classFile = directory.resolve(name.replace('.', '/') + ".class");
        Files.createDirectories(classFile.getParent());
        try (InputStream in = BusyWait.class.getResourceAsStream(BusyWait.class.getSimpleName() + ".class"))
        {
            Files.copy(in, classFile);
        }
        Files.write(directory.resolve("handicap.btm"), List.of("RULE handicap of each write",
                                                               "CLASS org.apache.cassandra.db.ColumnFamilyStore",
                                                               "METHOD apply(PartitionUpdate, CassandraWriteContext, boolean)",
                                                               "HELPER " + name,
                                                               "AT ENTRY",
                                                               "IF TRUE",
                                                               "DO work(" + TimeUnit.MICROSECONDS.toNanos(micros) + "L)",
                                                               "ENDRULE"));
        return new Handicap(directory, byteman());
    }

    /** The jar of the build that this class belongs to. */
    private static Path byteman() throws Exception
    {
        Path classes = Paths.get(Handicap.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path jars = classes.resolve("../../lib/jars").normalize();
        try (Stream<Path> files = Files.list(jars))
        {
            List<Path> found = files.filter(file -> file.getFileName().toString().matches("byteman-[0-9.]+\\.jar")).collect(Collectors.toList());
            if (found.size() != 1)
                throw new IOException("Not one jar of Byteman in " + jars + ": " + found);
            return found.get(0);
        }
    }

    /** The options to add to those of the JVM of a node. */
    String jvmOptions()
    {
        if (directory == null)
            return "";
        return " -Dorg.jboss.byteman.compile.to.bytecode=true -javaagent:" + byteman + "=script:" + directory.resolve("handicap.btm");
    }

    /** What to add to the class path of a node. */
    String classPath()
    {
        return directory == null ? "" : directory.toString();
    }

    /** The text without the directories of this run. */
    String neutral(String text)
    {
        return directory == null ? text : text.replace(directory.toString(), "<handicap>");
    }
}
