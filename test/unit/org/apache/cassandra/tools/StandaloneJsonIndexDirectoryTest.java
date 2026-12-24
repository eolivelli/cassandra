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


package org.apache.cassandra.tools;

import java.io.IOException;
import java.nio.file.Files;

import org.junit.Test;

import org.apache.cassandra.db.Directories;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.tools.ToolRunner.ToolResult;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * An offline tool opens the tables with their sstables outside daemon mode, and leaves the directory of the JSON
 * indexes of a table without a JSON index as it is. In a class of its own, so that the tool opens the table first.
 */
public class StandaloneJsonIndexDirectoryTest extends OfflineToolUtils
{
    @Test
    public void testJsonIndexDirectoryIsLeftUntouched() throws IOException
    {
        String keyspace = SchemaConstants.SCHEMA_KEYSPACE_NAME;
        String table = SchemaKeyspaceTables.TABLES;
        File tableDirectory = new File("build/test/cassandra/data/" + keyspace,
                                       table + Directories.TABLE_DIRECTORY_NAME_SEPARATOR
                                       + TableId.forSystemTable(keyspace, table).toHexString());
        File indexDirectory = new File(tableDirectory, Directories.JSON_INDEX_SUBDIR);
        File file = new File(indexDirectory, "file");
        byte[] content = { 1, 2, 3 };
        try
        {
            Files.createDirectories(indexDirectory.toPath());
            Files.write(file.toPath(), content);
            // the tool is the first to open a keyspace in this JVM; asking the schema would initialize it too early
            assertClassNotLoaded("org.apache.cassandra.db.Keyspace");

            ToolResult tool = ToolRunner.invokeClass(StandaloneVerifier.class, keyspace, table, "-f");
            assertEquals(tool.getStdout() + tool.getStderr(), 0, tool.getExitCode());
            assertArrayEquals(content, Files.readAllBytes(file.toPath()));
        }
        finally
        {
            if (indexDirectory.exists())
                indexDirectory.deleteRecursive();
        }
    }
}
