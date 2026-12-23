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

package org.apache.cassandra.anttasks;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.tools.ant.BuildException;
import org.apache.tools.ant.Task;
import org.apache.tools.ant.types.Resource;
import org.apache.tools.ant.types.ResourceCollection;

/**
 * Concatenates the nested resources that have the same name, in the order they are given, into a file of that name
 * under {@code todir}, replacing the file that is there. A line break is added between two resources when the first
 * does not end with one, so that the service files of several jars give one valid service file.
 */
public class ConcatServiceFiles extends Task
{
    private final List<ResourceCollection> sources = new ArrayList<>();
    private File toDir;

    public void setTodir(File toDir)
    {
        this.toDir = toDir;
    }

    public void add(ResourceCollection source)
    {
        sources.add(source);
    }

    @Override
    public void execute() throws BuildException
    {
        if (toDir == null)
            throw new BuildException("todir attribute is missing.");

        try
        {
            Map<String, byte[]> contents = new TreeMap<>();
            for (ResourceCollection source : sources)
            {
                for (Resource resource : source)
                {
                    // the name of a file has the separator of the platform, that of a zip entry always has '/'
                    String name = resource.getName().replace(File.separatorChar, '/');
                    contents.merge(name, read(resource), ConcatServiceFiles::concat);
                }
            }
            if (contents.isEmpty())
                throw new BuildException("No service file found.");

            for (Map.Entry<String, byte[]> content : contents.entrySet())
            {
                Path file = toDir.toPath().resolve(content.getKey());
                Files.createDirectories(file.getParent());
                Files.write(file, content.getValue());
            }
            log("Wrote " + contents.size() + " service files to " + toDir);
        }
        catch (IOException e)
        {
            throw new BuildException("Cannot write the service files to " + toDir, e);
        }
    }

    private static byte[] read(Resource resource)
    {
        try (InputStream in = resource.getInputStream())
        {
            return in.readAllBytes();
        }
        catch (IOException e)
        {
            throw new BuildException("Cannot read " + resource.toLongString(), e);
        }
    }

    private static byte[] concat(byte[] first, byte[] second)
    {
        ByteArrayOutputStream content = new ByteArrayOutputStream(first.length + 1 + second.length);
        content.writeBytes(first);
        if (first.length > 0 && first[first.length - 1] != '\n')
            content.write('\n');
        content.writeBytes(second);
        return content.toByteArray();
    }
}
