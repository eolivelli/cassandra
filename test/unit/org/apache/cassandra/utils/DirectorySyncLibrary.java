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

package org.apache.cassandra.utils;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;

/**
 * Makes the native syncs of directories go through the file system of the test, when it is not the default one: it sees
 * them as {@code force} on a channel opened on the directory. Set {@code cassandra.custom_native_library} to use it.
 */
public class DirectorySyncLibrary extends NativeLibrary
{
    /** Greater than any real descriptor. */
    private static final int FIRST_DESCRIPTOR = 1 << 30;

    private final AtomicInteger next = new AtomicInteger(FIRST_DESCRIPTOR);
    private final Map<Integer, Path> open = new ConcurrentHashMap<>();

    public DirectorySyncLibrary()
    {
    }

    @Override
    public int tryOpenDirectory(File file)
    {
        return tryOpenDirectory(file.path());
    }

    @Override
    public int tryOpenDirectory(String path)
    {
        if (File.unsafeGetFilesystem() == FileSystems.getDefault())
            return super.tryOpenDirectory(path);

        Path directory = File.unsafeGetFilesystem().getPath(path);
        if (!Files.isDirectory(directory))
            return -1;
        int descriptor = next.getAndIncrement();
        open.put(descriptor, directory);
        return descriptor;
    }

    @Override
    public void trySync(int fd)
    {
        Path directory = open.get(fd);
        if (directory == null)
        {
            super.trySync(fd);
            return;
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ))
        {
            channel.force(true);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, directory.toString());
        }
    }

    /** The channels of the test have no descriptor. */
    @Override
    public int getfd(FileChannel channel)
    {
        return File.unsafeGetFilesystem() == FileSystems.getDefault() ? super.getfd(channel) : -1;
    }

    @Override
    public void tryCloseFD(int fd)
    {
        if (open.remove(fd) == null)
            super.tryCloseFD(fd);
    }
}
