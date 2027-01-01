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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Open files of a store that searches and snapshots use while the store replaces them. The store holds a reference while
 * it is open and its manifest lists the files. The last one to release closes them, and deletes them when the
 * manifest no longer has them.
 */
abstract class SharedFiles
{
    private static final Logger logger = LoggerFactory.getLogger(SharedFiles.class);

    private final AtomicInteger references = new AtomicInteger(1);
    private volatile boolean isObsolete;
    private volatile boolean isListed;

    /**
     * @return whether the files stay open until {@link #release}; {@code false} once they are closed
     */
    public final boolean tryAcquire()
    {
        int current = references.get();
        while (current > 0)
        {
            if (references.compareAndSet(current, current + 1))
                return true;
            current = references.get();
        }
        return false;
    }

    public final void release()
    {
        int left = references.decrementAndGet();
        if (left < 0)
            throw new IllegalStateException("The files " + paths() + " were released more often than acquired");
        if (left > 0)
            return;
        closeFiles();
        if (!isObsolete)
            return;
        for (Path path : paths())
        {
            try
            {
                Files.deleteIfExists(path);
            }
            catch (IOException e)
            {
                logger.warn("Cannot delete {}; the next start of the store will", path, e);
            }
        }
    }

    /** Releases the reference of the store: no durable manifest lists the files any more, or none ever did. */
    final void retire()
    {
        isObsolete = true;
        release();
    }

    /** A manifest lists the files, or may: a commit failed after it had named the manifest. */
    final void listed()
    {
        isListed = true;
    }

    final boolean isListed()
    {
        return isListed;
    }

    /** Closes and deletes files that were written and that no {@link VectorStoreFiles.Change} has added. */
    public final void discard()
    {
        if (isListed)
            throw new IllegalStateException("A manifest can have the files " + paths());
        retire();
    }

    abstract List<Path> paths();

    /** Closes whatever is open. */
    abstract void closeFiles();

    static void close(AutoCloseable resource)
    {
        try
        {
            if (resource != null)
                resource.close();
        }
        catch (Exception e)
        {
            logger.warn("Cannot close a file of a vector store", e);
        }
    }
}
