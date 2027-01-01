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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Files of a store that searches and snapshots use while the store replaces them. Each {@link FileSet} that has them
 * holds a reference, and so does who made them until a change has added them. After the last one is released the
 * executor of the store closes the files, and deletes those that no manifest ever had. Those that a manifest had are
 * deleted by the change that removes them, once nobody has them open.
 */
abstract class SharedFiles
{
    private static final Logger logger = LoggerFactory.getLogger(SharedFiles.class);

    /** What the manifests say of the files. */
    enum Listing
    {
        /** None has them. */
        NEW,
        /** The one that a restart finds has them. */
        LISTED,
        /** A change that is being made, or that failed half-way, adds or removes them: a restart finds them or not. */
        DOUBTFUL,
        /** The one that a restart finds does not have them any more. */
        REMOVED
    }

    final StoreDirectory directory;
    private final AtomicInteger references = new AtomicInteger(1);
    // guarded by this; volatile for the reads
    private volatile Listing listing;
    private boolean isDisposed;

    private volatile FileState state = FileState.READY;
    @Nullable
    private volatile IOException failure;

    SharedFiles(StoreDirectory directory, Listing listing)
    {
        this.directory = directory;
        this.listing = listing;
    }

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

    /**
     * Gives a reference back. The last one of files that no manifest has, as those that were written and are not wanted,
     * deletes them. The caller waits for no file: it can be a search.
     */
    public final void release()
    {
        int left = references.decrementAndGet();
        if (left < 0)
            throw new IllegalStateException("The files " + paths() + " were released more often than acquired");
        if (left > 0)
            return;
        try
        {
            directory.cleaner.execute(this::dispose);
        }
        catch (RejectedExecutionException e)
        {
            // the process ends
            dispose();
        }
    }

    private void dispose()
    {
        try
        {
            closeFiles();
        }
        catch (RuntimeException e)
        {
            logger.error("Cannot close the files {}", paths(), e);
        }
        directory.closed(paths());
        synchronized (this)
        {
            isDisposed = true;
            if (listing != Listing.NEW)
                return;
        }
        directory.deleteNew(ownPaths());
    }

    /**
     * After a change that failed half-way, a later manifest does not have the files: they are what they were before.
     */
    final void notListed()
    {
        synchronized (this)
        {
            listing = Listing.NEW;
            if (!isDisposed)
                return;
        }
        directory.deleteNew(ownPaths());
    }

    /** A file that stays is only a matter of space: the next start of the store deletes it. */
    static void delete(Path path)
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

    final Listing listing()
    {
        return listing;
    }

    /** Only a change that concerns the files waits for what is written to them. */
    final void setListing(Listing listing)
    {
        if (this.listing == listing)
            return;
        synchronized (this)
        {
            this.listing = listing;
        }
    }

    public FileState state()
    {
        return state;
    }

    /** @return why the state is not {@link FileState#READY} */
    @Nullable
    public IOException failure()
    {
        return failure;
    }

    /** What is lost stays so. */
    final synchronized void fail(FileState state, IOException failure)
    {
        if (this.state == FileState.LOST)
            return;
        this.failure = failure;
        this.state = state;
    }

    /** @return every file that the manifest has for this object */
    abstract List<Path> paths();

    /** @return those that were written for this object, and for no other */
    List<Path> ownPaths()
    {
        return paths();
    }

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
