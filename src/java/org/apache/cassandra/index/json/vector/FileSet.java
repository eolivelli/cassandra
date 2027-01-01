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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The segments, logs and codebooks of one version of the manifest: a vector of the store is in one of them, whatever
 * changes run. It never changes, and a change puts another set in its place. Whoever holds a reference to the set can
 * use all its files, also after they are replaced; a view of the index keeps one, and releases it when it is closed.
 */
public final class FileSet
{
    final Manifest manifest;
    private final StoreDirectory directory;
    private final List<VectorSegment> segments;
    private final List<VectorLog> logs;
    private final List<Codebook> codebooks;
    /** The store has the first one while the set is the current one. */
    private final AtomicInteger references = new AtomicInteger(1);
    private volatile long replacedAt;

    /**
     * Acquires the files.
     *
     * @throws IllegalStateException when one of them is closed already
     */
    FileSet(StoreDirectory directory, Manifest manifest, Collection<VectorSegment> segments, Collection<VectorLog> logs,
            Collection<Codebook> codebooks)
    {
        this.directory = directory;
        this.manifest = manifest;
        this.segments = List.copyOf(segments);
        this.logs = List.copyOf(logs);
        this.codebooks = List.copyOf(codebooks);
        List<SharedFiles> acquired = new ArrayList<>();
        for (SharedFiles files : all())
        {
            if (files.tryAcquire())
            {
                acquired.add(files);
                continue;
            }
            for (SharedFiles other : acquired)
                other.release();
            throw new IllegalStateException("The files " + files.paths() + " are closed");
        }
    }

    List<SharedFiles> all()
    {
        List<SharedFiles> all = new ArrayList<>(codebooks);
        all.addAll(segments);
        all.addAll(logs);
        return all;
    }

    /** @return the version of the manifest */
    public long version()
    {
        return manifest.version;
    }

    /** @return the boot counter of the process that wrote the manifest */
    public long bootCounter()
    {
        return manifest.bootCounter;
    }

    /** @return the segments in the order of their numbers, in whatever {@link VectorSegment#state} they are */
    public List<VectorSegment> segments()
    {
        return segments;
    }

    /** @return the logs in the order of their numbers, in whatever {@link VectorLog#state} they are */
    public List<VectorLog> logs()
    {
        return logs;
    }

    /** @return the codebooks in the order of their numbers, in whatever {@link Codebook#state} they are */
    public List<Codebook> codebooks()
    {
        return codebooks;
    }

    /**
     * @return the files of the set that never change: the manifest, the codebooks and the segments. Of a {@link #logs log}
     * a copy takes the first {@link VectorLog#syncedLength} bytes
     */
    public List<Path> immutableFiles()
    {
        List<Path> paths = new ArrayList<>(directory.copies(Kind.MANIFEST, manifest.version));
        for (Codebook codebook : codebooks)
            paths.addAll(codebook.paths());
        for (VectorSegment segment : segments)
            paths.addAll(segment.paths());
        return paths;
    }

    /**
     * @return whether the files stay open until {@link #release}; {@code false} once another set is the current one and
     * nobody holds this one
     */
    public boolean tryAcquire()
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

    /** The caller waits for no file: it can be a search. */
    public void release()
    {
        int left = references.decrementAndGet();
        if (left < 0)
            throw new IllegalStateException("The files of version " + manifest.version + " of " + directory.path
                                            + " were released more often than acquired");
        if (left > 0)
            return;
        directory.replacedSets.remove(this);
        for (SharedFiles files : all())
            files.release();
    }

    /** Gives back the reference of the store, which does not have the set any more. */
    void releaseReplaced()
    {
        replacedAt = nanoTime();
        directory.replacedSets.add(this);
        release();
    }

    /** @return for how long the store has not had the set */
    long replacedNanos()
    {
        return nanoTime() - replacedAt;
    }
}
