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

package org.apache.cassandra.index.json.write;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;

/**
 * The rows of a base table for the queues of tests: what a test puts, read back as is, with reads that fail or wait
 * on demand.
 */
final class TestRows implements BaseRows
{
    private final Map<DecoratedKey, QueueEntry> rows = new ConcurrentHashMap<>();
    private final Map<DecoratedKey, Set<Path>> directories = new ConcurrentHashMap<>();
    private final Map<DecoratedKey, Throwable> failures = new ConcurrentHashMap<>();
    private final Map<DecoratedKey, RuntimeException> directoryFailures = new ConcurrentHashMap<>();
    private final AtomicInteger reads = new AtomicInteger();
    private final AtomicInteger lookups = new AtomicInteger();
    /** Runs at the start of each read, given its key. */
    volatile Consumer<DecoratedKey> onRead = key -> {};
    /** The time in seconds before which the table may have purged its deletions. */
    volatile long gcBefore = Long.MIN_VALUE;

    /** The table holds this version of the key, with the epoch of its source. */
    void put(QueueEntry row, long epoch)
    {
        row.setEpoch(epoch);
        rows.put(row.key(), row);
    }

    void remove(DecoratedKey key)
    {
        rows.remove(key);
    }

    /** The reads of the key fail with this error, until {@link #heal}. */
    void fail(DecoratedKey key, Throwable error)
    {
        failures.put(key, error);
    }

    /** Asking for the data directories of the key fails with this error, until {@link #heal}. */
    void failDirectories(DecoratedKey key, RuntimeException error)
    {
        directoryFailures.put(key, error);
    }

    void heal(DecoratedKey key)
    {
        failures.remove(key);
        directoryFailures.remove(key);
    }

    /** A read of the key opens sstables of these data directories. */
    void directories(DecoratedKey key, Set<Path> paths)
    {
        directories.put(key, paths);
    }

    /** @return the reads started */
    int reads()
    {
        return reads.get();
    }

    /** @return how many times the data directories of a key were asked for: before each read, started or not */
    int lookups()
    {
        return lookups.get();
    }

    @Override
    public Set<Path> directoriesOf(DecoratedKey key)
    {
        lookups.incrementAndGet();
        RuntimeException failure = directoryFailures.get(key);
        if (failure != null)
            throw failure;
        return directories.getOrDefault(key, Set.of());
    }

    @Override
    public long gcBefore(long nowInSeconds)
    {
        return gcBefore;
    }

    @Override
    @Nullable
    public QueueEntry read(DecoratedKey key)
    {
        reads.incrementAndGet();
        onRead.accept(key);
        Throwable failure = failures.get(key);
        if (failure instanceof Error)
            throw (Error) failure;
        if (failure != null)
            throw (RuntimeException) failure;
        return rows.get(key);
    }
}
