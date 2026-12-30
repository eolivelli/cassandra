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
package org.apache.cassandra.index.json.lifecycle;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.json.builds.BuildProgress;
import org.apache.cassandra.index.json.builds.BuildRecords;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableFlushes;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * The path indexes that add fields to the documents, a sort key or analyzed text, in the open shards of the document
 * index of their table. The commits of a shard name those whose fields all its documents have: an index of the schema
 * that a shard does not name, as one that has just been created or whose build a stop of the node has interrupted, is
 * missing until it is built.
 * <p>
 * An index is built in place. The queues first make the documents of every write with its fields; then a build
 * flushes the table and makes the document of each row again. A document without them was queued before that
 * flush, so an sstable has its row, or a later one: the build replaces the document, once the queue has applied what it
 * holds of the same key. The other indexes serve meanwhile. A drop builds nothing.
 * <p>
 * Thread-safe.
 */
final class PathIndexes
{
    /** For an index whose build is not asked for. */
    private static final long NOT_ASKED = -1;

    private final TableQueues queues;
    private final TableFlushes flushes;
    private final TableBuilds builds;
    private final Runnable listener;
    /** The nonces by the names of the indexes of the schema. Guarded by this. */
    private Map<String, String> declared;
    /** The nonces of the missing indexes, with the request of their build. Guarded by this. */
    private final Map<String, Long> missing = new HashMap<>();
    private volatile Set<String> built = Set.of();

    /**
     * @param queues which make documents with the fields of the indexes, from their first entry on
     * @param column of the documents
     * @param declared the nonces of the indexes, by their names
     * @param listener told without a lock when a build ends, after which {@link #isBuilt} may have changed
     */
    PathIndexes(ColumnFamilyStore table,
                TableQueues queues,
                TableFlushes flushes,
                ColumnMetadata column,
                Map<String, String> declared,
                Runnable listener)
    {
        this.queues = queues;
        this.flushes = flushes;
        this.listener = listener;
        this.declared = Map.copyOf(declared);
        builds = new TableBuilds(table, queues, column, this::buildEnded, flushes, BuildRecords.NONE, true);
        synchronized (this)
        {
            for (String nonce : declared.values())
            {
                if (!isInEveryShard(nonce))
                    missing.put(nonce, NOT_ASKED);
            }
            changed();
        }
    }

    private boolean isInEveryShard(String nonce)
    {
        for (ShardQueue queue : queues.queues())
        {
            if (!queue.shard().pathIndexes().containsValue(nonce))
                return false;
        }
        return true;
    }

    /**
     * @return whether every document of the shards has the fields of the index
     */
    boolean isBuilt(String nonce)
    {
        return built.contains(nonce);
    }

    /**
     * Takes the indexes of the schema: forgets those that are not in it any more, and builds the new ones.
     *
     * @param settings of the documents with these indexes
     * @param sortPaths the sort paths of the settings
     */
    synchronized void update(DocumentSettings settings, int sortPaths, Map<String, String> declared)
    {
        if (declared.equals(this.declared))
            return;
        this.declared = Map.copyOf(declared);
        missing.keySet().retainAll(declared.values());
        // the build of a dropped index ends, and its stop or its failure holds no other
        if (declared.isEmpty())
            builds.truncate();
        else
            builds.forgetBefore(firstRequest());
        boolean isAdded = false;
        for (String nonce : declared.values())
        {
            if (!built.contains(nonce))
                isAdded |= missing.putIfAbsent(nonce, NOT_ASKED) == null;
        }
        // the shards name no dropped index once documents are made without its fields
        changed();
        for (ShardQueue queue : queues.queues())
            queue.changeSettings(settings, sortPaths);
        buildMissing();
        // who creates an index asks for its build, also after one that was stopped or that waits to be tried again
        if (isAdded)
            builds.resume();
    }

    /**
     * Guarded by this.
     *
     * @return the first request of a build that a missing index waits for, {@link Long#MAX_VALUE} for none
     */
    private long firstRequest()
    {
        long first = Long.MAX_VALUE;
        for (long asked : missing.values())
        {
            if (asked != NOT_ASKED)
                first = Math.min(first, asked);
        }
        return first;
    }

    /**
     * Asks for the build of the missing indexes that no build was asked for.
     */
    synchronized void buildMissing()
    {
        if (!missing.containsValue(NOT_ASKED))
            return;
        long request = builds.buildTable();
        missing.replaceAll((nonce, asked) -> asked == NOT_ASKED ? request : asked);
    }

    /**
     * For a truncate, as {@link TableBuilds#truncate}: the missing indexes wait for {@link #buildMissing}.
     */
    synchronized void truncate()
    {
        builds.truncate();
        missing.replaceAll((nonce, asked) -> NOT_ASKED);
    }

    /**
     * Builds the missing indexes now, also after a build that was stopped or that waits to be tried again.
     */
    synchronized void retry()
    {
        if (missing.isEmpty())
            return;
        buildMissing();
        builds.resume();
    }

    /**
     * Makes every document again, as asked by the user.
     *
     * @return as {@link TableBuilds#rebuild}
     */
    synchronized Future<?> rebuild()
    {
        return builds.rebuild(true, () -> {});
    }

    private void buildEnded()
    {
        synchronized (this)
        {
            if (missing.values().removeIf(asked -> asked != NOT_ASKED && builds.isBuilt(asked)))
                changed();
        }
        listener.run();
    }

    /**
     * Tells the readers and the commits of the shards which indexes are built. Guarded by this.
     */
    private void changed()
    {
        Map<String, String> complete = new HashMap<>(declared);
        complete.values().removeAll(missing.keySet());
        built = Set.copyOf(complete.values());
        boolean isNew = false;
        for (ShardQueue queue : queues.queues())
        {
            if (!queue.shard().pathIndexes().equals(complete))
            {
                queue.changePathIndexes(complete);
                isNew = true;
            }
        }
        // not waited for: the documents are visible, and a node that stops before the commit builds the index again
        if (isNew)
            flushes.requestCommits();
    }

    long failedBuilds()
    {
        return builds.failures();
    }

    BuildProgress progress()
    {
        return builds.progress();
    }

    @VisibleForTesting
    TableBuilds builds()
    {
        return builds;
    }

    /** As {@link TableBuilds#hold}. */
    void hold()
    {
        builds.hold();
    }

    /** As {@link TableBuilds#start}. */
    void start()
    {
        builds.start();
    }

    /** Starts no build from now on, and ends the one that runs. Waits for nothing. */
    void close()
    {
        builds.close();
    }
}
