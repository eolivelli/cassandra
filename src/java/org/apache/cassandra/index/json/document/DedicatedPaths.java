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

package org.apache.cassandra.index.json.document;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.PathTree;

/**
 * The paths of a shard that have fields of their own. Every other path is in the catch-all fields.
 * <p>
 * It only grows, until it has the maximum of paths that are not declared. From then on it never changes, so a path that
 * was once refused is refused for ever: no document has a path in its own fields after another one had it in the
 * catch-all fields.
 * <p>
 * The set is the only record of its shard. The marks are never taken from the schema again: with one more declared path
 * a full shard would have room.
 */
public final class DedicatedPaths
{
    private final int maxPaths;
    private final PathTree declaredPaths;
    private final Map<String, DedicatedPath> byPath;
    /** In the order in which they were added; guarded by this. */
    private final List<DedicatedPath> paths = new ArrayList<>();
    /** Guarded by this. */
    private int undeclaredPaths;
    /** Set after the last path is added. */
    private volatile boolean isFull;

    /**
     * @param byPath empty; the tests give one that stops a thread in the middle of a call
     */
    @VisibleForTesting
    DedicatedPaths(int maxPaths, Collection<DedicatedPath> initialPaths, ConcurrentHashMap<String, DedicatedPath> byPath)
    {
        this.maxPaths = maxPaths;
        this.byPath = byPath;
        List<String> declared = new ArrayList<>();
        for (DedicatedPath path : initialPaths)
        {
            Preconditions.checkArgument(byPath.put(path.path(), path) == null, "Path %s is given twice", path);
            paths.add(path);
            if (path.isDeclared())
                declared.add(path.path());
            else
                undeclaredPaths++;
        }
        declaredPaths = PathTree.of(declared);
        isFull = undeclaredPaths >= maxPaths;
    }

    /**
     * The set of a new shard.
     *
     * @param maxPaths the paths that can be added to the declared ones
     * @param declaredPaths those of the definition of the index, in the form of {@link EscapedPaths}
     */
    public static DedicatedPaths create(int maxPaths, Collection<String> declaredPaths)
    {
        List<DedicatedPath> paths = new ArrayList<>(declaredPaths.size());
        for (String path : declaredPaths)
            paths.add(new DedicatedPath(path, true, false));
        return restore(maxPaths, paths);
    }

    /**
     * The set of an existing shard.
     *
     * @param paths as recorded: there can be more than the maximum, after a merge of two shards
     */
    public static DedicatedPaths restore(int maxPaths, Collection<DedicatedPath> paths)
    {
        return new DedicatedPaths(maxPaths, paths, new ConcurrentHashMap<>());
    }

    /**
     * Looks the path up and adds it if there is room, in one atomic step. Called for a path of which one of the own
     * fields is about to be written; the caller must follow the answer.
     *
     * @param path in the form of {@link EscapedPaths}, without a segment of only digits
     * @return the path, or {@code null} when its values go to the catch-all fields
     */
    @Nullable
    DedicatedPath findOrAdd(String path)
    {
        // read before the lookup: what a full set does not have it will never have
        boolean wasFull = isFull;
        DedicatedPath found = byPath.get(path);
        return found != null || wasFull ? found : addIfRoom(path);
    }

    @Nullable
    private synchronized DedicatedPath addIfRoom(String path)
    {
        DedicatedPath found = byPath.get(path);
        if (found != null || isFull)
            return found;

        DedicatedPath added = new DedicatedPath(path, false, false);
        byPath.put(path, added);
        paths.add(added);
        undeclaredPaths++;
        isFull = undeclaredPaths >= maxPaths;
        return added;
    }

    /**
     * For a query, which must have its reader before: the set then covers every document that the reader shows.
     *
     * @return {@code null} when the path is only in the catch-all fields, if it is anywhere
     */
    @Nullable
    public DedicatedPath find(String path)
    {
        return byPath.get(path);
    }

    /**
     * For a commit. It must be called by the supplier that is given to {@link ShardEngine#commit}, which the engine calls
     * after it has fixed the documents of the commit. A copy taken earlier can lack a path of one of them: after a
     * restart the shard could become full without that path, and its fields would never be read again.
     *
     * @return a copy, in the order in which the paths were added
     */
    public synchronized List<DedicatedPath> paths()
    {
        return List.copyOf(paths);
    }

    /**
     * @return the paths that are visited before the rest of a document
     */
    PathTree declaredPaths()
    {
        return declaredPaths;
    }
}
