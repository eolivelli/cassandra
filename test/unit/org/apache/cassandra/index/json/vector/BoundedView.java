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
import java.util.function.IntToLongFunction;
import java.util.function.LongSupplier;

import org.agrona.collections.Long2LongHashMap;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex.NodeAtLevel;
import io.github.jbellis.jvector.graph.NodesIterator;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;

/**
 * Stops the walk of a graph after a number of nodes expanded, or at a deadline: it then reports no more neighbours, so
 * that the searcher ends by itself with the best nodes scored so far.
 * <p>
 * The searcher goes on to take the nodes that it has scored, and counts them as expanded:
 * {@code SearchResult.getExpandedCount} is not {@link #expanded} after a stop.
 * <p>
 * It can also expand only the first nodes of those that have the same code: the copies of one vector have the same
 * neighbours, and jvector goes through all of them, see {@link #limitCopies}.
 */
final class BoundedView implements ImmutableGraphIndex.View
{
    private final ImmutableGraphIndex.View view;
    private final LongSupplier clock;
    private int maxExpanded = Integer.MAX_VALUE;
    private long deadlineNanos;
    private int expanded;
    private boolean stopped;

    /** Where the walks begin, null for the entry node of the graph. */
    private NodeAtLevel entry;

    private int maxCopies = Integer.MAX_VALUE;
    private IntToLongFunction codeHashes;
    /** By hash of a code, the nodes with it that the walk came to. */
    private final Long2LongHashMap copies = new Long2LongHashMap(0);

    BoundedView(ImmutableGraphIndex.View view)
    {
        this(view, System::nanoTime);
    }

    /**
     * @param clock in nanoseconds, that of the deadlines
     */
    BoundedView(ImmutableGraphIndex.View view, LongSupplier clock)
    {
        this.view = view;
        this.clock = clock;
    }

    /**
     * For the searches that follow.
     *
     * @param codeHashes the hash of the code of a node
     * @param maxCopies the nodes expanded of those with one hash
     */
    void limitCopies(IntToLongFunction codeHashes, int maxCopies)
    {
        this.codeHashes = codeHashes;
        this.maxCopies = maxCopies;
    }

    /**
     * The searches that follow begin at the node, in the lowest level, and not at the entry node of the graph. Their score
     * function must know the score of the node.
     */
    void enterAt(int node)
    {
        entry = new NodeAtLevel(0, node);
    }

    /**
     * To be called before each search.
     *
     * @param deadlineNanos by the clock of the view
     */
    void start(int maxExpanded, long deadlineNanos)
    {
        this.maxExpanded = maxExpanded;
        this.deadlineNanos = deadlineNanos;
        expanded = 0;
        stopped = false;
        copies.clear();
    }

    boolean isPastDeadline()
    {
        return clock.getAsLong() - deadlineNanos >= 0;
    }

    int expanded()
    {
        return expanded;
    }

    /** @return whether the search wanted to go on when it was stopped */
    boolean isStopped()
    {
        return stopped;
    }

    @Override
    public void processNeighbors(int level,
                                 int node,
                                 ScoreFunction scoreFunction,
                                 ImmutableGraphIndex.IntMarker visited,
                                 ImmutableGraphIndex.NeighborProcessor processor)
    {
        if (stopped)
            return;
        if (expanded >= maxExpanded || isPastDeadline())
        {
            stopped = true;
            return;
        }
        if (codeHashes != null)
        {
            long hash = codeHashes.applyAsLong(node);
            long seen = copies.get(hash);
            if (seen >= maxCopies)
                return;
            copies.put(hash, seen + 1);
        }
        expanded++;
        view.processNeighbors(level, node, scoreFunction, visited, processor);
    }

    @Override
    public NodesIterator getNeighborsIterator(int level, int node)
    {
        return view.getNeighborsIterator(level, node);
    }

    @Override
    @SuppressWarnings("deprecation")
    public int size()
    {
        return view.size();
    }

    @Override
    public int getIdUpperBound()
    {
        return view.getIdUpperBound();
    }

    @Override
    public NodeAtLevel entryNode()
    {
        return entry == null ? view.entryNode() : entry;
    }

    @Override
    public Bits liveNodes()
    {
        return view.liveNodes();
    }

    @Override
    public boolean contains(int level, int node)
    {
        return view.contains(level, node);
    }

    @Override
    public void close() throws IOException
    {
        view.close();
    }
}
