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

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.NodesIterator;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;

/**
 * Stops the walk of a graph after a number of nodes expanded, or at a deadline: it then reports no more neighbours, so
 * that the searcher ends by itself with the best nodes scored so far.
 * <p>
 * The searcher goes on to take the nodes that it has scored, and counts them as expanded:
 * {@code SearchResult.getExpandedCount} is not {@link #expanded} after a stop.
 */
final class BoundedView implements ImmutableGraphIndex.View
{
    private final ImmutableGraphIndex.View view;
    private int maxExpanded = Integer.MAX_VALUE;
    private long deadlineNanos;
    private int expanded;
    private boolean stopped;

    BoundedView(ImmutableGraphIndex.View view)
    {
        this.view = view;
    }

    /**
     * To be called before each search.
     *
     * @param deadlineNanos of {@link System#nanoTime}
     */
    void start(int maxExpanded, long deadlineNanos)
    {
        this.maxExpanded = maxExpanded;
        this.deadlineNanos = deadlineNanos;
        expanded = 0;
        stopped = false;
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
        if (expanded >= maxExpanded || System.nanoTime() - deadlineNanos >= 0)
        {
            stopped = true;
            return;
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
    public ImmutableGraphIndex.NodeAtLevel entryNode()
    {
        return view.entryNode();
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
