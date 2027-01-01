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

import java.util.BitSet;

import org.agrona.collections.IntArrayList;

/**
 * The lists of the vectors that share a graph node, before they are written. The lists come in ascending order of their
 * nodes. In a list the vectors with the same bytes stand together, in the order of token then key bytes: a run. The
 * caller decides which vectors share a node. The writer of the segment refuses a run in another order or with two vectors.
 * The order of the runs of a list has no meaning; one rule for it makes the same file of the same vectors.
 */
public final class SharedNodeLists
{
    /** The bit of an entry that begins a run. */
    static final int RUN = 1 << 31;

    final IntArrayList nodes = new IntArrayList();
    /** By list, the end of its entries. */
    final IntArrayList ends = new IntArrayList();
    /** The ordinals of the vectors. */
    final IntArrayList entries = new IntArrayList();
    private final BitSet listed = new BitSet();
    private boolean isOpen;

    /**
     * @param node the ordinal of the vector that has the node
     */
    public void startList(int node)
    {
        finish();
        if (node < 0 || !nodes.isEmpty() && node <= nodes.getInt(nodes.size() - 1))
            throw new IllegalArgumentException("Node " + node + " does not follow the nodes of the other lists");
        nodes.addInt(node);
        isOpen = true;
    }

    /**
     * @param startsRun whether its bytes are others than those of the vector before it in the list
     */
    public void add(int ordinal, boolean startsRun)
    {
        if (!isOpen)
            throw new IllegalStateException("There is no list");
        if (ordinal < 0 || listed.get(ordinal))
            throw new IllegalArgumentException("Vector " + ordinal + " cannot be in a list, or is in one already");
        boolean isFirst = entries.size() == lastEnd();
        listed.set(ordinal);
        entries.addInt(isFirst || startsRun ? ordinal | RUN : ordinal);
    }

    private int lastEnd()
    {
        return ends.isEmpty() ? 0 : ends.getInt(ends.size() - 1);
    }

    /** Ends the last list. */
    void finish()
    {
        if (!isOpen)
            return;
        int node = nodes.getInt(nodes.size() - 1);
        boolean hasNode = false;
        for (int i = lastEnd(); i < entries.size(); i++)
            hasNode |= (entries.getInt(i) & ~RUN) == node;
        if (!hasNode || entries.size() - lastEnd() < 2)
            throw new IllegalStateException("The list of node " + node + " needs the vector of the node and another one");
        ends.addInt(entries.size());
        isOpen = false;
    }

    public boolean isEmpty()
    {
        return nodes.isEmpty();
    }

    /** @return the highest ordinal in a list, -1 when there is none */
    int highest()
    {
        return listed.length() - 1;
    }

    /** @return the ordinals in a list that have no node of their own */
    BitSet withoutNode()
    {
        BitSet without = (BitSet) listed.clone();
        for (int i = 0; i < nodes.size(); i++)
            without.clear(nodes.getInt(i));
        return without;
    }
}
