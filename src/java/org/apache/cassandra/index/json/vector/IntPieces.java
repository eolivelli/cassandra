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

import java.util.Arrays;
import java.util.Objects;

/**
 * Numbers by index, in pieces: one array for a large segment would need more room in one place than the heap often has.
 */
final class IntPieces
{
    private static final int SHIFT = 18;
    private static final int PIECE = 1 << SHIFT;

    private int[][] pieces;
    private int size;

    IntPieces()
    {
        pieces = new int[1][];
    }

    /** @param size that of the start, with zeros */
    IntPieces(int size)
    {
        pieces = new int[Math.max(1, (size + PIECE - 1) >>> SHIFT)][];
        for (int i = 0; i < pieces.length; i++)
            pieces[i] = new int[Math.min(PIECE, size - (i << SHIFT))];
        this.size = size;
    }

    int size()
    {
        return size;
    }

    boolean isEmpty()
    {
        return size == 0;
    }

    int get(int index)
    {
        Objects.checkIndex(index, size);
        return pieces[index >>> SHIFT][index & PIECE - 1];
    }

    void set(int index, int value)
    {
        Objects.checkIndex(index, size);
        pieces[index >>> SHIFT][index & PIECE - 1] = value;
    }

    void add(int value)
    {
        int piece = size >>> SHIFT;
        int index = size & PIECE - 1;
        if (piece == pieces.length)
            pieces = Arrays.copyOf(pieces, 2 * piece);
        // a piece grows: most segments need little
        if (pieces[piece] == null)
            pieces[piece] = new int[16];
        else if (index == pieces[piece].length)
            pieces[piece] = Arrays.copyOf(pieces[piece], Math.min(PIECE, Math.max(16, 2 * index)));
        pieces[piece][index] = value;
        size++;
    }
}
