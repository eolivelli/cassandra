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

package org.apache.cassandra.index.json.query;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.TextAnalyzer;

/**
 * The words that a text must have: the tokens that the query analyzer gives for the operand of a condition.
 */
public final class TextQuery
{
    /** The tokens of an operand, those of all its positions together. */
    public static final int MAX_TOKENS = 512;

    private final TextIndex index;
    private final int path;
    private final List<Set<Bytes>> words;

    private TextQuery(TextIndex index, int path, List<Set<Bytes>> words)
    {
        this.index = index;
        this.path = path;
        this.words = words;
    }

    /**
     * @throws IllegalArgumentException if the text has too many tokens or gives a graph of them; the message is that
     * of the error
     */
    static TextQuery of(TextIndexes.Target target, String text)
    {
        Words words = new Words();
        target.index.queryAnalyzer().analyze(text, words);
        if (words.isGraph)
            throw new IllegalArgumentException("The query analyzer of the path index on " +
                                               target.index.quotedPaths() + " replaces words of the text by a " +
                                               "different number of words, which is not supported");
        if (words.tokens > MAX_TOKENS)
            throw new IllegalArgumentException("Text of more than " + MAX_TOKENS + " tokens");
        // the same word at two positions asks for nothing more
        return new TextQuery(target.index, target.path, List.copyOf(new LinkedHashSet<>(words.positions)));
    }

    public TextIndex index()
    {
        return index;
    }

    /**
     * @return as for {@link TextIndex#analyze}
     */
    public int path()
    {
        return path;
    }

    /**
     * @return the words of the text, each with its alternatives, of which one is enough. A text without words, which
     * matches no document, has none. No two words are equal
     */
    public List<Set<Bytes>> words()
    {
        return words;
    }

    private static final class Words implements TextAnalyzer.Visitor
    {
        private final List<Set<Bytes>> positions = new ArrayList<>();
        private int tokens;
        private boolean isGraph;

        @Override
        public boolean token(Bytes term, int positionIncrement, int positionLength)
        {
            tokens++;
            isGraph |= positionLength > 1;
            if (positionIncrement > 0)
                positions.add(new LinkedHashSet<>());
            positions.get(positions.size() - 1).add(term);
            return !isGraph && tokens <= MAX_TOKENS;
        }
    }
}
