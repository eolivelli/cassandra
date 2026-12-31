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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.AnalysisFailedException;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.TextAnalyzer;

/**
 * The words that a query looks for in the text of a path index: the tokens that the query analyzer gives for the
 * operand of a condition, which needs all of them, or for the text of a sort, which needs one.
 */
public final class TextQuery
{
    /** The tokens of an operand, those of all its positions together. */
    public static final int MAX_TOKENS = 512;

    /** Of what the analysis of an operand takes, see {@link TextAnalyzer.Visitor#progress}. */
    private static final int MAX_CHARACTERS = 1 << 20;

    private final TextIndex index;
    private final int path;
    private final List<Set<Bytes>> words;
    /** How many times the text has each of {@link #words}, in the same order. */
    private final List<Integer> occurrences;

    private TextQuery(TextIndex index, int path, List<Set<Bytes>> positions)
    {
        this.index = index;
        this.path = path;
        Map<Set<Bytes>, Integer> counts = new LinkedHashMap<>();
        for (Set<Bytes> word : positions)
            counts.merge(word, 1, Integer::sum);
        this.words = List.copyOf(counts.keySet());
        this.occurrences = List.copyOf(counts.values());
    }

    /**
     * @param maxTokens the most tokens of the text, at least 1
     * @param setting the name of this limit, null for a constant
     * @throws IllegalArgumentException if the text has too many tokens or gives a graph of them; the message is that
     * of the error
     */
    static TextQuery of(TextIndexes.Target target, String text, int maxTokens, @Nullable String setting)
    {
        Words words = new Words(maxTokens);
        try
        {
            target.index.queryAnalyzer().analyze(text, words);
        }
        catch (AnalysisFailedException e)
        {
            throw new IllegalArgumentException("The query analyzer of the path index on " +
                                               target.index.quotedPaths() + " fails on the text", e);
        }
        if (words.graph != null)
            throw new IllegalArgumentException("The query analyzer of the path index on " +
                                               target.index.quotedPaths() + " gives '" + words.graph + "' for " +
                                               "several words of the text, which is not supported: set " +
                                               "query_analyzer to a chain without the filter wordDelimiterGraph");
        if (words.tokens > maxTokens)
            throw new IllegalArgumentException("Text of more than " + maxTokens + " tokens" +
                                               (setting == null ? "" : ", the limit json_index." + setting));
        if (words.characters > MAX_CHARACTERS)
            throw new IllegalArgumentException("Text that is too long to analyze");
        return new TextQuery(target.index, target.path, words.positions);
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

    /**
     * @return for each of the {@link #words}, in the same order, how many times the text has it: a condition asks for
     * nothing more when it has a word twice, but a score counts it twice
     */
    public List<Integer> occurrences()
    {
        return occurrences;
    }

    private static final class Words implements TextAnalyzer.Visitor
    {
        private final int maxTokens;
        private final List<Set<Bytes>> positions = new ArrayList<>();
        private int tokens;
        private int characters;
        /** A token that stands for several words, null for none. */
        @Nullable
        private String graph;

        private Words(int maxTokens)
        {
            this.maxTokens = maxTokens;
        }

        @Override
        public boolean token(Bytes term, int positionIncrement, int positionLength)
        {
            tokens++;
            if (positionLength > 1)
                graph = new String(term.array(), StandardCharsets.UTF_8);
            if (positionIncrement > 0)
                positions.add(new LinkedHashSet<>());
            positions.get(positions.size() - 1).add(term);
            return graph == null && tokens <= maxTokens;
        }

        @Override
        public boolean progress(int characters)
        {
            this.characters += characters;
            return this.characters <= MAX_CHARACTERS;
        }
    }
}
