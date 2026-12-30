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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.JSONAnalyzerParser;
import org.apache.cassandra.index.sai.analyzer.LuceneClassNameAndArgs;
import org.apache.cassandra.index.sai.analyzer.LuceneCustomAnalyzerConfig;
import org.apache.cassandra.utils.Pair;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.AnalyzerWrapper;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionLengthAttribute;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.util.BytesRef;

/**
 * An analyzer of Lucene: a built-in one or a chain of its tokenizers and filters.
 */
public final class LuceneTextAnalyzer implements TextAnalyzer
{
    /** The filters that can replace several words by one, or one by several. */
    private static final Set<String> GRAPH_FILTERS = caseInsensitive("synonym", "synonymGraph", "wordDelimiterGraph");
    /** Those of them whose tokens an index cannot hold as they are. */
    private static final Set<String> UNFLATTENED_FILTERS = caseInsensitive("synonymGraph", "wordDelimiterGraph");
    private static final String FLATTEN_FILTER = "flattenGraph";

    private static final String FIELD = "text";

    /** After a longer text a thread drops the buffers of the analyzer, some of which are as long as the text. */
    private static final int MAX_REUSED_LENGTH = 1 << 16;

    private final ReusedAnalyzer analyzer;
    private final boolean givesGraphs;

    private LuceneTextAnalyzer(Analyzer analyzer, boolean givesGraphs)
    {
        this.analyzer = new ReusedAnalyzer(analyzer);
        this.givesGraphs = givesGraphs;
    }

    /**
     * @param definition the name of a built-in analyzer, in any case, or a JSON object with a tokenizer, its filters
     * and its character filters
     * @throws InvalidRequestException if the definition is not valid, or can give an index the tokens of a graph
     */
    public static LuceneTextAnalyzer forIndex(String definition)
    {
        return create(definition, true);
    }

    /**
     * @param definition as for {@link #forIndex}
     * @throws InvalidRequestException if the definition is not valid
     */
    public static LuceneTextAnalyzer forQueries(String definition)
    {
        return create(definition, false);
    }

    private static LuceneTextAnalyzer create(String definition, boolean isForIndex)
    {
        Pair<Analyzer, LuceneCustomAnalyzerConfig> parsed;
        try
        {
            parsed = JSONAnalyzerParser.parse(definition);
        }
        catch (InvalidRequestException e)
        {
            throw e;
        }
        catch (IOException | RuntimeException e)
        {
            throw new InvalidRequestException("Invalid analyzer: " + e.getMessage(), e);
        }

        boolean givesGraphs = false;
        String unflattened = null;
        for (LuceneClassNameAndArgs filter : filters(parsed.right))
        {
            givesGraphs |= GRAPH_FILTERS.contains(filter.getName());
            if (UNFLATTENED_FILTERS.contains(filter.getName()))
                unflattened = filter.getName();
            else if (FLATTEN_FILTER.equalsIgnoreCase(filter.getName()))
                unflattened = null;
        }
        if (isForIndex && unflattened != null)
            throw new InvalidRequestException("The filter " + unflattened + " of an index analyzer must be followed " +
                                              "by the filter " + FLATTEN_FILTER);
        return new LuceneTextAnalyzer(parsed.left, givesGraphs);
    }

    /**
     * @param config {@code null} for a built-in analyzer
     */
    private static List<LuceneClassNameAndArgs> filters(@Nullable LuceneCustomAnalyzerConfig config)
    {
        return config == null ? List.of() : config.getFilters();
    }

    private static Set<String> caseInsensitive(String... names)
    {
        Set<String> set = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        set.addAll(List.of(names));
        return set;
    }

    @Override
    public int analyze(String text, Visitor visitor)
    {
        try (TokenStream stream = analyzer.tokenStream(FIELD, text))
        {
            TermToBytesRefAttribute terms = stream.addAttribute(TermToBytesRefAttribute.class);
            PositionIncrementAttribute increments = stream.addAttribute(PositionIncrementAttribute.class);
            PositionLengthAttribute lengths = stream.addAttribute(PositionLengthAttribute.class);
            stream.reset();
            int skipped = 0;
            boolean isFirst = true;
            while (stream.incrementToken())
            {
                int increment = increments.getPositionIncrement() + skipped;
                BytesRef term = terms.getBytesRef();
                if (term.length > MAX_TOKEN_BYTES)
                {
                    skipped = increment;
                    continue;
                }
                skipped = 0;
                if (isFirst && increment == 0)
                    increment = 1;
                isFirst = false;
                byte[] bytes = BytesRef.deepCopyOf(term).bytes;
                if (!visitor.token(Bytes.wrap(bytes), increment, givesGraphs ? lengths.getPositionLength() : 1))
                    return 0;
            }
            stream.end();
            return increments.getPositionIncrement() + skipped;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        finally
        {
            if (text.length() > MAX_REUSED_LENGTH)
                analyzer.forgetBuffers();
        }
    }

    /**
     * Keeps the token stream of each thread, as every analyzer does, but can forget it.
     */
    private static final class ReusedAnalyzer extends AnalyzerWrapper
    {
        private final Analyzer analyzer;
        private final OnePerThread streams;

        private ReusedAnalyzer(Analyzer analyzer)
        {
            this(analyzer, new OnePerThread());
        }

        private ReusedAnalyzer(Analyzer analyzer, OnePerThread streams)
        {
            super(streams);
            this.analyzer = analyzer;
            this.streams = streams;
        }

        @Override
        protected Analyzer getWrappedAnalyzer(String fieldName)
        {
            return analyzer;
        }

        private void forgetBuffers()
        {
            streams.setReusableComponents(this, FIELD, null);
        }
    }

    private static final class OnePerThread extends Analyzer.ReuseStrategy
    {
        @Override
        public Analyzer.TokenStreamComponents getReusableComponents(Analyzer analyzer, String fieldName)
        {
            return (Analyzer.TokenStreamComponents) getStoredValue(analyzer);
        }

        @Override
        public void setReusableComponents(Analyzer analyzer, String fieldName, Analyzer.TokenStreamComponents components)
        {
            setStoredValue(analyzer, components);
        }
    }
}
