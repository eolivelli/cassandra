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

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.JSONAnalyzerParser;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.AnalyzerWrapper;
import org.apache.lucene.analysis.TokenFilterFactory;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.core.FlattenGraphFilterFactory;
import org.apache.lucene.analysis.custom.CustomAnalyzer;
import org.apache.lucene.analysis.miscellaneous.WordDelimiterGraphFilterFactory;
import org.apache.lucene.analysis.synonym.SynonymFilterFactory;
import org.apache.lucene.analysis.synonym.SynonymGraphFilterFactory;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionLengthAttribute;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.util.BytesRef;

/**
 * An analyzer of Lucene: a built-in one or a chain of its tokenizers and filters.
 */
public final class LuceneTextAnalyzer implements TextAnalyzer
{
    private static final String FIELD = "text";

    /** After a longer text a thread drops the buffers of the analyzer, some of which are as long as the text. */
    private static final int MAX_REUSED_LENGTH = 1 << 16;

    private final ReusedAnalyzer analyzer;
    private final boolean givesGraphs;
    private final long expansion;

    private LuceneTextAnalyzer(Analyzer analyzer)
    {
        this.analyzer = new ReusedAnalyzer(analyzer);
        this.expansion = TokenExpansion.of(analyzer);
        boolean givesGraphs = false;
        for (TokenFilterFactory filter : filters(analyzer))
            givesGraphs |= filter instanceof SynonymFilterFactory || isGraphFilter(filter);
        this.givesGraphs = givesGraphs;
    }

    /**
     * @param definition the name of a built-in analyzer, in any case, or a JSON object with a tokenizer, its filters
     * and its character filters
     * @throws InvalidRequestException if the definition is not valid, or can give an index the tokens of a graph
     */
    public static LuceneTextAnalyzer forIndex(String definition)
    {
        Analyzer analyzer = parse(definition);
        TokenFilterFactory unflattened = null;
        for (TokenFilterFactory filter : filters(analyzer))
        {
            if (isGraphFilter(filter))
                unflattened = filter;
            else if (filter instanceof FlattenGraphFilterFactory)
                unflattened = null;
        }
        if (unflattened != null)
            throw new InvalidRequestException("The filter " + TokenFilterFactory.findSPIName(unflattened.getClass()) +
                                              " of an index analyzer must be followed by the filter " +
                                              FlattenGraphFilterFactory.NAME);
        return new LuceneTextAnalyzer(analyzer);
    }

    /**
     * @param definition as for {@link #forIndex}
     * @throws InvalidRequestException if the definition is not valid
     */
    public static LuceneTextAnalyzer forQueries(String definition)
    {
        return new LuceneTextAnalyzer(parse(definition));
    }

    private static Analyzer parse(String definition)
    {
        try
        {
            return JSONAnalyzerParser.parse(definition).left;
        }
        catch (InvalidRequestException e)
        {
            throw e;
        }
        catch (IOException | RuntimeException e)
        {
            throw new InvalidRequestException("Invalid analyzer: " + e.getMessage(), e);
        }
    }

    /** @return none for an analyzer that is not a chain, none of which gives graphs */
    private static List<TokenFilterFactory> filters(Analyzer analyzer)
    {
        return analyzer instanceof CustomAnalyzer ? ((CustomAnalyzer) analyzer).getTokenFilterFactories() : List.of();
    }

    /**
     * @return whether its tokens cannot be in an index as they are
     */
    private static boolean isGraphFilter(TokenFilterFactory filter)
    {
        return filter instanceof SynonymGraphFilterFactory || filter instanceof WordDelimiterGraphFilterFactory;
    }

    @Override
    public long expansion()
    {
        return expansion;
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
        public void setReusableComponents(Analyzer analyzer,
                                          String fieldName,
                                          Analyzer.TokenStreamComponents components)
        {
            setStoredValue(analyzer, components);
        }
    }
}
