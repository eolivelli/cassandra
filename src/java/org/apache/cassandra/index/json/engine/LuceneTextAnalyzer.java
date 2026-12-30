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
import java.io.Reader;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.ArgsStringLoader;
import org.apache.cassandra.index.sai.analyzer.LuceneClassNameAndArgs;
import org.apache.cassandra.index.sai.analyzer.LuceneCustomAnalyzerConfig;
import org.apache.cassandra.index.sai.analyzer.filter.BuiltInAnalyzers;
import org.apache.lucene.analysis.AbstractAnalysisFactory;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.AnalyzerWrapper;
import org.apache.lucene.analysis.CharFilterFactory;
import org.apache.lucene.analysis.FilteringTokenFilter;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenFilterFactory;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.TokenizerFactory;
import org.apache.lucene.analysis.core.FlattenGraphFilterFactory;
import org.apache.lucene.analysis.core.KeywordTokenizerFactory;
import org.apache.lucene.analysis.miscellaneous.WordDelimiterFilterFactory;
import org.apache.lucene.analysis.miscellaneous.WordDelimiterGraphFilterFactory;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.analysis.tokenattributes.KeywordAttribute;
import org.apache.lucene.analysis.tokenattributes.OffsetAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionLengthAttribute;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.CloseableThreadLocal;
import org.apache.lucene.util.ResourceLoaderAware;
import org.apache.lucene.util.Version;

import static org.apache.cassandra.utils.JsonUtils.JSON_OBJECT_MAPPER;

/**
 * An analyzer of Lucene: a built-in one, or a chain of the tokenizers and filters of {@link AnalyzerParts}.
 * <p>
 * An analysis always ends: the text that is read and the tokens that each part of a chain gives, those that a later
 * part leaves out included, count as {@link Visitor#progress}. A token of more characters than {@link #MAX_TOKEN_BYTES}
 * is left out after the part that gives it, so that no filter works on a longer one or holds it.
 */
public final class LuceneTextAnalyzer implements TextAnalyzer
{
    private static final String FIELD = "text";
    /** The behaviour of the parts, whatever version of Lucene runs them. */
    private static final String LUCENE_VERSION = Version.LUCENE_9_8_0.toString();

    /** Accepts no text after the definition and no member twice. */
    private static final ObjectReader DEFINITIONS =
        JSON_OBJECT_MAPPER.readerFor(LuceneCustomAnalyzerConfig.class)
                          .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                          .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    /** Both kinds of filters together. */
    private static final int MAX_FILTERS = 16;
    private static final int CHARACTERS_BETWEEN_CHECKS = 4_096;
    /** The characters of a word that take as long to copy as one to analyze, or less. */
    private static final int COPIED_CHARACTERS = 16;
    /** For each byte of the text, of the token that is as long as the text and of the copy that it grows into. */
    private static final long BUFFERS_PER_BYTE = 10;
    /** After a text whose buffers can take more, a thread drops them. */
    private static final long MAX_KEPT_BYTES = 1 << 20;

    /** The analyzer whose tokens depend on the data of the JVM for a language. */
    private static final BuiltInAnalyzers REFUSED = BuiltInAnalyzers.THAI;

    /** Null for a chain. */
    @Nullable
    private final Analyzer builtIn;
    private final List<CharFilterFactory> charFilters = new ArrayList<>();
    @Nullable
    private final TokenizerFactory tokenizer;
    private final List<Filter> filters = new ArrayList<>();
    private final AnalyzerParts.Chain bounds = new AnalyzerParts.Chain();
    private final boolean givesGraphs;
    private final long expansion;

    private final CloseableThreadLocal<Analysis> analyses = new CloseableThreadLocal<>();

    private LuceneTextAnalyzer(BuiltInAnalyzers analyzer)
    {
        // a Chinese character is in three tokens
        expansion = analyzer == BuiltInAnalyzers.CJK ? 6 : 2;
        builtIn = analyzer.getNewAnalyzer();
        tokenizer = null;
        givesGraphs = false;
    }

    private LuceneTextAnalyzer(LuceneCustomAnalyzerConfig definition)
    {
        builtIn = null;
        if (definition.getFilters().size() + definition.getCharFilters().size() > MAX_FILTERS)
            throw new InvalidRequestException("An analyzer can have " + MAX_FILTERS + " filters and charFilters");
        for (LuceneClassNameAndArgs part : definition.getCharFilters())
        {
            String name = name(part, "charFilter");
            Map<String, String> args = AnalyzerParts.charFilter(name, part.getArgs(), bounds);
            charFilters.add(make(name, args, CharFilterFactory::forName));
        }
        LuceneClassNameAndArgs first = definition.getTokenizer();
        String tokenizerName = tokenizerName(definition);
        Map<String, String> tokenizerArgs = AnalyzerParts.tokenizer(tokenizerName,
                                                                    first == null ? Map.of() : first.getArgs(), bounds);
        tokenizer = make(tokenizerName, tokenizerArgs, TokenizerFactory::forName);
        boolean hasGraphFilter = false;
        for (LuceneClassNameAndArgs part : definition.getFilters())
        {
            String name = name(part, "filter");
            Map<String, String> args = AnalyzerParts.filter(name, part.getArgs(), bounds);
            TokenFilterFactory filter = make(name, args, TokenFilterFactory::forName);
            filters.add(new Filter(name, filter));
            hasGraphFilter |= filter instanceof WordDelimiterGraphFilterFactory;
        }
        givesGraphs = hasGraphFilter;
        expansion = bounds.expansion();
        try
        {
            // some arguments are looked at only when a part is used
            analyze("a", new Visitor()
            {
                @Override
                public boolean token(Bytes term, int positionIncrement, int positionLength)
                {
                    return true;
                }

                @Override
                public boolean progress(int characters)
                {
                    return true;
                }
            });
        }
        catch (AnalysisFailedException e)
        {
            throw new InvalidRequestException("The arguments are not valid: " + e.getCause().getMessage(), e);
        }
    }

    /**
     * @param definition the name of a built-in analyzer, in any case, or a JSON object with a tokenizer, its filters
     * and its character filters
     * @throws InvalidRequestException if the definition is not valid, or can give an index the tokens of a graph
     */
    public static LuceneTextAnalyzer forIndex(String definition)
    {
        LuceneTextAnalyzer analyzer = of(definition);
        TokenFilterFactory unflattened = null;
        for (Filter filter : analyzer.filters)
        {
            if (filter.factory instanceof WordDelimiterGraphFilterFactory)
                unflattened = filter.factory;
            else if (filter.factory instanceof FlattenGraphFilterFactory)
                unflattened = null;
        }
        if (unflattened != null)
            throw new InvalidRequestException("The filter " + WordDelimiterGraphFilterFactory.NAME +
                                              " of an index analyzer must be followed by the filter " +
                                              FlattenGraphFilterFactory.NAME);
        return analyzer;
    }

    /**
     * @param definition as for {@link #forIndex}
     * @throws InvalidRequestException if the definition is not valid, or can give wrong answers for a query
     */
    public static LuceneTextAnalyzer forQueries(String definition)
    {
        LuceneTextAnalyzer analyzer = of(definition);
        for (Filter filter : analyzer.filters)
        {
            // a word joined from its parts, or kept beside them, is at the place of one of them: a text with it alone
            // would lack the others
            if (filter.factory instanceof WordDelimiterFilterFactory
                && keepsWordsWithTheirParts(filter.factory.getOriginalArgs()))
                throw new InvalidRequestException("The filter " + WordDelimiterFilterFactory.NAME + " of a query " +
                                                  "analyzer cannot have preserveOriginal, catenateWords, " +
                                                  "catenateNumbers or catenateAll: set query_analyzer to a chain " +
                                                  "without them");
        }
        return analyzer;
    }

    private static boolean keepsWordsWithTheirParts(Map<String, String> args)
    {
        for (String name : new String[]{ "preserveOriginal", "catenateWords", "catenateNumbers", "catenateAll" })
        {
            if (!args.getOrDefault(name, "0").equals("0"))
                return true;
        }
        return false;
    }

    /**
     * @return the names of the built-in analyzers that an index can have
     */
    static Set<String> builtInNames()
    {
        Set<String> names = new TreeSet<>();
        for (BuiltInAnalyzers analyzer : BuiltInAnalyzers.values())
        {
            if (analyzer != REFUSED)
                names.add(analyzer.name().toLowerCase(Locale.ROOT));
        }
        return names;
    }

    /**
     * @param definition one that {@link #forIndex} or {@link #forQueries} accepts
     * @return the names in it, as it writes them, by kind. A chain without a tokenizer has {@code keyword}
     */
    public static Map<AnalyzerKind, List<String>> names(String definition)
    {
        if (builtIn(definition) != null)
            return Map.of(AnalyzerKind.ANALYZER, List.of(definition.trim()));

        LuceneCustomAnalyzerConfig chain = chain(definition);
        List<String> filters = new ArrayList<>();
        for (LuceneClassNameAndArgs filter : chain.getFilters())
            filters.add(filter.getName());
        List<String> charFilters = new ArrayList<>();
        for (LuceneClassNameAndArgs charFilter : chain.getCharFilters())
            charFilters.add(charFilter.getName());
        Map<AnalyzerKind, List<String>> names = new EnumMap<>(AnalyzerKind.class);
        names.put(AnalyzerKind.TOKENIZER, List.of(tokenizerName(chain)));
        names.put(AnalyzerKind.TOKEN_FILTER, filters);
        names.put(AnalyzerKind.CHAR_FILTER, charFilters);
        return names;
    }

    private static String tokenizerName(LuceneCustomAnalyzerConfig chain)
    {
        LuceneClassNameAndArgs tokenizer = chain.getTokenizer();
        return tokenizer == null ? KeywordTokenizerFactory.NAME : name(tokenizer, "tokenizer");
    }

    private static LuceneTextAnalyzer of(String definition)
    {
        BuiltInAnalyzers analyzer = builtIn(definition);
        if (analyzer == REFUSED)
            throw new InvalidRequestException("The analyzer '" + definition + "' is not one that a JSON index " +
                                              "supports: its tokens depend on the JVM");
        return analyzer == null ? new LuceneTextAnalyzer(chain(definition)) : new LuceneTextAnalyzer(analyzer);
    }

    /**
     * @return the built-in analyzer with this name, null for none
     */
    @Nullable
    private static BuiltInAnalyzers builtIn(String definition)
    {
        String name = definition.trim().toUpperCase(Locale.ROOT);
        for (BuiltInAnalyzers analyzer : BuiltInAnalyzers.values())
        {
            if (analyzer.name().equals(name))
                return analyzer;
        }
        return null;
    }

    private static LuceneCustomAnalyzerConfig chain(String definition)
    {
        LuceneCustomAnalyzerConfig config;
        try
        {
            config = DEFINITIONS.readValue(definition);
        }
        catch (JsonProcessingException e)
        {
            throw new InvalidRequestException("Neither the name of an analyzer nor a JSON object with a tokenizer, " +
                                              "filters and charFilters: " + e.getOriginalMessage(), e);
        }
        if (config == null || (config.getTokenizer() == null && config.getFilters().isEmpty()
                               && config.getCharFilters().isEmpty()))
            throw new InvalidRequestException("An analyzer needs a tokenizer, a filter or a charFilter");
        return config;
    }

    private static String name(@Nullable LuceneClassNameAndArgs part, String kind)
    {
        if (part == null || part.getName() == null)
            throw new InvalidRequestException("A " + kind + " needs a name");
        for (Map.Entry<String, String> arg : part.getArgs().entrySet())
        {
            if (arg.getValue() == null)
                throw new InvalidRequestException("The argument " + arg.getKey() + " of the " + kind + " '" +
                                                  part.getName() + "' is null");
        }
        return part.getName();
    }

    private interface Maker<T>
    {
        T make(String name, Map<String, String> args);
    }

    private static <T extends AbstractAnalysisFactory> T make(String name, Map<String, String> args, Maker<T> maker)
    {
        args.put(AbstractAnalysisFactory.LUCENE_MATCH_VERSION_PARAM, LUCENE_VERSION);
        try
        {
            T part = maker.make(name, args);
            // the text of an argument where a part expects the name of a file
            if (part instanceof ResourceLoaderAware)
                ((ResourceLoaderAware) part).inform(new ArgsStringLoader());
            return part;
        }
        catch (IOException | RuntimeException e)
        {
            // Lucene wraps what a constructor throws
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new InvalidRequestException("The arguments of '" + name + "' are not valid: " + cause.getMessage(),
                                              e);
        }
    }

    @Override
    public long expansion()
    {
        return expansion;
    }

    @Override
    public long bufferBytes(long textBytes)
    {
        return BUFFERS_PER_BYTE * textBytes + bounds.held(textBytes);
    }

    @Override
    public int analyze(String text, Visitor visitor)
    {
        Analysis analysis = analyses.get();
        if (analysis == null)
        {
            analysis = new Analysis();
            analyses.set(analysis);
        }
        // one that fails or is stopped inside a filter leaves it in an unknown state
        boolean isReusable = false;
        analysis.meter.visitor = visitor;
        try
        {
            int left = analyze(analysis, text);
            isReusable = bufferBytes(text.length()) <= MAX_KEPT_BYTES;
            analysis.meter.tellRest();
            return left;
        }
        catch (StoppedException e)
        {
            return 0;
        }
        catch (Throwable t)
        {
            boolean isOfTheNode = t instanceof VirtualMachineError && !(t instanceof StackOverflowError);
            if (analysis.meter.isVisiting || isOfTheNode)
                throw t;
            throw new AnalysisFailedException(t);
        }
        finally
        {
            analysis.meter.end();
            if (!isReusable)
                analyses.set(null);
        }
    }

    private int analyze(Analysis analysis, String text)
    {
        try (TokenStream stream = analysis.parts.tokenStream(FIELD, text))
        {
            analysis.stream = stream;
            return analyze(stream, analysis.meter);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private int analyze(TokenStream stream, Meter meter) throws IOException
    {
        CharTermAttribute characters = stream.addAttribute(CharTermAttribute.class);
        PositionIncrementAttribute increments = stream.addAttribute(PositionIncrementAttribute.class);
        PositionLengthAttribute lengths = stream.addAttribute(PositionLengthAttribute.class);
        // not those of the attribute: a filter that holds tokens would have a copy of the last ones beside each
        BytesRefBuilder bytes = new BytesRefBuilder();
        stream.reset();
        int skipped = 0;
        boolean isFirst = true;
        while (stream.incrementToken())
        {
            int increment = increments.getPositionIncrement() + skipped;
            // a character has a byte at least
            boolean isTooLong = characters.length() > MAX_TOKEN_BYTES;
            if (!isTooLong)
                bytes.copyChars(characters.buffer(), 0, characters.length());
            if (isTooLong || bytes.length() > MAX_TOKEN_BYTES)
            {
                skipped = increment;
                continue;
            }
            skipped = 0;
            if (isFirst && increment == 0)
                increment = 1;
            isFirst = false;
            byte[] term = Arrays.copyOf(bytes.bytes(), bytes.length());
            if (!meter.token(Bytes.wrap(term), increment, givesGraphs ? lengths.getPositionLength() : 1))
            {
                // the visitor does not want to know more
                meter.characters = 0;
                return 0;
            }
        }
        stream.end();
        return increments.getPositionIncrement() + skipped;
    }

    /** @return the parts that this thread uses, with their buffers, and has kept for its next text; null for none */
    @VisibleForTesting
    @Nullable
    TokenStream kept()
    {
        Analysis analysis = analyses.get();
        return analysis == null ? null : analysis.stream;
    }

    private static final class Filter
    {
        private final TokenFilterFactory factory;
        private final boolean isStemmer;
        private final boolean copiesWords;

        private Filter(String name, TokenFilterFactory factory)
        {
            this.factory = factory;
            isStemmer = AnalyzerParts.isStemmer(name);
            copiesWords = AnalyzerParts.copiesWords(name);
        }
    }

    /**
     * The parts that a thread uses again for each text.
     */
    private final class Analysis
    {
        private final Meter meter = new Meter();
        private final Analyzer parts = builtIn == null ? new Chain(meter) : new BuiltIn(builtIn, meter);
        /** Of the last text. */
        @Nullable
        private TokenStream stream;
    }

    private final class Chain extends Analyzer
    {
        private final Meter meter;

        private Chain(Meter meter)
        {
            this.meter = meter;
        }

        @Override
        protected Reader initReader(String fieldName, Reader reader)
        {
            Reader read = new MeteredReader(reader, meter);
            for (CharFilterFactory filter : charFilters)
                read = filter.create(read);
            return read;
        }

        @Override
        protected TokenStreamComponents createComponents(String fieldName)
        {
            Tokenizer first = tokenizer.create();
            MeteredTokens stream = new MeteredTokens(first, meter, null);
            for (Filter filter : filters)
            {
                TokenStream made = filter.isStemmer ? stemmer(filter.factory, stream) : filter.factory.create(stream);
                stream = new MeteredTokens(made, meter, filter.copiesWords ? stream : null);
            }
            return new TokenStreamComponents(first, stream);
        }

        private TokenStream stemmer(TokenFilterFactory filter, TokenStream words)
        {
            LongWords longWords = new LongWords(words);
            return new StemmedWords(filter.create(longWords), longWords);
        }
    }

    /**
     * Its parts are not known. They give a token for each one of the tokenizer or a few, so the text that is read is
     * enough to count. Those with a stemmer have a tokenizer that ends a word after 255 characters.
     */
    private static final class BuiltIn extends AnalyzerWrapper
    {
        private final Analyzer analyzer;
        private final Meter meter;

        private BuiltIn(Analyzer analyzer, Meter meter)
        {
            super(GLOBAL_REUSE_STRATEGY);
            this.analyzer = analyzer;
            this.meter = meter;
        }

        @Override
        protected Analyzer getWrappedAnalyzer(String fieldName)
        {
            return analyzer;
        }

        @Override
        protected Reader wrapReader(String fieldName, Reader reader)
        {
            return new MeteredReader(reader, meter);
        }
    }

    /**
     * Counts what the parts do for one text, and asks the visitor whether to go on, also when no token reaches it.
     */
    private static final class Meter
    {
        @Nullable
        private Visitor visitor;
        /** The characters since the visitor was asked. */
        private int characters;
        private boolean isVisiting;

        private void count(int more)
        {
            characters += more;
            if (characters >= CHARACTERS_BETWEEN_CHECKS)
                tell();
        }

        /** At the end of a text, so that many short ones count as a long one. */
        private void tellRest()
        {
            if (characters > 0)
                tell();
        }

        private void tell()
        {
            isVisiting = true;
            boolean goesOn = visitor.progress(characters);
            isVisiting = false;
            characters = 0;
            if (!goesOn)
                throw StoppedException.INSTANCE;
        }

        private boolean token(Bytes term, int positionIncrement, int positionLength)
        {
            isVisiting = true;
            boolean goesOn = visitor.token(term, positionIncrement, positionLength);
            isVisiting = false;
            return goesOn;
        }

        private void end()
        {
            visitor = null;
            characters = 0;
            isVisiting = false;
        }
    }

    private static final class MeteredReader extends Reader
    {
        private final Reader reader;
        private final Meter meter;

        private MeteredReader(Reader reader, Meter meter)
        {
            this.reader = reader;
            this.meter = meter;
        }

        @Override
        public int read(char[] buffer, int offset, int length) throws IOException
        {
            int read = reader.read(buffer, offset, Math.min(length, CHARACTERS_BETWEEN_CHECKS));
            if (read > 0)
                meter.count(read);
            return read;
        }

        @Override
        public void close() throws IOException
        {
            reader.close();
        }
    }

    /**
     * The tokens of a part, without those that are too long. A filter that joins tokens fails on one that begins before
     * the token in front of it, as {@code wordDelimiter} can give: it gets the place of that one.
     */
    private static final class MeteredTokens extends FilteringTokenFilter
    {
        private final Meter meter;
        /** Those that the part copies for each token that it gives, null when it does not. */
        @Nullable
        private final MeteredTokens words;
        private final CharTermAttribute term = addAttribute(CharTermAttribute.class);
        private final OffsetAttribute offsets = addAttribute(OffsetAttribute.class);
        private int lastStart;
        private int lastLength;

        private MeteredTokens(TokenStream tokens, Meter meter, @Nullable MeteredTokens words)
        {
            super(tokens);
            this.meter = meter;
            this.words = words;
        }

        @Override
        protected boolean accept()
        {
            // the next part can change the token before it is asked for another
            lastLength = term.length();
            meter.count(1 + lastLength + (words == null ? 0 : words.lastLength / COPIED_CHARACTERS));
            if (offsets.startOffset() < lastStart)
                offsets.setOffset(lastStart, Math.max(lastStart, offsets.endOffset()));
            lastStart = offsets.startOffset();
            return lastLength <= MAX_TOKEN_BYTES;
        }

        @Override
        public void reset() throws IOException
        {
            super.reset();
            lastStart = 0;
        }
    }

    /**
     * Marks the words that are too long for a stemmer as keywords, which it leaves as they are.
     */
    private static final class LongWords extends TokenFilter
    {
        private final CharTermAttribute term = addAttribute(CharTermAttribute.class);
        private final KeywordAttribute keyword = addAttribute(KeywordAttribute.class);
        /** Whether this marked the last one. */
        private boolean isMarked;

        private LongWords(TokenStream words)
        {
            super(words);
        }

        @Override
        public boolean incrementToken() throws IOException
        {
            if (!input.incrementToken())
                return false;
            isMarked = term.length() > AnalyzerParts.MAX_STEMMED_LENGTH && !keyword.isKeyword();
            if (isMarked)
                keyword.setKeyword(true);
            return true;
        }
    }

    /**
     * The words of a stemmer, which gives one for each that it takes, without the marks of {@link LongWords}: other
     * filters look at them too.
     */
    private static final class StemmedWords extends TokenFilter
    {
        private final LongWords longWords;
        private final KeywordAttribute keyword = addAttribute(KeywordAttribute.class);

        private StemmedWords(TokenStream stemmer, LongWords longWords)
        {
            super(stemmer);
            this.longWords = longWords;
        }

        @Override
        public boolean incrementToken() throws IOException
        {
            if (!input.incrementToken())
                return false;
            if (longWords.isMarked)
                keyword.setKeyword(false);
            return true;
        }
    }

    /** Leaves an analysis from inside a filter. */
    private static final class StoppedException extends RuntimeException
    {
        private static final StoppedException INSTANCE = new StoppedException();

        private StoppedException()
        {
            super("Stopped", null, false, false);
        }
    }
}
