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

import java.util.List;
import java.util.Map;

import org.apache.lucene.analysis.AbstractAnalysisFactory;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.CharFilterFactory;
import org.apache.lucene.analysis.TokenFilterFactory;
import org.apache.lucene.analysis.cjk.CJKAnalyzer;
import org.apache.lucene.analysis.custom.CustomAnalyzer;

/**
 * Bounds how many times the bytes of a text the tokens of an analyzer can take, from the parts of its chain. A part
 * that is not known here has no bound.
 */
final class TokenExpansion
{
    static final long UNBOUNDED = Long.MAX_VALUE;

    /** A letter of one byte whose other case has two; no part that is known makes more of a character. */
    private static final long CASE = 2;
    /** Of a Chinese character the token itself and the two pairs it is in. */
    private static final long PAIRS = 3;

    private TokenExpansion()
    {
    }

    /**
     * @return the bound of the bytes of the tokens and of their number, for each byte of the text
     */
    static long of(Analyzer analyzer)
    {
        if (!(analyzer instanceof CustomAnalyzer))
            return analyzer instanceof CJKAnalyzer ? CASE * PAIRS : CASE;
        CustomAnalyzer chain = (CustomAnalyzer) analyzer;
        long expansion = times(CASE, of(chain.getTokenizerFactory()));
        List<CharFilterFactory> charFilters = chain.getCharFilterFactories();
        for (CharFilterFactory filter : charFilters)
            expansion = times(expansion, of(filter));
        List<TokenFilterFactory> filters = chain.getTokenFilterFactories();
        for (TokenFilterFactory filter : filters)
            expansion = times(expansion, of(filter));
        return expansion;
    }

    private static long times(long left, long right)
    {
        return left > UNBOUNDED / right ? UNBOUNDED : left * right;
    }

    private static long of(AbstractAnalysisFactory part)
    {
        Map<String, String> args = part.getOriginalArgs();
        String name = part.getClass().getSimpleName().replace("Factory", "");
        switch (name)
        {
            // each token has bytes of the text that no other one has
            case "StandardTokenizer":
            case "WhitespaceTokenizer":
            case "LetterTokenizer":
            case "KeywordTokenizer":
            case "ClassicTokenizer":
            case "UAX29URLEmailTokenizer":
            case "SimplePatternTokenizer":
            case "SimplePatternSplitTokenizer":
            case "ThaiTokenizer":
            case "HTMLStripCharFilter":
            case "CJKWidthCharFilter":
            case "PersianCharFilter":
            // each token comes from one token
            case "ApostropheFilter":
            case "CJKWidthFilter":
            case "CapitalizationFilter":
            case "ClassicFilter":
            case "DecimalDigitFilter":
            case "ElisionFilter":
            case "EnglishPossessiveFilter":
            case "FlattenGraphFilter":
            case "GreekLowerCaseFilter":
            case "IrishLowerCaseFilter":
            case "KeepWordFilter":
            case "KeywordMarkerFilter":
            case "LengthFilter":
            case "LimitTokenCountFilter":
            case "LimitTokenPositionFilter":
            case "LowerCaseFilter":
            case "RemoveDuplicatesTokenFilter":
            case "ReverseStringFilter":
            case "ScandinavianFoldingFilter":
            case "ScandinavianNormalizationFilter":
            case "SnowballPorterFilter":
            case "StopFilter":
            case "TrimFilter":
            case "TruncateTokenFilter":
            case "TurkishLowerCaseFilter":
            case "UpperCaseFilter":
                return 1;
            case "PatternTokenizer":
                // the groups of two matches can have the same text
                return args.containsKey("group") ? UNBOUNDED : 1;
            case "ASCIIFoldingFilter":
            case "KeywordRepeatFilter":
                return 2;
            case "CJKBigramFilter":
                return PAIRS;
            case "CommonGramsFilter":
            case "CommonGramsQueryFilter":
                // a word, the pairs it is in, and their separators
                return 4;
            case "WordDelimiterFilter":
            case "WordDelimiterGraphFilter":
                // the word, its parts and the three ways to join them
                return 5;
            case "NGramTokenizer":
            case "NGramFilter":
            case "EdgeNGramTokenizer":
            case "EdgeNGramFilter":
                return grams(name.endsWith("Tokenizer") ? 1 : 0, args);
            case "ShingleFilter":
                return shingles(args);
            case "SynonymFilter":
            case "SynonymGraphFilter":
                // at each word at most all of them
                return 1 + Math.max(utf8Bound(args.get("synonyms")), 1);
            default:
                boolean isStemmer = name.endsWith("StemFilter") && !name.startsWith("Hunspell");
                return isStemmer || name.endsWith("NormalizationFilter") ? 1 : UNBOUNDED;
        }
    }

    /**
     * A character is in as many tokens of each length as the length says, once more in the token that is kept.
     *
     * @param defaultSize of a tokenizer, whose arguments can be left out
     */
    private static long grams(int defaultSize, Map<String, String> args)
    {
        long min = number(args, "minGramSize", defaultSize);
        long max = number(args, "maxGramSize", Math.max(defaultSize, 2));
        if (min < 0 || max > Integer.MAX_VALUE)
            return UNBOUNDED;
        return 1 + (max * (max + 1) - min * (min - 1)) / 2;
    }

    /**
     * A word is in as many tokens of each number of words as the number says. A word takes its separator with it, and
     * a word that was removed the text that is in its place.
     */
    private static long shingles(Map<String, String> args)
    {
        long max = number(args, "maxShingleSize", 2);
        if (max > Integer.MAX_VALUE)
            return UNBOUNDED;
        long separator = args.containsKey("tokenSeparator") ? utf8Bound(args.get("tokenSeparator")) : 1;
        long filler = args.containsKey("fillerToken") ? utf8Bound(args.get("fillerToken")) : 1;
        return times(max * (max + 1) / 2, 1 + separator + filler);
    }

    private static long number(Map<String, String> args, String name, long defaultValue)
    {
        String value = args.get(name);
        return value == null ? defaultValue : Long.parseLong(value);
    }

    private static long utf8Bound(String text)
    {
        return text == null ? 0 : 3L * text.length();
    }
}
