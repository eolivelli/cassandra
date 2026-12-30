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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.InvalidRequestException;

/**
 * The parts of Lucene from which an analyzer can be made. Each one gives tokens whose number and bytes the text and the
 * arguments bound, holds a bounded part of the text beside them, takes a time in proportion to the characters that it
 * is given, and reads no file. Every other part is refused, and every argument that would break one of these rules.
 * <p>
 * The time for a character does not grow with the length of its token either, which can be
 * {@link TextAnalyzer#MAX_TOKEN_BYTES}: each filter goes through a token a bounded number of times, but for two kinds.
 * Some stemmers look at a word again for each letter, or call themselves for it, so none gets those of more than
 * {@link #MAX_STEMMED_LENGTH}, see {@link #isStemmer}. {@code nGram} and {@code wordDelimiterGraph} copy the whole word
 * for each token that they give, so a part of its length counts with each one, see {@link #copiesWords}.
 * <p>
 * Refused among others: the parts with a regular expression, whose matcher can recurse for each character or try for
 * ever; {@code classic}, {@code htmlStrip} and the {@code simplePattern} tokenizers, which can read the rest of the
 * text again at each character; {@code germanStem} and {@code brazilianStem}, as they do that inside a token; the
 * synonyms, whose number at a place only the list bounds; {@code thai}, whose tokens depend on the JVM; and the parts
 * that read dictionaries.
 */
final class AnalyzerParts
{
    /** Longer tokens would make {@code standard} slower for each character. */
    private static final int MAX_WORD_LENGTH = 255;
    /** The characters of a word beyond which it stays as it is where a stemmer follows. */
    static final int MAX_STEMMED_LENGTH = 255;
    private static final int MAX_GRAM_LENGTH = 256;
    private static final int MAX_SHINGLE_WORDS = 16;

    /** The bytes that a filter holds for each character of a token: a copy of it, and one in the making. */
    private static final long COPIES = 8;
    /** The bytes that a filter holds for a token beside its characters, which is at least one character long. */
    private static final long HELD_TOKEN = 600;

    private static final Parts TOKENIZERS = new Parts("tokenizer");
    private static final Parts FILTERS = new Parts("filter");
    private static final Parts CHAR_FILTERS = new Parts("charFilter");

    static
    {
        TOKENIZERS.add("standard", AnalyzerParts::words, "maxTokenLength");
        TOKENIZERS.add("uax29UrlEmail", AnalyzerParts::words, "maxTokenLength");
        TOKENIZERS.add("whitespace", AnalyzerParts::characters, "rule", "maxTokenLen");
        TOKENIZERS.add("letter", AnalyzerParts::characters, "maxTokenLen");
        // the argument maxTokenLen is not a length but the size of a buffer
        TOKENIZERS.add("keyword", (chain, args) -> chain.longest = TextAnalyzer.MAX_TOKEN_BYTES);
        TOKENIZERS.add("nGram", (chain, args) -> {
            // Lucene has 1 and 2, every character
            args.putIfAbsent("minGramSize", "3");
            args.putIfAbsent("maxGramSize", "7");
            tokenizerGrams(chain, args);
        }, "minGramSize", "maxGramSize");
        TOKENIZERS.add("edgeNGram", AnalyzerParts::tokenizerGrams, "minGramSize", "maxGramSize");

        CHAR_FILTERS.add("cjkWidth", AnalyzerParts::oneForOne);
        CHAR_FILTERS.add("persian", AnalyzerParts::oneForOne);

        for (String name : new String[]{ "apostrophe", "arabicNormalization", "bengaliNormalization", "cjkWidth",
                                         "decimalDigit", "englishPossessive", "germanNormalization", "greekLowercase",
                                         "hindiNormalization", "indicNormalization", "irishLowercase", "lowercase",
                                         "norwegianNormalization", "persianNormalization", "reverseString",
                                         "scandinavianFolding", "scandinavianNormalization", "soraniNormalization",
                                         "teluguNormalization", "trim", "turkishLowercase", "uppercase" })
            FILTERS.add(name, AnalyzerParts::oneForOne);
        for (String name : new String[]{ "arabicStem", "bengaliStem", "bulgarianStem", "czechStem",
                                         "englishMinimalStem", "finnishLightStem", "frenchLightStem",
                                         "frenchMinimalStem", "galicianMinimalStem", "galicianStem", "germanLightStem",
                                         "germanMinimalStem", "greekStem", "hindiStem", "hungarianLightStem",
                                         "italianLightStem", "kStem", "latvianStem", "persianStem", "porterStem",
                                         "portugueseLightStem", "portugueseMinimalStem", "portugueseStem",
                                         "russianLightStem", "soraniStem", "spanishLightStem", "spanishMinimalStem",
                                         "spanishPluralStem", "swedishLightStem", "swedishMinimalStem", "teluguStem" })
            FILTERS.addStemmer(name);
        FILTERS.add("capitalization", AnalyzerParts::oneForOne, "onlyFirstWord", "keep", "keepIgnoreCase", "okPrefix",
                    "forceFirstLetter", "minWordLength", "maxWordCount", "maxTokenLength");
        FILTERS.add("elision", AnalyzerParts::oneForOne, "articles", "ignoreCase");
        FILTERS.addStemmer("indonesianStem", "stemDerivational");
        FILTERS.add("keepWord", AnalyzerParts::oneForOne, "words", "ignoreCase");
        // the argument pattern is a regular expression
        FILTERS.add("keywordMarker", AnalyzerParts::oneForOne, "protected", "ignoreCase");
        FILTERS.add("length", AnalyzerParts::oneForOne, "min", "max");
        FILTERS.add("limitTokenCount", AnalyzerParts::oneForOne, "maxTokenCount", "consumeAllTokens");
        FILTERS.add("limitTokenPosition", AnalyzerParts::oneForOne, "maxTokenPosition", "consumeAllTokens");
        FILTERS.addStemmer("norwegianLightStem", "variant");
        FILTERS.addStemmer("norwegianMinimalStem", "variant");
        FILTERS.add("serbianNormalization", AnalyzerParts::oneForOne, "haircut");
        FILTERS.addStemmer("snowballPorter", "language", "protected");
        FILTERS.add("stop", AnalyzerParts::oneForOne, "words", "format", "ignoreCase");
        FILTERS.add("truncate", AnalyzerParts::oneForOne, "prefixLength");

        // up to four letters for a character of three bytes
        FILTERS.add("asciiFolding", (chain, args) -> chain.multiply(2, 4), "preserveOriginal");
        FILTERS.add("keywordRepeat", (chain, args) -> chain.multiply(2, 1));
        // a character on its own and the two pairs it is in
        FILTERS.add("cjkBigram", (chain, args) -> chain.multiply(3, 1), "han", "hiragana", "katakana", "hangul",
                    "outputUnigrams");
        // a word, the two pairs it is in, and their separators
        FILTERS.add("commonGrams", (chain, args) -> chain.multiply(4, 3), "words", "format", "ignoreCase");
        FILTERS.add("commonGramsQuery", (chain, args) -> chain.multiply(4, 3), "words", "format", "ignoreCase");
        FILTERS.addCopying("nGram", AnalyzerParts::filterGrams, "minGramSize", "maxGramSize", "preserveOriginal");
        // copies the word too, but at most once for each length of a gram
        FILTERS.add("edgeNGram", AnalyzerParts::filterGrams, "minGramSize", "maxGramSize", "preserveOriginal");
        FILTERS.add("shingle", AnalyzerParts::shingles, "minShingleSize", "maxShingleSize", "outputUnigrams",
                    "outputUnigramsIfNoShingles", "tokenSeparator", "fillerToken");
        String[] delimiterArgs = { "generateWordParts", "generateNumberParts", "catenateWords", "catenateNumbers",
                                   "catenateAll", "splitOnCaseChange", "splitOnNumerics", "preserveOriginal",
                                   "protected", "stemEnglishPossessive", "types" };
        FILTERS.add("wordDelimiter", AnalyzerParts::wordParts, delimiterArgs);
        FILTERS.addCopying("wordDelimiterGraph", AnalyzerParts::wordParts, delimiterArgs);
        // both hold the tokens at the places of one of the tokenizer
        FILTERS.add("removeDuplicates", (chain, args) -> chain.holdTokens(1));
        FILTERS.add("flattenGraph", (chain, args) -> chain.holdTokens(2));
    }

    private AnalyzerParts()
    {
    }

    /**
     * Each method adds the part to the bounds of the chain before it, and returns the arguments to make it with.
     *
     * @param name in any case
     * @throws InvalidRequestException if the part or an argument is not accepted
     */
    static Map<String, String> tokenizer(String name, Map<String, String> args, Chain chain)
    {
        return TOKENIZERS.addTo(AnalyzerKind.TOKENIZER, chain, name, args);
    }

    static Map<String, String> filter(String name, Map<String, String> args, Chain chain)
    {
        // what most of them keep of one token
        chain.hold(COPIES);
        return FILTERS.addTo(AnalyzerKind.TOKEN_FILTER, chain, name, args);
    }

    static Map<String, String> charFilter(String name, Map<String, String> args, Chain chain)
    {
        return CHAR_FILTERS.addTo(AnalyzerKind.CHAR_FILTER, chain, name, args);
    }

    /**
     * @param filter one that {@link #filter} accepts
     * @return whether it stems, and leaves a word as it is that is marked as a keyword
     */
    static boolean isStemmer(String filter)
    {
        return FILTERS.part(filter).isStemmer;
    }

    /**
     * @param filter one that {@link #filter} accepts
     * @return whether each token that it gives takes a time in proportion to the word that it is made from, whose
     * parts can be as many as its characters
     */
    static boolean copiesWords(String filter)
    {
        return FILTERS.part(filter).copiesWords;
    }

    /** @return the names of the filters, for the tests to have all of them */
    static Set<String> filters()
    {
        return FILTERS.names();
    }

    static Set<String> tokenizers()
    {
        return TOKENIZERS.names();
    }

    static Set<String> charFilters()
    {
        return CHAR_FILTERS.names();
    }

    private static void oneForOne(Chain chain, Map<String, String> args)
    {
    }

    private static void words(Chain chain, Map<String, String> args)
    {
        chain.longest = number(args, "maxTokenLength", MAX_WORD_LENGTH, 1, MAX_WORD_LENGTH);
    }

    private static void characters(Chain chain, Map<String, String> args)
    {
        chain.longest = number(args, "maxTokenLen", MAX_WORD_LENGTH, 1, TextAnalyzer.MAX_TOKEN_BYTES);
    }

    private static void tokenizerGrams(Chain chain, Map<String, String> args)
    {
        int max = number(args, "maxGramSize", 1, 1, MAX_GRAM_LENGTH);
        chain.expansion *= grams(args, max);
        // of characters, some of which are pairs
        chain.longest = 2L * max;
    }

    private static void filterGrams(Chain chain, Map<String, String> args)
    {
        int max = number(args, "maxGramSize", 2, 1, MAX_GRAM_LENGTH);
        chain.multiply(grams(args, max), 1);
    }

    /**
     * A character is in as many tokens of each length as the length says, and once more in the token that is kept.
     */
    private static long grams(Map<String, String> args, int max)
    {
        long min = number(args, "minGramSize", 1, 1, max);
        return 1 + (max * (max + 1L) - min * (min - 1)) / 2;
    }

    /**
     * A word is in as many tokens of each number of words as the number says. A word takes its separator with it, and
     * one that was removed the text in its place.
     */
    private static void shingles(Chain chain, Map<String, String> args)
    {
        int max = number(args, "maxShingleSize", 2, 2, MAX_SHINGLE_WORDS);
        long separators = 1 + utf8Bound(args.getOrDefault("tokenSeparator", " ")) +
                          utf8Bound(args.getOrDefault("fillerToken", "_"));
        chain.multiply(Math.multiplyExact(max * (max + 1L) / 2, separators), Math.multiplyExact(max, separators));
        chain.hold(max * (HELD_TOKEN + COPIES));
    }

    private static void wordParts(Chain chain, Map<String, String> args)
    {
        chain.holdTokens(1);
        // the word, its parts and the three ways to join them
        chain.multiply(5, 1);
    }

    private static int number(Map<String, String> args, String name, int defaultValue, int min, int max)
    {
        String value = args.get(name);
        if (value == null)
            return defaultValue;
        try
        {
            int number = Integer.parseInt(value);
            if (number >= min && number <= max)
                return number;
        }
        catch (NumberFormatException e)
        {
            // the same message
        }
        throw new InvalidRequestException(String.format("The argument %s must be a number from %d to %d, but is '%s'",
                                                        name, min, max, value));
    }

    private static long utf8Bound(String text)
    {
        return 3L * text.length();
    }

    /**
     * What the parts of a chain, in the order in which the text goes through them, can make of a text.
     */
    static final class Chain
    {
        /** Of the chains that can be made. */
        static final long MAX_HELD_BYTES = 64 << 20;

        /** The tokens, and their bytes, for each byte of the text: a letter of one byte can have a case of two. */
        private long expansion = 2;
        /** The characters of a token. */
        private long longest;
        /** The tokens at the places of one of the tokenizer, for each of its characters. */
        private long multiplicity = 1;
        private long heldPerCharacter;
        private long held;

        /**
         * @param times how many times the bytes and the number of the tokens
         * @param longer how many times the length of one
         */
        private void multiply(long times, long longer)
        {
            expansion = Math.multiplyExact(expansion, times);
            multiplicity = Math.multiplyExact(multiplicity, times);
            // the part makes the longer tokens, those that the next one does not get included
            hold(Math.multiplyExact(COPIES, longer));
            longest = Math.min(TextAnalyzer.MAX_TOKEN_BYTES, longest * longer);
        }

        /** For a part that holds this many times the tokens at the places of one of the tokenizer. */
        private void holdTokens(long times)
        {
            hold(Math.multiplyExact(times * (HELD_TOKEN + COPIES), multiplicity));
        }

        private void hold(long perCharacter)
        {
            heldPerCharacter = Math.addExact(heldPerCharacter, perCharacter);
            held = Math.addExact(held, Math.multiplyExact(perCharacter, longest));
        }

        /** @return see {@link TextAnalyzer#expansion} */
        long expansion()
        {
            return expansion;
        }

        /**
         * @return the most bytes that the filters hold beside the token that they give
         */
        long held(long textBytes)
        {
            // a text has a byte for each character at least
            return Math.min(held, heldPerCharacter * textBytes);
        }
    }

    private interface Rule
    {
        /**
         * @param args it can add a default
         * @throws ArithmeticException if a bound does not fit in a long
         */
        void add(Chain chain, Map<String, String> args);
    }

    private static final class Part
    {
        private final Rule rule;
        private final boolean isStemmer;
        private final boolean copiesWords;
        private final Set<String> args;

        private Part(Rule rule, boolean isStemmer, boolean copiesWords, String... args)
        {
            this.rule = rule;
            this.isStemmer = isStemmer;
            this.copiesWords = copiesWords;
            this.args = Set.of(args);
        }
    }

    private static final class Parts
    {
        private final String kind;
        /** By name in lower case. */
        private final Map<String, Part> parts = new HashMap<>();
        private final Set<String> names = new TreeSet<>();

        private Parts(String kind)
        {
            this.kind = kind;
        }

        private void add(String name, Rule rule, String... args)
        {
            add(name, new Part(rule, false, false, args));
        }

        private void addStemmer(String name, String... args)
        {
            add(name, new Part(AnalyzerParts::oneForOne, true, false, args));
        }

        private void addCopying(String name, Rule rule, String... args)
        {
            add(name, new Part(rule, false, true, args));
        }

        private void add(String name, Part part)
        {
            names.add(name);
            parts.put(name.toLowerCase(Locale.ROOT), part);
        }

        @Nullable
        private Part part(String name)
        {
            return parts.get(name.toLowerCase(Locale.ROOT));
        }

        private Set<String> names()
        {
            return names;
        }

        private Map<String, String> addTo(AnalyzerKind setting, Chain chain, String name, Map<String, String> args)
        {
            Part part = part(name);
            if (part == null)
                throw new InvalidRequestException("The " + kind + " '" + name + "' is not one that a JSON index " +
                                                  "supports: " + names + "; a new index can use those that " +
                                                  "json_index." + setting.setting() + " of the coordinator has");
            Set<String> others = new HashSet<>(args.keySet());
            others.removeAll(part.args);
            if (!others.isEmpty())
                throw new InvalidRequestException("The " + kind + " '" + name + "' has arguments that a JSON index " +
                                                  "does not support: " + new TreeSet<>(others) + "; it supports " +
                                                  new TreeSet<>(part.args));
            Map<String, String> completed = new HashMap<>(args);
            try
            {
                part.rule.add(chain, completed);
                if (chain.held > Chain.MAX_HELD_BYTES)
                    throw new ArithmeticException();
            }
            catch (InvalidRequestException e)
            {
                throw new InvalidRequestException("The " + kind + " '" + name + "' is not valid: " + e.getMessage(), e);
            }
            catch (ArithmeticException e)
            {
                throw new InvalidRequestException("The " + kind + " '" + name + "' would hold too many tokens after " +
                                                  "the parts before it: use shorter grams or fewer filters, or a " +
                                                  "tokenizer that gives shorter tokens");
            }
            return completed;
        }
    }
}
