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

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;

import com.google.common.base.Strings;
import com.google.common.collect.Collections2;
import org.junit.Test;

import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.ServerThread;
import org.apache.cassandra.index.sai.analyzer.filter.BuiltInAnalyzers;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.lucene.analysis.CharFilterFactory;
import org.apache.lucene.analysis.TokenFilterFactory;
import org.apache.lucene.analysis.TokenizerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class LuceneTextAnalyzerTest
{
    private static final String WHITESPACE = "{\"tokenizer\":{\"name\":\"whitespace\"}";

    /** The arguments that a filter needs, and those with which it gives most. */
    private static final Map<String, List<String>> FILTER_ARGS = Map.ofEntries(
        Map.entry("asciiFolding", List.of("", "'preserveOriginal':'true'")),
        Map.entry("cjkBigram", List.of("", "'outputUnigrams':'true'")),
        Map.entry("commonGrams", List.of("", "'words':'a\\\\,ab\\\\,x'")),
        Map.entry("commonGramsQuery", List.of("", "'words':'a\\\\,ab\\\\,x'")),
        Map.entry("edgeNGram", List.of("'minGramSize':'1','maxGramSize':'256','preserveOriginal':'true'",
                                       "'minGramSize':'3','maxGramSize':'9'")),
        Map.entry("keepWord", List.of("'words':'a\\\\,b\\\\,ab'")),
        Map.entry("length", List.of("'min':'2','max':'300'")),
        Map.entry("limitTokenCount", List.of("'maxTokenCount':'5'", "'maxTokenCount':'5','consumeAllTokens':'true'")),
        Map.entry("limitTokenPosition", List.of("'maxTokenPosition':'5'")),
        Map.entry("nGram", List.of("'minGramSize':'1','maxGramSize':'9'",
                                   "'minGramSize':'3','maxGramSize':'3','preserveOriginal':'true'")),
        Map.entry("shingle", List.of("", "'maxShingleSize':'5'",
                                     "'maxShingleSize':'4','tokenSeparator':'<->','fillerToken':'\u20ac\u20ac'")),
        Map.entry("snowballPorter", List.of("", "'language':'German2'", "'language':'Turkish'")),
        Map.entry("truncate", List.of("", "'prefixLength':'2'")),
        Map.entry("wordDelimiter", List.of("", "'catenateAll':'1','catenateWords':'1','catenateNumbers':'1'," +
                                               "'preserveOriginal':'1'")),
        Map.entry("wordDelimiterGraph", List.of("", "'catenateAll':'1','catenateWords':'1'," +
                                                    "'catenateNumbers':'1','preserveOriginal':'1'")));

    private static final List<String> SNOWBALL =
        List.of("Arabic", "Armenian", "Basque", "Catalan", "Danish", "Dutch", "English", "Estonian", "Finnish",
                "French", "German", "German2", "Greek", "Hindi", "Hungarian", "Indonesian", "Irish", "Italian", "Kp",
                "Lithuanian", "Lovins", "Nepali", "Norwegian", "Porter", "Portuguese", "Romanian", "Russian", "Serbian",
                "Spanish", "Swedish", "Tamil", "Turkish", "Yiddish");
    private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();

    /** A visitor that never stops an analysis without tokens. */
    interface Tokens extends TextAnalyzer.Visitor
    {
        @Override
        default boolean progress(int characters)
        {
            return true;
        }
    }

    static int analyze(TextAnalyzer analyzer, String text, Tokens visitor)
    {
        return analyzer.analyze(text, visitor);
    }

    /** @param parts with single quotes */
    private static String chain(String parts)
    {
        return '{' + parts.replace('\'', '"') + '}';
    }

    private static String filter(String tokenizer, String name, String args)
    {
        String flattened = name.equals("wordDelimiterGraph") ? ",{'name':'flattenGraph'}" : "";
        return chain("'tokenizer':" + tokenizer + ",'filters':[{'name':'" + name + "','args':{" + args + "}}" +
                     flattened + ']');
    }

    /** @return chains with each of the parts of which one can be made */
    private static List<String> chains()
    {
        List<String> tokenizers = new ArrayList<>();
        for (String name : AnalyzerParts.tokenizers())
            tokenizers.add("{'name':'" + name + "'}");
        String longWords = "{'name':'whitespace','args':{'maxTokenLen':'8192'}}";
        tokenizers.add(longWords);
        tokenizers.add("{'name':'letter','args':{'maxTokenLen':'8192'}}");
        tokenizers.add("{'name':'nGram','args':{'minGramSize':'1','maxGramSize':'1'}}");
        tokenizers.add("{'name':'nGram','args':{'minGramSize':'1','maxGramSize':'9'}}");
        tokenizers.add("{'name':'edgeNGram','args':{'minGramSize':'1','maxGramSize':'256'}}");
        List<String> chains = new ArrayList<>();
        for (String tokenizer : tokenizers)
            chains.add(chain("'tokenizer':" + tokenizer));
        for (String name : AnalyzerParts.charFilters())
            chains.add(chain("'charFilters':[{'name':'" + name + "'}]"));
        for (String name : AnalyzerParts.filters())
        {
            for (String args : FILTER_ARGS.getOrDefault(name, List.of("")))
            {
                chains.add(filter(longWords, name, args));
                chains.add(filter("{'name':'standard'}", name, args));
            }
        }
        String folding = "{'name':'asciiFolding','args':{'preserveOriginal':'true'}}";
        chains.add(chain("'filters':[" + folding + ',' + folding + ',' + folding + ",{'name':'removeDuplicates'}]"));
        chains.add(chain("'tokenizer':" + longWords + ",'filters':[{'name':'shingle'},{'name':'shingle'}]"));
        // the repeated words are repeated again
        chains.add(chain("'tokenizer':" + longWords + ",'filters':[" +
                         String.join(",", Collections.nCopies(5, "{'name':'keywordRepeat'}")) + ']'));
        for (BuiltInAnalyzers analyzer : BuiltInAnalyzers.values())
        {
            if (analyzer != BuiltInAnalyzers.THAI)
                chains.add(analyzer.name());
        }
        return chains;
    }

    private static List<String> tokens(TextAnalyzer analyzer, String text)
    {
        List<String> tokens = new ArrayList<>();
        int end = analyze(analyzer, text, (term, increment, length) -> {
            tokens.add(string(term) + '+' + increment + (length == 1 ? "" : "x" + length));
            return true;
        });
        tokens.add("end+" + end);
        return tokens;
    }

    private static String string(Bytes term)
    {
        return new String(term.array(), StandardCharsets.UTF_8);
    }

    private static void assertRefused(String definition, String message)
    {
        assertThatThrownBy(() -> LuceneTextAnalyzer.forIndex(definition))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    @Test
    public void testPositionsOfRemovedWords()
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("Stop");
        assertThat(tokens(analyzer, "the fox of the wood is")).containsExactly("fox+2", "wood+3", "end+1");
        assertThat(tokens(analyzer, "the of")).containsExactly("end+2");
        assertThat(tokens(analyzer, "")).containsExactly("end+0");
    }

    @Test
    public void testLongTokensAreLeftOut()
    {
        String words = "{'name':'whitespace','args':{'maxTokenLen':'8192'}}";
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(filter(words, "asciiFolding", ""));
        String longest = Strings.repeat("x", TextAnalyzer.MAX_TOKEN_BYTES);
        assertThat(tokens(analyzer, longest)).containsExactly(longest + "+1", "end+0");
        // two letters for each one
        String tooLong = Strings.repeat("\u00c6", TextAnalyzer.MAX_TOKEN_BYTES / 2 + 1);
        assertThat(tokens(analyzer, "a " + tooLong + " b")).containsExactly("a+1", "b+2", "end+0");
        assertThat(tokens(analyzer, tooLong + ' ' + tooLong)).containsExactly("end+2");
        // not given to the next filter either
        analyzer = LuceneTextAnalyzer.forIndex(
            chain("'filters':[{'name':'asciiFolding'},{'name':'truncate','args':{'prefixLength':'2'}}]"));
        assertThat(tokens(analyzer, tooLong)).containsExactly("end+1");
        analyzer = LuceneTextAnalyzer.forIndex(chain("'tokenizer':" + words));
        // the bytes count, not the characters
        assertThat(tokens(analyzer, Strings.repeat("\u00e9", TextAnalyzer.MAX_TOKEN_BYTES / 2 + 1)))
        .containsExactly("end+1");
    }

    @Test
    public void testStoppedVisit()
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");
        List<String> seen = new ArrayList<>();
        assertThat(analyze(analyzer, "a b c", (term, increment, length) -> seen.add(string(term)) && seen.size() < 2))
        .isEqualTo(0);
        assertThat(seen).containsExactly("a", "b");
        // the next text does not see what is left of it
        assertThat(tokens(analyzer, "d")).containsExactly("d+1", "end+0");
    }

    @Test
    public void testFailedVisit()
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");
        assertThatThrownBy(() -> analyze(analyzer, "a b", (term, increment, length) -> {
            throw new OperationStoppedException();
        })).isInstanceOf(OperationStoppedException.class);
        assertThat(tokens(analyzer, "d")).containsExactly("d+1", "end+0");
    }

    /** After a long text the thread starts again without the buffers. */
    @Test
    public void testLongTexts()
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("whitespace");
        String text = Strings.repeat("fox ", 50_000);
        for (int i = 0; i < 2; i++)
        {
            assertThat(tokens(analyzer, text)).hasSize(50_001);
            assertThat(tokens(analyzer, "a b")).containsExactly("a+1", "b+1", "end+0");
        }
    }

    @Test
    public void testSharedByThreads() throws Exception
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("english");
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try
        {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 0; i < 8; i++)
            {
                String word = "word" + i;
                tasks.add(() -> {
                    for (int repeat = 0; repeat < 500; repeat++)
                        assertThat(tokens(analyzer, word + " the " + word)).containsExactly(word + "+1", word + "+2",
                                                                                            "end+0");
                    return null;
                });
            }
            for (Future<Void> task : threads.invokeAll(tasks))
                task.get();
        }
        finally
        {
            threads.shutdown();
        }
    }

    /**
     * What a thread keeps after an analysis that ended anywhere changes no other text.
     */
    @Test
    public void testReuse()
    {
        Random random = new Random(0);
        for (String chain : chains())
        {
            LuceneTextAnalyzer reused = LuceneTextAnalyzer.forIndex(chain);
            for (int i = 0; i < 20; i++)
            {
                String text = randomText(random);
                int[] left = { random.nextInt(4) };
                analyze(reused, text, (term, increment, length) -> left[0]-- > 0);
                assertThat(tokens(reused, text)).as("%s on %s", chain, text)
                                                .isEqualTo(tokens(LuceneTextAnalyzer.forIndex(chain), text));
            }
        }
    }

    /** The parts and their buffers are dropped after a long text, and after an analysis that ends inside a part. */
    @Test
    public void testWhatAThreadKeeps()
    {
        LuceneTextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("whitespace");
        assertThat(analyzer.kept()).isNull();
        tokens(analyzer, "a b");
        Object kept = analyzer.kept();
        assertThat(kept).isNotNull();
        analyze(analyzer, "a b", (term, increment, length) -> false);
        assertThat(analyzer.kept()).isSameAs(kept);
        tokens(analyzer, Strings.repeat("fox ", 100_000));
        assertThat(analyzer.kept()).isNull();

        tokens(analyzer, "a b");
        assertThatThrownBy(() -> analyze(analyzer, "a b", (term, increment, length) -> {
            throw new OperationStoppedException();
        })).isInstanceOf(OperationStoppedException.class);
        assertThat(analyzer.kept()).isNull();
    }

    /** An analysis asks whether to go on also when it gives no token. */
    @Test
    public void testProgressWithoutTokens()
    {
        String text = Strings.repeat("fox ", 100_000);
        String longOnly = filter("{'name':'whitespace'}", "length", "'min':'10','max':'20'");
        String longGrams = chain("'tokenizer':{'name':'whitespace'},'filters':[" +
                                 "{'name':'length','args':{'min':'10','max':'20'}},{'name':'nGram','args':{" +
                                 "'minGramSize':'1','maxGramSize':'9'}}]");
        for (String chain : List.of(longOnly, longGrams, "whitespace", "cjk"))
        {
            for (int max : new int[]{ 1, 10, Integer.MAX_VALUE })
            {
                long[] seen = new long[2];
                LuceneTextAnalyzer.forIndex(chain).analyze(text, new TextAnalyzer.Visitor()
                {
                    @Override
                    public boolean token(Bytes term, int positionIncrement, int positionLength)
                    {
                        return true;
                    }

                    @Override
                    public boolean progress(int characters)
                    {
                        seen[1] += characters;
                        return ++seen[0] < max;
                    }
                });
                if (max < Integer.MAX_VALUE)
                    assertThat(seen[0]).as(chain).isEqualTo(max);
                else
                    assertThat(seen[1]).as(chain).isGreaterThan(text.length() - 10_000);
            }
        }
        // what a filter makes of a text counts too
        String grams = filter("{'name':'whitespace'}", "nGram", "'minGramSize':'1','maxGramSize':'256'");
        long[] characters = new long[1];
        LuceneTextAnalyzer.forIndex(grams).analyze(Strings.repeat("x", 255), new TextAnalyzer.Visitor()
        {
            @Override
            public boolean token(Bytes term, int positionIncrement, int positionLength)
            {
                return true;
            }

            @Override
            public boolean progress(int more)
            {
                characters[0] += more;
                return true;
            }
        });
        assertThat(characters[0]).isGreaterThan(1_000_000);
    }

    /** What a filter copies for a token counts, also when the token is short or left out. */
    @Test
    public void testProgressOfCopiedWords() throws Exception
    {
        String word = Strings.repeat("a-", 4_000);
        String tokenizer = "{'name':'whitespace','args':{'maxTokenLen':'8192'}}";
        String none = ",{'name':'length','args':{'min':'300','max':'400'}}";
        for (String filter : List.of("{'name':'nGram','args':{'minGramSize':'1','maxGramSize':'1'}}",
                                     "{'name':'wordDelimiterGraph'},{'name':'flattenGraph'}"))
        {
            for (String after : List.of("", none))
            {
                String chain = chain("'tokenizer':" + tokenizer + ",'filters':[" + filter + after + ']');
                assertThat(cost(LuceneTextAnalyzer.forIndex(chain), word)[1]).as(chain).isGreaterThan(4_000 * 500);
            }
        }
    }

    @Test
    public void testGraphs()
    {
        String joined = "'catenateAll':'1'";
        String graph = chain("'tokenizer':{'name':'whitespace'},'filters':[{'name':'wordDelimiterGraph','args':{" +
                             joined + "}}]");
        assertThat(tokens(LuceneTextAnalyzer.forQueries(graph), "wi-fi")).containsExactly("wifi+1x2", "wi+0", "fi+1",
                                                                                          "end+0");
        String shingles = filter("{'name':'whitespace'}", "shingle", "");
        assertThat(tokens(LuceneTextAnalyzer.forQueries(shingles), "a b"))
        .containsExactly("a+1", "a b+0", "b+1", "end+0");

        assertRefused(graph, "The filter wordDelimiterGraph of an index analyzer must be followed by the filter " +
                             "flattenGraph");
        assertRefused(WHITESPACE + ",\"filters\":[{\"name\":\"flattenGraph\"},{\"name\":\"wordDelimiterGraph\"}]}",
                      "The filter wordDelimiterGraph of an index analyzer");
        LuceneTextAnalyzer.forIndex(filter("{'name':'whitespace'}", "worddelimitergraph", joined)
                                    .replace("]}", ",{\"name\":\"flattengraph\"}]}"));
    }

    /** It puts the whole word at the place of one of its parts, so a text with the word alone would not match. */
    @Test
    public void testWordsWithTheirPartsInAQuery()
    {
        for (String name : List.of("preserveOriginal", "catenateWords", "catenateNumbers", "catenateAll"))
        {
            String chain = filter("{'name':'whitespace'}", "wordDelimiter", '\'' + name + "':'1'");
            assertThatThrownBy(() -> LuceneTextAnalyzer.forQueries(chain))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("The filter wordDelimiter of a query analyzer cannot have preserveOriginal")
            .hasMessageContaining("set query_analyzer to a chain without them");
            LuceneTextAnalyzer.forIndex(chain);
        }
        LuceneTextAnalyzer.forQueries(filter("{'name':'whitespace'}", "wordDelimiter", "'catenateAll':'0'"));
    }

    @Test
    public void testPartsThatAreNotSupported()
    {
        assertNotSupported("tokenizer", TokenizerFactory.availableTokenizers(), AnalyzerParts.tokenizers(),
                           name -> chain("'tokenizer':{'name':'" + name + "'}"));
        assertNotSupported("filter", TokenFilterFactory.availableTokenFilters(), AnalyzerParts.filters(),
                           name -> filter("{'name':'whitespace'}", name, ""));
        assertNotSupported("charFilter", CharFilterFactory.availableCharFilters(), AnalyzerParts.charFilters(),
                           name -> chain("'charFilters':[{'name':'" + name + "'}]"));
        assertRefused("Thai", "The analyzer 'Thai' is not one that a JSON index supports");
        assertRefused(filter("{'name':'whitespace'}", "synonym", ""),
                      "; a new index can use those that json_index.allowed_token_filters of the coordinator has");
    }

    /** What the settings of the node are compared with. */
    @Test
    public void testNamesOfADefinition()
    {
        assertThat(LuceneTextAnalyzer.names(" English ")).isEqualTo(Map.of(AnalyzerKind.ANALYZER, List.of("English")));
        assertThat(LuceneTextAnalyzer.names(chain("'tokenizer':{'name':'Standard'}," +
                                                  "'filters':[{'name':'porterstem'},{'name':'stop'}]," +
                                                  "'charFilters':[{'name':'cjkWidth'}]")))
        .isEqualTo(Map.of(AnalyzerKind.TOKENIZER, List.of("Standard"),
                          AnalyzerKind.TOKEN_FILTER, List.of("porterstem", "stop"),
                          AnalyzerKind.CHAR_FILTER, List.of("cjkWidth")));
        assertThat(LuceneTextAnalyzer.names(chain("'filters':[{'name':'lowercase'}]")))
        .containsEntry(AnalyzerKind.TOKENIZER, List.of("keyword"));

        assertThat(AnalyzerKind.names(" a,, B ,")).containsExactly("a", "B");
        assertThat(AnalyzerKind.names("a, B").contains("b")).isTrue();
        assertThat(AnalyzerKind.names("")).isEmpty();
        // every one that is supported makes an analyzer
        for (String name : AnalyzerKind.ANALYZER.supported())
            LuceneTextAnalyzer.forIndex(name);
        assertThat(AnalyzerKind.ANALYZER.supported()).contains("standard", "cjk").doesNotContain("thai");
    }

    private static void assertNotSupported(String kind, Set<String> available, Set<String> supported,
                                           Function<String, String> definition)
    {
        assertThat(available).containsAll(supported);
        for (String name : available)
        {
            if (!supported.contains(name))
                assertRefused(definition.apply(name),
                              "The " + kind + " '" + name + "' is not one that a JSON index supports: [");
        }
    }

    @Test
    public void testArgumentsThatAreNotSupported()
    {
        String whitespace = "{'name':'whitespace'}";
        assertRefused(filter(whitespace, "keywordMarker", "'pattern':'(a|b)*c'"),
                      "The filter 'keywordMarker' has arguments that a JSON index does not support: [pattern]; it " +
                      "supports [ignoreCase, protected]");
        assertRefused(filter(whitespace, "lowercase", "'luceneMatchVersion':'8.0.0'"), "[luceneMatchVersion]");
        assertRefused(filter(whitespace, "nGram", "'minGramSize':'8193','maxGramSize':'20000'"),
                      "The filter 'nGram' is not valid: The argument maxGramSize must be a number from 1 to 256, " +
                      "but is '20000'");
        assertRefused(filter(whitespace, "nGram", "'minGramSize':'5','maxGramSize':'4'"),
                      "minGramSize must be a number from 1 to 4");
        assertRefused(filter(whitespace, "shingle", "'maxShingleSize':'x'"), "from 2 to 16, but is 'x'");
        assertRefused(filter("{'name':'standard','args':{'maxTokenLength':'256'}}", "lowercase", ""),
                      "The tokenizer 'standard' is not valid: The argument maxTokenLength must be a number from 1 " +
                      "to 255");
        assertRefused(filter("{'name':'whitespace','args':{'maxTokenLen':'8193'}}", "lowercase", ""),
                      "from 1 to 8192");
        assertRefused(filter(whitespace, "length", "'min':'a','max':'5'"), "The arguments of 'length' are not valid");
        assertRefused(filter(whitespace, "length", "'min':'5','max':'2'"), "The arguments are not valid");
        assertRefused(filter(whitespace, "length", ""), "The arguments of 'length' are not valid");
        assertRefused(filter(whitespace, "snowballPorter", "'language':'x.Y'"),
                      "The arguments of 'snowballPorter' are not valid");
    }

    /** The parts that hold most for a character are not put after each other without a limit. */
    @Test
    public void testChainsThatAreTooLong()
    {
        String lowercase = "{'name':'lowercase'}";
        String filters = String.join(",", Collections.nCopies(16, lowercase));
        LuceneTextAnalyzer.forIndex(chain("'filters':[" + filters + ']'));
        assertRefused(chain("'filters':[" + filters + ',' + lowercase + ']'), "An analyzer can have 16 filters");
        assertRefused(chain("'filters':[" + filters + "],'charFilters':[{'name':'cjkWidth'}]"),
                      "An analyzer can have 16 filters and charFilters");
        String grams = "{'name':'nGram','args':{'minGramSize':'1','maxGramSize':'100'}}";
        assertRefused(chain("'filters':[" + grams + ",{'name':'removeDuplicates'}]"),
                      "The filter 'removeDuplicates' would hold too many tokens after the parts before it");
        assertRefused(chain("'tokenizer':{'name':'whitespace'},'filters':[" +
                            String.join(",", Collections.nCopies(6, grams)) + ']'),
                      "The filter 'nGram' would hold too many tokens");
    }

    /** An argument is never the name of a file, and nothing is read before a part is known to be supported. */
    @Test
    public void testNoFileIsRead() throws Exception
    {
        Path file = Files.createTempFile("words", ".txt");
        try
        {
            Files.write(file, List.of("fox"));
            String stop = filter("{'name':'whitespace'}", "stop", "'words':'" + file + '\'');
            assertThat(tokens(LuceneTextAnalyzer.forIndex(stop), "fox " + file)).containsExactly("fox+1", "end+1");
            String xml = "<!DOCTYPE x [<!ENTITY y SYSTEM \\\"file://" + file + "\\\">]><x>&y;</x>";
            assertRefused(filter("{'name':'whitespace'}", "hyphenationCompoundWord", "'hyphenator':'" + xml + '\''),
                          "The filter 'hyphenationCompoundWord' is not one that a JSON index supports");
        }
        finally
        {
            Files.delete(file);
        }
    }

    @Test
    public void testLocaleOfTheNode()
    {
        Locale before = Locale.getDefault();
        try
        {
            Locale.setDefault(new Locale("tr", "TR"));
            assertThat(tokens(LuceneTextAnalyzer.forIndex("simple"), "TITLE")).containsExactly("title+1", "end+0");
            assertThat(tokens(LuceneTextAnalyzer.forIndex("english"), "TITLE")).containsExactly("titl+1", "end+0");
            String chain = filter("{'name':'KEYWORD'}", "ITALIANLIGHTSTEM", "");
            assertThat(tokens(LuceneTextAnalyzer.forIndex(chain), "a")).containsExactly("a+1", "end+0");
        }
        finally
        {
            Locale.setDefault(before);
        }
    }

    /**
     * No text makes a part that is supported fail on a thread of a server, or takes a time that is not in proportion to
     * its length.
     */
    @Test
    public void testHostileTexts() throws Exception
    {
        List<String> texts = new ArrayList<>();
        for (String unit : List.of("ab", "a", "\u03a3", "\ud83e\udd8a", "a\u200d", "Z-", "<?", "1,", "' ", "\u4e2d",
                                   "xY1", "\ud800", "\udc00a", "\u0130", "\u0e2a\u0e27"))
            texts.add(Strings.repeat(unit, 32_000 / unit.length()));
        ServerThread.run(() -> {
            for (String chain : chains())
            {
                TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(chain);
                for (String text : texts)
                {
                    // less than a hundred nanoseconds for each character is what the slowest take
                    long[] cost = cost(analyzer, text);
                    // another process can disturb some of the measurements; most need only one
                    for (int tries = 1; tries < 20 && cost[0] > 100_000_000 + 100 * cost[1]; tries++)
                        cost = cost(analyzer, text);
                    assertThat(cost[0]).as("%s on %s", chain, text.substring(0, 2))
                                       .isLessThanOrEqualTo(100_000_000 + 100 * cost[1]);
                }
            }
        });
    }

    /** @return the nanoseconds of the processor that an analysis takes, and the characters that it counts */
    private static long[] cost(TextAnalyzer analyzer, String text)
    {
        long[] cost = new long[2];
        long start = THREADS.getCurrentThreadCpuTime();
        analyzer.analyze(text, new TextAnalyzer.Visitor()
        {
            @Override
            public boolean token(Bytes term, int positionIncrement, int positionLength)
            {
                return true;
            }

            @Override
            public boolean progress(int characters)
            {
                cost[1] += characters;
                return true;
            }
        });
        cost[0] = THREADS.getCurrentThreadCpuTime() - start;
        return cost;
    }

    /** A run of letters with an end that a stemmer looks for. */
    private static List<String> words(int length, List<String> units, List<String> ends)
    {
        List<String> words = new ArrayList<>();
        for (String unit : units)
        {
            for (String end : ends)
                words.add(Strings.repeat(unit, length).substring(0, length - end.length()) + end);
        }
        return words;
    }

    /**
     * A character of a word of 8,000 takes no longer than one of a word of 1,000: no part goes through a word again for
     * each of its characters.
     */
    @Test
    public void testTimeOfLongWords() throws Exception
    {
        List<String> units = List.of("a", "e", "i", "l", "s", "y", "ya", "es", "A1", "a-", "\u00e4", "\u0438", "\u0627",
                                     "\u0915", "\u4e2d");
        List<String> ends = List.of("", "e", "ing", "ational", "ement", "s", "ies", "mente", "\u0438\u0439");
        List<String> longWords = words(8_000, units, ends);
        List<String> words = words(1_000, units, ends);
        List<String> chains = new ArrayList<>();
        for (String name : AnalyzerParts.filters())
        {
            for (String args : FILTER_ARGS.getOrDefault(name, List.of("")))
                chains.add(filter("{'name':'keyword'}", name, args));
        }
        for (String language : SNOWBALL)
            chains.add(filter("{'name':'keyword'}", "snowballPorter", "'language':'" + language + '\''));
        ServerThread.run(() -> {
            for (String chain : chains)
            {
                TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(chain);
                for (int i = 0; i < words.size(); i++)
                {
                    double longest = Double.MAX_VALUE;
                    double shorter = 0;
                    // another process can disturb some of the measurements; most need only one
                    for (int tries = 0; tries < 20 && longest > Math.max(200, 4 * shorter); tries++)
                    {
                        longest = Math.min(longest, nanosForACharacter(analyzer, longWords.get(i)));
                        shorter = nanosForACharacter(analyzer, words.get(i));
                    }
                    assertThat(longest).as("%s on %s", chain, longWords.get(i).substring(7_990))
                                       .isLessThanOrEqualTo(Math.max(200, 4 * shorter));
                }
            }
        });
    }

    private static double nanosForACharacter(TextAnalyzer analyzer, String text)
    {
        long[] cost = cost(analyzer, text);
        return (double) cost[0] / cost[1];
    }

    /** With what a new index can have when no setting is changed. */
    @Test
    public void testLongWordsWithTheDefaultNames() throws Exception
    {
        JsonIndexOptions settings = new JsonIndexOptions();
        Set<String> analyzers = new TreeSet<>(AnalyzerKind.names(settings.allowed_analyzers));
        List<String> filters = new ArrayList<>(AnalyzerKind.names(settings.allowed_token_filters));
        assertThat(analyzers).contains("english");
        assertThat(filters).contains("porterstem");
        List<String> lists = new ArrayList<>();
        lists.add("");
        for (String filter : filters)
            lists.add("{'name':'" + filter + "'}");
        for (List<String> order : Collections2.orderedPermutations(filters))
            lists.add("{'name':'" + String.join("'},{'name':'", order) + "'}");
        for (String name : AnalyzerKind.names(settings.allowed_tokenizers))
        {
            for (String list : lists)
            {
                analyzers.add(chain("'tokenizer':{'name':'" + name + "'},'filters':[" + list + ']'));
                if (name.equals("whitespace"))
                    analyzers.add(chain("'tokenizer':{'name':'whitespace','args':{'maxTokenLen':'8192'}}," +
                                        "'filters':[" + list + ']'));
            }
        }
        List<String> units = new ArrayList<>();
        for (char letter = 'a'; letter <= 'z'; letter++)
            units.add(String.valueOf(letter));
        units.addAll(List.of("ya", "ay", "yb", "Y", "\u00e4", "\u0130", "\u4e2d", "\ud83e\udd8a", "y\u200d", "-",
                             "y1"));
        List<String> words = new ArrayList<>();
        for (int length : new int[]{ 255, 256, 8_001, 8_192 })
            words.addAll(words(length, units, List.of("", "e", "ing", "ational")));
        ServerThread.run(() -> {
            for (String definition : analyzers)
            {
                TextAnalyzer forIndex = LuceneTextAnalyzer.forIndex(definition);
                TextAnalyzer forQueries = LuceneTextAnalyzer.forQueries(definition);
                for (String word : words)
                    assertThat(tokens(forIndex, word)).as(definition).isEqualTo(tokens(forQueries, word));
            }
        });
    }

    /** Each filter that stems some word of 255 characters leaves the same one with a letter more. */
    @Test
    public void testLongWordsOfEachStemmer()
    {
        List<String> ends = List.of("ing", "ational", "s", "es", "ies", "mente", "en", "er", "ene", "a", "a\u0161",
                                    "\u0438\u0439", "\u0430\u0442\u0430", "\u0627\u062a", "\u0648\u0646",
                                    "\u0647\u0627", "\u0915\u094b", "\u0c32\u0c41", "\u09a6\u09c7\u09b0",
                                    "\u03bf\u03c2", "\u03b1", "\u06d5\u06a9\u0627\u0646", "kan",
                                    "nya", "acht", "anna", "\u0576\u0565\u0580", "\u0578\u0582\u0574",
                                    "\u0bc1\u0b95\u0bcd", "\u0b95\u0bb3\u0bcd", "\u05e2\u05e8", "\u05e2\u05df",
                                    "\u05d8");
        List<String> units = List.of("b", "ba", "\u0431", "\u03b2", "\u03b2\u03b1", "\u0628", "\u0915", "\u0995",
                                     "\u0c15", "\u0562\u0561", "\u0b95", "\u05d1\u05d0");
        List<String> words = words(255, units, ends);
        Set<String> chains = new TreeSet<>();
        for (String name : AnalyzerParts.filters())
        {
            boolean isStemmer = name.contains("Stem") || name.equals("snowballPorter");
            assertThat(AnalyzerParts.isStemmer(name)).as(name).isEqualTo(isStemmer);
            if (isStemmer)
                chains.add(filter("{'name':'keyword'}", name, ""));
        }
        for (String language : SNOWBALL)
            chains.add(filter("{'name':'keyword'}", "snowballPorter", "'language':'" + language + '\''));
        List<String> withoutStems = new ArrayList<>();
        for (String chain : chains)
        {
            TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(chain);
            int stemmed = 0;
            for (String word : words)
            {
                if (tokens(analyzer, word).equals(List.of(word + "+1", "end+0")))
                    continue;
                stemmed++;
                String longer = word.charAt(0) + word;
                assertThat(tokens(analyzer, longer)).as(chain).containsExactly(longer + "+1", "end+0");
            }
            if (stemmed == 0)
                withoutStems.add(chain);
        }
        // it stems no word of 50 characters or more
        assertThat(withoutStems).containsExactly(filter("{'name':'keyword'}", "kStem", ""));
    }

    /** A stemmer gets no word of more than 255 characters, and nothing else changes for the filters after it. */
    @Test
    public void testLongWordsAreNotStemmed()
    {
        String stem = Strings.repeat("a", 252);
        String longest = stem + "ing";
        String longer = 'a' + longest;
        for (String name : List.of("porterStem", "snowballPorter"))
        {
            String chain = filter("{'name':'keyword'}", name, "");
            for (TextAnalyzer analyzer : List.of(LuceneTextAnalyzer.forIndex(chain),
                                                 LuceneTextAnalyzer.forQueries(chain)))
            {
                assertThat(tokens(analyzer, longest)).as(name).containsExactly(stem + "+1", "end+0");
                assertThat(tokens(analyzer, longer)).as(name).containsExactly(longer + "+1", "end+0");
            }
        }
        // truncate leaves the words that are marked, those of keywordMarker only
        String chain = chain("'tokenizer':{'name':'whitespace','args':{'maxTokenLen':'8192'}},'filters':[" +
                             "{'name':'keywordMarker','args':{'protected':'running'}},{'name':'porterStem'}," +
                             "{'name':'truncate','args':{'prefixLength':'4'}}]");
        assertThat(tokens(LuceneTextAnalyzer.forIndex(chain), "jumping running " + longer + " walking"))
        .containsExactly("jump+1", "running+1", "aaaa+1", "walk+1", "end+0");
    }

    /** The filters that join tokens get them in the order of the text, whatever the parts before them give. */
    @Test
    public void testJoinedTokens() throws Exception
    {
        String delimiter = "{'name':'wordDelimiter','args':{'preserveOriginal':'1','catenateAll':'1'}}";
        String graph = delimiter.replace("wordDelimiter", "wordDelimiterGraph") + ",{'name':'flattenGraph'}";
        String common = "{'name':'commonGrams','args':{'words':'a\\\\,wi\\\\,fi\\\\,7'}}";
        String[] tokenizers = { "whitespace", "keyword", "nGram", "standard" };
        List<String> filters = List.of(delimiter, delimiter, graph, "{'name':'shingle'}", common,
                                       "{'name':'cjkBigram','args':{'outputUnigrams':'true'}}",
                                       "{'name':'keywordRepeat'}", "{'name':'lowercase'}",
                                       "{'name':'nGram','args':{'minGramSize':'1','maxGramSize':'2'}}");
        Random random = new Random(1);
        int[] made = new int[1];
        ServerThread.run(() -> {
            while (made[0] < 2_000)
            {
                List<String> names = new ArrayList<>();
                for (int j = 2 + random.nextInt(3); j > 0; j--)
                    names.add(filters.get(random.nextInt(filters.size())));
                String chain = chain("'tokenizer':{'name':'" + tokenizers[random.nextInt(tokenizers.length)] +
                                     "'},'filters':[" + String.join(",", names) + ']');
                TextAnalyzer analyzer;
                try
                {
                    analyzer = LuceneTextAnalyzer.forIndex(chain);
                }
                catch (InvalidRequestException e)
                {
                    assertThat(e).hasMessageContaining("would hold too many tokens");
                    continue;
                }
                made[0]++;
                for (String text : List.of("a-a-", "wi-Fi7", "Wi-Fi7 a-b 7wi", "a \u4e2d\u6587-a7 b"))
                    assertThat(tokens(analyzer, text)).as("%s on %s", chain, text).isNotEmpty();
            }
        });
    }

    /** What an analyzer takes beside the tokens that it gives. */
    @Test
    public void testBuffers()
    {
        String longest = Strings.repeat("a-", TextAnalyzer.MAX_TOKEN_BYTES / 2);
        List<String> texts = List.of(Strings.repeat("a", 200),
                                     longest,
                                     longest + ' ' + longest + ' ' + longest,
                                     Strings.repeat("a", 8_190) + "\u00e9 b",
                                     Strings.repeat("\ufb03", 8_000) + " \ufb03",
                                     Strings.repeat("\u4e2d", 20_000),
                                     Strings.repeat("ab ", 5_000),
                                     Strings.repeat("wi-Fi7 ", 5_000));
        for (String chain : chains())
            assertBuffers(chain, texts);
        // most is what the filter puts between the words, not the text
        String args = "'maxShingleSize':'4','tokenSeparator':'" + Strings.repeat("-", 8_000) + '\'';
        assertBuffers(filter("{'name':'whitespace','args':{'maxTokenLen':'1'}}", "shingle", args),
                      List.of("a b c d e f g h"));
    }

    private static void assertBuffers(String chain, List<String> texts)
    {
        LuceneTextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(chain);
        tokens(analyzer, "a");
        long before = ObjectSizes.measureDeep(analyzer.kept());
        for (String text : texts)
        {
            int bytes = text.getBytes(StandardCharsets.UTF_8).length;
            long bound = analyzer.bufferBytes(bytes);
            int[] count = new int[1];
            long[] most = new long[1];
            analyze(analyzer, text, (term, increment, length) -> {
                // the first, the second, the fourth and so on
                if ((count[0] & ++count[0]) == 0)
                    most[0] = Math.max(most[0], ObjectSizes.measureDeep(analyzer.kept()));
                return true;
            });
            assertThat(most[0] - before).as("%s on %d bytes of %s", chain, bytes, text.substring(0, 2))
                                        .isLessThanOrEqualTo(bound + 1_000);
        }
    }

    /**
     * The number and the bytes of the tokens are below the bound that an analyzer gives.
     */
    @Test
    public void testExpansion()
    {
        Random random = new Random(0);
        for (String chain : chains())
        {
            TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(chain);
            assertThat(analyzer.expansion()).as(chain).isBetween(2L, 100_000L);
            for (int i = 0; i < 200; i++)
            {
                String text = randomText(random);
                long[] taken = new long[2];
                analyze(analyzer, text, (term, increment, length) -> {
                    taken[0]++;
                    taken[1] += term.length();
                    return true;
                });
                // with the quotes of the string: an empty one can be a token
                long bound = analyzer.expansion() * (text.getBytes(StandardCharsets.UTF_8).length + 2);
                assertThat(taken[0]).as("%s on %s", chain, text).isLessThanOrEqualTo(bound);
                assertThat(taken[1]).as("%s on %s", chain, text).isLessThanOrEqualTo(bound);
            }
        }
    }

    private static String randomText(Random random)
    {
        String[] alphabets = { "a", "ab ", "ABx1- ", "\u0130I\u00df\u023a ", "\u4e2d\u6587\uff34\ud55c",
                               "a\u4e2d,.\ud83e\udd8a", "\u00c6\u0152\ufb03 ", "a\u0915\u093f \u0627" };
        int[] characters = alphabets[random.nextInt(alphabets.length)].codePoints().toArray();
        StringBuilder text = new StringBuilder();
        for (int i = random.nextInt(40); i > 0; i--)
            text.appendCodePoint(characters[random.nextInt(characters.length)]);
        return text.toString();
    }

    @Test
    public void testInvalidDefinitions()
    {
        for (String text : List.of("nothing", "\"standard\"", "[]", "{\"analyzer\":\"standard\"}",
                                   "{\"tokenizer\":\"standard\"}"))
            assertRefused(text, "Neither the name of an analyzer nor a JSON object with a tokenizer");
        // one of the two would be ignored
        assertRefused(WHITESPACE + "} {\"tokenizer\":{\"name\":\"keyword\"}}", "Neither the name of an analyzer nor");
        assertRefused(WHITESPACE + ",\"tokenizer\":{\"name\":\"keyword\"}}", "Duplicate field 'tokenizer'");
        assertRefused("", "Neither the name of an analyzer");
        for (String text : List.of("null", "{}", "{\"filters\":[]}"))
            assertRefused(text, "An analyzer needs a tokenizer, a filter or a charFilter");
        assertRefused("{\"tokenizer\":{}}", "A tokenizer needs a name");
        assertRefused("{\"filters\":[null]}", "A filter needs a name");
        assertRefused("{\"charFilters\":[{\"args\":{}}]}", "A charFilter needs a name");
        assertRefused(filter("{'name':'whitespace'}", "stop", "'words':null"),
                      "The argument words of the filter 'stop' is null");
        assertRefused("{\"tokenizer\":{\"name\":\"none\"}}",
                      "The tokenizer 'none' is not one that a JSON index supports");
    }
}
