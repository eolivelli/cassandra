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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.analyzer.filter.BuiltInAnalyzers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class LuceneTextAnalyzerTest
{
    private static final String WHITESPACE = "{\"tokenizer\":{\"name\":\"whitespace\"}";

    private static List<String> tokens(TextAnalyzer analyzer, String text)
    {
        List<String> tokens = new ArrayList<>();
        int end = analyzer.analyze(text, (term, increment, length) -> {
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
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(
        "{\"tokenizer\":{\"name\":\"pattern\",\"args\":{\"pattern\":\" \"}}}");
        String longest = Strings.repeat("x", TextAnalyzer.MAX_TOKEN_BYTES);
        assertThat(tokens(analyzer, longest)).containsExactly(longest + "+1", "end+0");
        assertThat(tokens(analyzer, "a " + longest + "y b")).containsExactly("a+1", "b+2", "end+0");
        assertThat(tokens(analyzer, longest + "y " + longest + "y")).containsExactly("end+2");
        // the bytes count, not the characters
        assertThat(tokens(analyzer, Strings.repeat("\u00e9", TextAnalyzer.MAX_TOKEN_BYTES / 2 + 1)))
        .containsExactly("end+1");
    }

    @Test
    public void testStoppedVisit()
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");
        List<String> seen = new ArrayList<>();
        assertThat(analyzer.analyze("a b c", (term, increment, length) -> seen.add(string(term)) && seen.size() < 2))
        .isEqualTo(0);
        assertThat(seen).containsExactly("a", "b");
        // the next text does not see what is left of it
        assertThat(tokens(analyzer, "d")).containsExactly("d+1", "end+0");
    }

    @Test
    public void testFailedVisit()
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");
        assertThatThrownBy(() -> analyzer.analyze("a b", (term, increment, length) -> {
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

    @Test
    public void testGraphs()
    {
        String synonyms = "{\"name\":\"%s\",\"args\":{\"synonyms\":\"usa\\\\, united states\"}}";
        for (String name : List.of("synonymGraph", "synonym", "SYNONYMGRAPH"))
        {
            String chain = WHITESPACE + ",\"filters\":[" + String.format(synonyms, name) + "]}";
            assertThat(tokens(LuceneTextAnalyzer.forQueries(chain), "united states")).as(name)
            .anyMatch(token -> token.startsWith("usa+") && token.endsWith("x2"));
        }
        String shingles = WHITESPACE + ",\"filters\":[{\"name\":\"shingle\"}]}";
        assertThat(tokens(LuceneTextAnalyzer.forQueries(shingles), "a b"))
        .containsExactly("a+1", "a b+0", "b+1", "end+0");

        String graph = WHITESPACE + ",\"filters\":[" + String.format(synonyms, "synonymGraph");
        assertRefused(graph + "]}", "The filter synonymGraph of an index analyzer must be followed by the filter " +
                                    "flattenGraph");
        assertRefused(WHITESPACE + ",\"filters\":[{\"name\":\"flattenGraph\"},{\"name\":\"wordDelimiterGraph\"}]}",
                      "The filter wordDelimiterGraph of an index analyzer");
        LuceneTextAnalyzer.forIndex(graph + ",{\"name\":\"flattengraph\"}]}");
        LuceneTextAnalyzer.forIndex(WHITESPACE + ",\"filters\":[" + String.format(synonyms, "synonym") + "]}");
    }

    /**
     * The number and the bytes of the tokens are below the bound that an analyzer gives.
     */
    @Test
    public void testExpansion()
    {
        String filter = WHITESPACE + ",\"filters\":[{\"name\":\"%s\"%s}]}";
        List<String> chains = new ArrayList<>();
        for (BuiltInAnalyzers analyzer : BuiltInAnalyzers.values())
            chains.add(analyzer.name());
        chains.add("{\"tokenizer\":{\"name\":\"ngram\"}}");
        chains.add("{\"tokenizer\":{\"name\":\"ngram\",\"args\":{\"minGramSize\":\"1\",\"maxGramSize\":\"1\"}}}");
        chains.add("{\"tokenizer\":{\"name\":\"ngram\",\"args\":{\"minGramSize\":\"1\",\"maxGramSize\":\"9\"}}}");
        chains.add("{\"tokenizer\":{\"name\":\"edgengram\",\"args\":{\"minGramSize\":\"1\",\"maxGramSize\":\"9\"}}}");
        chains.add("{\"tokenizer\":{\"name\":\"keyword\"}}");
        chains.add("{\"tokenizer\":{\"name\":\"pattern\",\"args\":{\"pattern\":\"[,;]\"}}}");
        chains.add(String.format(filter, "ngram", ",\"args\":{\"minGramSize\":\"1\",\"maxGramSize\":\"9\"}"));
        chains.add(String.format(filter, "ngram", ",\"args\":{\"minGramSize\":\"3\",\"maxGramSize\":\"3\"," +
                                                  "\"preserveOriginal\":\"true\"}"));
        chains.add(String.format(filter, "edgengram", ",\"args\":{\"minGramSize\":\"1\",\"maxGramSize\":\"9\"}"));
        chains.add(String.format(filter, "shingle", ""));
        chains.add(String.format(filter, "shingle", ",\"args\":{\"maxShingleSize\":\"5\"}"));
        chains.add(String.format(filter, "asciifolding", ",\"args\":{\"preserveOriginal\":\"true\"}"));
        chains.add(String.format(filter, "cjkbigram", ",\"args\":{\"outputUnigrams\":\"true\"}"));
        chains.add(String.format(filter, "keywordrepeat", ""));
        chains.add(String.format(filter, "worddelimiter", ",\"args\":{\"catenateAll\":\"1\",\"catenateWords\":\"1\"," +
                                                          "\"catenateNumbers\":\"1\",\"preserveOriginal\":\"1\"}"));
        chains.add(String.format(filter, "synonym", ",\"args\":{\"synonyms\":\"a\\\\,bb\\\\,ccc,x=>yyyy\"}"));

        Random random = new Random(0);
        for (String chain : chains)
        {
            TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(chain);
            assertThat(analyzer.expansion()).as(chain).isBetween(1L, 1_000L);
            for (int i = 0; i < 200; i++)
            {
                String text = randomText(random);
                long[] taken = new long[2];
                analyzer.analyze(text, (term, increment, length) -> {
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

        // nothing tells how much text a pattern adds
        String replace = String.format(filter, "patternreplace",
                                       ",\"args\":{\"pattern\":\"a\",\"replacement\":\"bbbbbbbb\"}");
        assertThat(LuceneTextAnalyzer.forIndex(replace).expansion()).isEqualTo(Long.MAX_VALUE);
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
        assertRefused("nothing", "Invalid analyzer config");
        assertRefused("null", "Invalid analyzer");
        assertRefused("{}", "requires at least a tokenizer, a filter, or a charFilter");
        assertRefused("{\"tokenizer\":{}}", "Invalid analyzer");
        assertRefused("{\"tokenizer\":{\"name\":\"none\"}}", "Unknown tokenizer 'none'");
        assertRefused("{\"analyzer\":\"standard\"}", "Invalid field name 'analyzer'");
        assertRefused(WHITESPACE + ",\"filters\":[{\"name\":\"none\"}]}", "Unknown filter 'none'");
    }
}
