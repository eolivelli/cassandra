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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.model.PathTree;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The conditions with {@code $match} and the sorts by score: the index and the paths they name, and the words they look
 * for.
 */
public class TextQueryTest
{
    private static final String LIST = "00".repeat(16);
    private static final String PATTERNS = "11".repeat(16);
    private static final String LEXICAL = "22".repeat(16);
    private static final String GRAPH = "{\"tokenizer\":{\"name\":\"whitespace\"},\"filters\":[{\"name\":" +
                                        "\"wordDelimiterGraph\",\"args\":{\"catenateAll\":\"1\"}}]}";
    private static final TextIndexes INDEXES =
        new TextIndexes(List.of(index(LIST, "english", "english", "title", "a&.b"),
                                index(PATTERNS, "whitespace", GRAPH, "comments.*.text"),
                                index(LEXICAL, "standard", "standard", "$lexical")));

    private static TextIndex index(String nonce, String analyzer, String queryAnalyzer, String... paths)
    {
        List<PathPattern> patterns = new ArrayList<>();
        for (String path : paths)
            patterns.add(PathPattern.parse(path));
        return new TextIndex("ks.t.i", nonce, patterns, LuceneTextAnalyzer.forIndex(analyzer),
                             LuceneTextAnalyzer.forQueries(queryAnalyzer));
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    /** As the coordinator and a replica read it. */
    private static List<QueryExpression> parse(String filter) throws InvalidExpressionException
    {
        return parseExpression("{\"filter\":" + filter + '}');
    }

    private static List<QueryExpression> parseExpression(String expression) throws InvalidExpressionException
    {
        ByteBuffer text = utf8(expression);
        ByteBuffer encoded = ReplicaExpression.encode(LEXICAL, List.of(), text);
        return List.of(QueryExpressionParser.parseStatement(text, 100, PathTree.EMPTY, IndexedPaths.EVERYTHING, INDEXES,
                                                            FilterLimits.builder().build()),
                       QueryExpressionParser.parseReplica(ReplicaExpression.decode(encoded), 100,
                                                          IndexedPaths.EVERYTHING, INDEXES));
    }

    private static void assertInvalid(String filter, String message)
    {
        assertThatThrownBy(() -> parse(filter)).as(filter).isInstanceOf(InvalidExpressionException.class)
                                               .hasMessage(message);
    }

    private static List<List<String>> words(TextQuery text)
    {
        List<List<String>> words = new ArrayList<>();
        for (Set<Bytes> word : text.words())
        {
            List<String> alternatives = new ArrayList<>();
            for (Bytes token : word)
                alternatives.add(new String(token.array(), StandardCharsets.UTF_8));
            words.add(alternatives);
        }
        return words;
    }

    private static void assertTarget(String paths, String nonce, int path) throws Exception
    {
        for (QueryExpression expression : parse("{\"" + paths + "\":{\"$match\":\"The Foxes, foxes run\"}}"))
        {
            Filter.Condition condition = (Filter.Condition) expression.filter();
            assertThat(condition.operator()).isEqualTo(Operator.MATCH);
            assertThat(condition.text().index().nonce()).isEqualTo(nonce);
            assertThat(condition.text().path()).isEqualTo(path);
            assertThat(expression.textIndexes()).containsExactly(nonce);
            assertThat(expression.usesId()).isFalse();
        }
    }

    @Test
    public void testTargets() throws Exception
    {
        assertTarget("title, a&.b", LIST, TextIndex.EVERY_PATH);
        assertTarget("a&.b,title", LIST, TextIndex.EVERY_PATH);
        assertTarget("title", LIST, 0);
        assertTarget(" a&.b ", LIST, 1);
        assertTarget("comments.*.text", PATTERNS, TextIndex.EVERY_PATH);
        assertTarget("$lexical", LEXICAL, TextIndex.EVERY_PATH);

        String written = "The paths must be written as a path index with an analyzer has them, all of them or one " +
                         "entry: ";
        // one path of a pattern, and a part of a list with something else
        assertInvalid("{\"comments.x.text\":{\"$match\":\"x\"}}",
                      written + "'comments.*.text', at path 'filter.comments&.x&.text.$match'");
        assertInvalid("{\"title, $lexical\":{\"$match\":\"x\"}}",
                      written + "'title, a&.b' and '$lexical', at path 'filter.title, $lexical.$match'");
        for (String other : List.of("a.b", "comments", "title.x"))
            assertInvalid("{\"" + other + "\":{\"$match\":\"x\"}}",
                          "No path index with an analyzer has this path, at path 'filter." + other.replace(".", "&.") +
                          ".$match'");
        assertInvalid("{\"title,title\":{\"$match\":\"x\"}}",
                      "The list of paths has a path twice, at path 'filter.title,title.$match'");
        assertInvalid("{\"title,\":{\"$match\":\"x\"}}",
                      "The list of paths has an empty entry, at path 'filter.title,.$match'");
    }

    @Test
    public void testWords() throws Exception
    {
        for (QueryExpression expression : parse("{\"title\":{\"$match\":\"The Foxes, foxes run\"}}"))
            assertThat(words(((Filter.Condition) expression.filter()).text()))
            .containsExactly(List.of("fox"), List.of("run"));
        for (QueryExpression expression : parse("{\"title\":{\"$match\":\"the\"}}"))
            assertThat(((Filter.Condition) expression.filter()).text().words()).isEmpty();
    }

    @Test
    public void testNegations() throws Exception
    {
        for (QueryExpression expression : parse("{\"$not\":{\"$or\":[{\"title\":{\"$match\":\"x\"}}," +
                                                "{\"$not\":{\"$lexical\":{\"$match\":\"y\"}}}]}}"))
        {
            Filter.Group group = (Filter.Group) expression.filter();
            assertThat(((Filter.Condition) group.members().get(0)).operator()).isEqualTo(Operator.NOT_MATCH);
            assertThat(((Filter.Condition) group.members().get(1)).operator()).isEqualTo(Operator.MATCH);
            assertThat(expression.textIndexes()).containsExactlyInAnyOrder(LIST, LEXICAL);
        }
    }

    @Test
    public void testOperands() throws Exception
    {
        for (String operand : List.of("5", "null", "[\"x\"]", "{}", "{\"$date\":5}"))
            assertInvalid("{\"title\":{\"$match\":" + operand + "}}",
                          "Not a string with the words to search, at path 'filter.title.$match'");
        for (String other : List.of("\"$match\":\"x\",\"$exists\":true", "\"$eq\":\"x\",\"$match\":\"x\""))
            assertInvalid("{\"title\":{" + other + "}}",
                          "Not accepted beside another operator: write an $and of two conditions, " +
                          "at path 'filter.title.$match'");
        for (String later : List.of("$phrase", "$word"))
            assertThatThrownBy(() -> parse("{\"title\":{\"" + later + "\":\"x\"}}"))
            .isInstanceOf(InvalidExpressionException.class);

        // a query analyzer that gives a graph refuses the texts that have one
        assertInvalid("{\"comments.*.text\":{\"$match\":\"a wi-fi\"}}",
                      "The query analyzer of the path index on 'comments.*.text' gives 'wifi' for several words of " +
                      "the text, which is not supported: set query_analyzer to a chain without the filter " +
                      "wordDelimiterGraph, at path 'filter.comments&.*&.text.$match'");
        parse("{\"comments.*.text\":{\"$match\":\"a wifi\"}}");
    }

    /** A text of which no word is left still ends, and one on which the analyzer fails is refused. */
    @Test
    public void testTextsThatCannotBeAnalyzed() throws Exception
    {
        String grams = "{\"tokenizer\":{\"name\":\"whitespace\"},\"filters\":[{\"name\":\"nGram\",\"args\":" +
                       "{\"minGramSize\":\"1\",\"maxGramSize\":\"200\"}},{\"name\":\"length\",\"args\":" +
                       "{\"min\":\"300\",\"max\":\"400\"}}]}";
        TextIndexes withGrams = new TextIndexes(List.of(index(LIST, "standard", grams, "a")));
        assertInvalid(withGrams, "x".repeat(60_000), "Text that is too long to analyze, at path 'filter.a.$match'");
        TextIndex failing = new TextIndex("ks.t.i", LIST, List.of(PathPattern.parse("a")), new FailingAnalyzer(),
                                          new FailingAnalyzer());
        TextIndexes indexes = new TextIndexes(List.of(failing));
        assertInvalid(indexes, FailingAnalyzer.ENDLESS, "Text that is too long to analyze, at path 'filter.a.$match'");
        assertInvalid(indexes, FailingAnalyzer.BAD,
                      "The query analyzer of the path index on 'a' fails on the text, at path 'filter.a.$match'");
    }

    private static void assertInvalidSort(String sort, String message)
    {
        assertThatThrownBy(() -> parseExpression("{\"sort\":" + sort + '}'))
        .as(sort).isInstanceOf(InvalidExpressionException.class).hasMessage(message);
    }

    /** The words of a sort by score are those of the text, a repeated one with its number. */
    @Test
    public void testSortByScore() throws Exception
    {
        for (String sort : List.of("{\"title, a&.b\":\"The Foxes run, foxes\"}",
                                   "[{\"a&.b,title\":\"The Foxes run, foxes\"}]"))
        {
            for (QueryExpression expression : parseExpression("{\"sort\":" + sort + '}'))
            {
                TextQuery text = expression.sort().keys.get(0).text;
                assertThat(text.index().nonce()).isEqualTo(LIST);
                assertThat(words(text)).containsExactly(List.of("fox"), List.of("run"));
                assertThat(text.occurrences()).containsExactly(2, 1);
                assertThat(expression.textIndexes()).containsExactly(LIST);
            }
        }
        for (QueryExpression expression : parseExpression("{\"sort\":{\"$lexical\":\"x\"}}"))
            assertThat(expression.sort().keys.get(0).text.index().nonce()).isEqualTo(LEXICAL);

        assertInvalidSort("{\"title\":\"x\"}",
                          "The score is that of a whole path index, 'title, a&.b', not of one of its paths, " +
                          "at path 'sort.title'");
        assertInvalidSort("{\"other\":\"x\"}",
                          "No path index with an analyzer has this path, at path 'sort.other'");
        for (String sort : List.of("{\"$lexical\":\"x\",\"other\":1}", "[{\"$lexical\":\"x\"},{\"other\":-1}]"))
            assertThatThrownBy(() -> parseExpression("{\"sort\":" + sort + '}'))
            .hasMessageContaining("A sort by the score of a text has no other key, at path 'sort.")
            .hasMessageEndingWith("other'");
        assertInvalidSort("{\"other\":1,\"$lexical\":\"x\"}",
                          "A sort by the score of a text has no other key, at path 'sort.$lexical'");
        for (String page : List.of("skip\":0", "after\":[0.5,\"k\"]"))
            assertThatThrownBy(() -> parseExpression("{\"sort\":{\"$lexical\":\"x\"},\"" + page + '}'))
            .hasMessage("Not accepted with a sort by the score of a text, which has one page, at path '" +
                        page.substring(0, page.indexOf('"')) + '\'');
        assertThatThrownBy(() -> parseExpression("{\"sort\":{\"$search\":{\"query\":\"x\",\"path\":\"$lexical\"}}}"))
        .isInstanceOf(InvalidExpressionException.class);
    }

    private static QueryExpression parseSort(int words, int maxWords) throws InvalidExpressionException
    {
        ByteBuffer text = utf8("{\"sort\":{\"$lexical\":\"" + "x ".repeat(words) + "\"}}");
        FilterLimits limits = FilterLimits.builder().maxSortWords(maxWords).build();
        return QueryExpressionParser.parseStatement(text, 100, PathTree.EMPTY, IndexedPaths.EVERYTHING, INDEXES,
                                                    limits);
    }

    private static QueryExpression parseReplicaSort(int words) throws InvalidExpressionException
    {
        ByteBuffer text = utf8("{\"sort\":{\"$lexical\":\"" + "x ".repeat(words) + "\"}}");
        ByteBuffer encoded = ReplicaExpression.encode(LEXICAL, List.of(), text);
        return QueryExpressionParser.parseReplica(ReplicaExpression.decode(encoded), 100, IndexedPaths.EVERYTHING,
                                                  INDEXES);
    }

    /** The coordinator applies its setting, with repeated words, and a replica the largest value of the setting. */
    @Test
    public void testMaxWordsOfASort() throws Exception
    {
        for (int max : new int[]{ 1, 64, 512 })
        {
            assertThat(parseSort(max, max).sort().keys.get(0).text.occurrences()).containsExactly(max);
            assertThatThrownBy(() -> parseSort(max + 1, max))
            .isInstanceOf(InvalidExpressionException.class)
            .hasMessage("Text of more than " + max + " tokens, the limit json_index.search_max_sort_words, " +
                        "at path 'sort.$lexical'");
        }
        assertThat(parseReplicaSort(512).sort().keys.get(0).text.occurrences()).containsExactly(512);
        assertThatThrownBy(() -> parseReplicaSort(513)).isInstanceOf(InvalidExpressionException.class);
        for (int max : new int[]{ 0, 513 })
            assertThatThrownBy(() -> parseSort(1, max)).isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertInvalid(TextIndexes indexes, String text, String message)
    {
        ByteBuffer expression = utf8("{\"filter\":{\"a\":{\"$match\":\"" + text + "\"}}}");
        assertThatThrownBy(() -> QueryExpressionParser.parseStatement(expression, 100, PathTree.EMPTY,
                                                                      IndexedPaths.EVERYTHING, indexes,
                                                                      FilterLimits.builder().build()))
        .isInstanceOf(InvalidExpressionException.class).hasMessage(message);
    }

    @Test
    public void testMaxTokens() throws Exception
    {
        StringBuilder text = new StringBuilder("0");
        for (int i = 1; i < TextQuery.MAX_TOKENS; i++)
            text.append(' ').append(i);
        for (QueryExpression expression : parse("{\"$lexical\":{\"$match\":\"" + text + "\"}}"))
            assertThat(((Filter.Condition) expression.filter()).text().words()).hasSize(TextQuery.MAX_TOKENS);
        // also with a word that is there already
        assertInvalid("{\"$lexical\":{\"$match\":\"" + text + " 0\"}}",
                      "Text of more than 512 tokens, at path 'filter.$lexical.$match'");
    }
}
