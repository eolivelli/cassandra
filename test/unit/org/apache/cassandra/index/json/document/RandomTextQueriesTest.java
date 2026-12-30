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

package org.apache.cassandra.index.json.document;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.ServerThread;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TextAnalyzer;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextIndexes;
import org.apache.cassandra.index.json.query.TextQuery;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares the answers of random filters with {@code $match}, those of a Lucene shard and those of the matcher, with an
 * analysis of the documents written here: the words of the strings at the paths, in lower case.
 */
public class RandomTextQueriesTest
{
    private static final int SHARDS = 150;
    private static final int DOCUMENTS = 40;
    private static final int FILTERS = 40;
    private static final String[] NONCES = { "00".repeat(16), "11".repeat(16) };
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** The lists of paths of the indexes of a table, as declared. */
    private static final String[][] LISTS = { { "a" }, { "a, b" }, { "a, b", "c.*" }, { "*" }, { "$lexical" },
                                              { "a.b, a.c, c", "$lexical" }, { "b.*, c.*.a", "a&.b, a" },
                                              { "*.a, a, b" }, { "$lexical", "a, *.*" }, { "a.*.b, c", "b" } };
    private static final String[] NAMES = { "a", "b", "c", "a.b", "0", "$lexical" };
    private static final String[] WORDS = { "fox", "Fox", "dog", "THE", "the", "red", "x", "7", "42", "wood" };
    private static final String[] SEPARATORS = { " ", ", ", " - ", "  ", "/" };
    private static final String[] OTHER_VALUES = { "5", "true", "null", "1.5", "{\"$date\":5}",
                                                   "{\"$uuid\":\"6b70f1c4-3f0d-4a7c-9d2e-1c1f1c5f0a11\"}", "[]", "{}" };

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private int accepted;
    private int undecided;
    private int cut;

    @Test
    public void testMatchFindsTheWordsOfTheDocuments() throws Exception
    {
        ServerThread.run(() -> {
            for (int seed = 0; seed < SHARDS; seed++)
                checkShard(seed, new Random(seed));
        });
        assertThat(accepted).isGreaterThan(SHARDS * FILTERS);
        assertThat(undecided).isGreaterThan(SHARDS);
        assertThat(cut).isGreaterThan(SHARDS);
    }

    /**
     * With a stemmer, and words that are too long for it: the index, the queries and the matcher stem the same ones.
     */
    @Test
    public void testLongAndStemmedWords() throws Exception
    {
        String ys = "y".repeat(8_000);
        String longest = "a".repeat(252);
        Map<String, String> stems = Map.of("run", "run", "Running", "run", "RUNS", "run", "fox", "fox",
                                           ys + "e", ys + "e", ys + "es", ys + "es", ys + "ational", ys + "ational",
                                           longest, longest, longest + "ing", longest,
                                           longest + "aing", longest + "aing");
        List<String> words = List.copyOf(new TreeSet<>(stems.keySet()));
        String chain = "{\"tokenizer\":{\"name\":\"whitespace\",\"args\":{\"maxTokenLen\":\"8192\"}}," +
                       "\"filters\":[{\"name\":\"lowercase\"},{\"name\":\"porterstem\"}]}";
        TextIndex index = new TextIndex("ks.t.i", NONCES[0], patterns("a"), LuceneTextAnalyzer.forIndex(chain),
                                        LuceneTextAnalyzer.forQueries(chain));
        TextIndexes indexes = new TextIndexes(List.of(index));
        DocumentSettings settings = DocumentSettings.builder().idType(UTF8Type.instance).textIndexes(indexes).build();
        DedicatedPaths paths = DedicatedPaths.create(10, List.of());
        DocumentBuilder builder = new DocumentBuilder(settings, paths);
        Random random = new Random(0);
        ServerThread.run(() -> {
            try (ShardEngine engine = RandomQueriesTest.luceneShard(folder.getRoot().toPath().resolve("stems")))
            {
                List<String> documents = new ArrayList<>();
                List<Set<String>> stemsOfDocuments = new ArrayList<>();
                for (int i = 0; i < 60; i++)
                {
                    Set<String> chosen = chosen(random, words);
                    documents.add("{\"a\":\"" + String.join(" ", chosen) + "\"}");
                    stemsOfDocuments.add(stems(chosen, stems));
                    engine.apply(List.of(DocumentUpdate.replace(document(builder, i, documents.get(i), false))));
                }
                engine.refresh();
                try (ShardReader reader = engine.acquireReader())
                {
                    for (int i = 0; i < 100; i++)
                    {
                        Set<String> chosen = chosen(random, words);
                        String match = "{\"a\":{\"$match\":\"" + String.join(" ", chosen) + "\"}}";
                        boolean isNegated = random.nextInt(4) == 0;
                        IdConditions ids = parse(isNegated ? "{\"$not\":" + match + '}' : match, indexes);
                        QueryBuilder.PreparedQuery query = new QueryBuilder(settings).prepare(ids.expression().filter(),
                                                                                              ids);
                        Set<Bytes> found = RandomQueriesTest.search(reader, query.bind(paths));
                        JsonMatcher matcher = new JsonMatcher(ids);
                        for (int j = 0; j < documents.size(); j++)
                        {
                            boolean isAccepted = isNegated
                                                 != stemsOfDocuments.get(j).containsAll(stems(chosen, stems));
                            assertThat(found.contains(Bytes.wrap(key(j).getBytes(StandardCharsets.UTF_8))))
                            .as("filter %d, document %d", i, j).isEqualTo(isAccepted);
                            assertThat(matcher.matches(utf8(key(j)), utf8(documents.get(j)), () -> false))
                            .as("the matcher, filter %d, document %d", i, j).isEqualTo(isAccepted);
                        }
                    }
                }
            }
        });
    }

    private static Set<String> chosen(Random random, List<String> words)
    {
        Set<String> chosen = new TreeSet<>();
        for (int i = 1 + random.nextInt(3); i > 0; i--)
            chosen.add(words.get(random.nextInt(words.size())));
        return chosen;
    }

    private static Set<String> stems(Set<String> words, Map<String, String> stems)
    {
        Set<String> found = new TreeSet<>();
        for (String word : words)
            found.add(stems.get(word));
        return found;
    }

    /**
     * Two conditions with as many tokens as a text can have, all of them at one position, so that any one is enough.
     */
    @Test
    public void testManyTokensAtOnePosition() throws Exception
    {
        TextAnalyzer words = LuceneTextAnalyzer.forIndex("whitespace");
        TextAnalyzer grams = LuceneTextAnalyzer.forQueries(
        "{\"tokenizer\":{\"name\":\"whitespace\"},\"filters\":[{\"name\":\"nGram\"," +
        "\"args\":{\"minGramSize\":\"1\",\"maxGramSize\":\"256\"}}]}");
        TextIndexes indexes =
            new TextIndexes(List.of(new TextIndex("ks.t.i", NONCES[0], patterns("a, b"), words, grams)));
        DocumentSettings settings = DocumentSettings.builder().idType(UTF8Type.instance).textIndexes(indexes).build();
        DedicatedPaths paths = DedicatedPaths.create(10, List.of());
        DocumentBuilder builder = new DocumentBuilder(settings, paths);
        // 496 grams of 31 characters in one word, and 16 of 5 in the last ones
        String first = characters('\u0100', 31) + ' ' + characters('\u0200', 5) + " z";
        String second = characters('\u0300', 31) + ' ' + characters('\u0400', 5) + " z";
        List<String> documents =
            List.of("{\"a\":\"\u0110\u0111 \u0202 z\"}", "{\"b\":\"\u0110 \u0202 z\"}", "{\"a\":\"\u0110 z\"}",
                    "{\"b\":[\"z\",\"\u0400\",\"\u0305\"]}", "{\"b\":\"\u0110 \u0400 z\"}");
        String filter = "{\"$or\":[{\"a, b\":{\"$match\":\"" + first + "\"}},{\"b\":{\"$match\":\"" + second + "\"}}]}";
        try (ShardEngine engine = RandomQueriesTest.luceneShard(folder.getRoot().toPath().resolve("grams")))
        {
            for (int i = 0; i < documents.size(); i++)
                engine.apply(List.of(DocumentUpdate.replace(document(builder, i, documents.get(i), false))));
            engine.refresh();
            try (ShardReader reader = engine.acquireReader())
            {
                for (boolean isNegated : new boolean[]{ false, true })
                {
                    IdConditions ids = parse(isNegated ? "{\"$not\":" + filter + '}' : filter, indexes);
                    Filter.Group group = (Filter.Group) ids.expression().filter();
                    for (Filter member : group.members())
                    {
                        TextQuery text = ((Filter.Condition) member).text();
                        assertThat(text.words()).hasSize(3);
                        assertThat(text.words().get(0).size() + text.words().get(1).size() + 1)
                        .isEqualTo(TextQuery.MAX_TOKENS);
                    }
                    QueryBuilder.PreparedQuery query = new QueryBuilder(settings).prepare(group, ids);
                    Set<Bytes> expected = isNegated ? keys(2, 4) : keys(0, 1, 3);
                    assertThat(RandomQueriesTest.search(reader, query.bind(paths))).isEqualTo(expected);
                    JsonMatcher matcher = new JsonMatcher(ids);
                    for (int i = 0; i < documents.size(); i++)
                        assertThat(matcher.matches(utf8(key(i)), utf8(documents.get(i)), () -> false))
                        .isEqualTo(expected.contains(Bytes.wrap(key(i).getBytes(StandardCharsets.UTF_8))));
                }
            }
        }
    }

    private static String characters(char first, int count)
    {
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < count; i++)
            text.append((char) (first + i));
        return text.toString();
    }

    private static Set<Bytes> keys(int... numbers)
    {
        Set<Bytes> keys = new TreeSet<>();
        for (int number : numbers)
            keys.add(Bytes.wrap(key(number).getBytes(StandardCharsets.UTF_8)));
        return keys;
    }

    private static IdConditions parse(String filter, TextIndexes indexes) throws Exception
    {
        ByteBuffer encoded = ReplicaExpression.encode(NONCES[0], List.of(), utf8("{\"filter\":" + filter + '}'));
        QueryExpression expression = QueryExpressionParser.parseReplica(ReplicaExpression.decode(encoded), 100,
                                                                        IndexedPaths.EVERYTHING, indexes);
        return new IdConditions(expression, new IdType(UTF8Type.instance, 100));
    }

    private void checkShard(int seed, Random random) throws Exception
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");
        List<TextIndex> made = new ArrayList<>();
        String[] lists = LISTS[seed % LISTS.length];
        for (int i = 0; i < lists.length; i++)
            made.add(new TextIndex("ks.t.i", NONCES[i], patterns(lists[i]), analyzer, analyzer));
        TextIndexes indexes = new TextIndexes(made);
        // half of the shards leave tokens out of some documents
        int maxTokens = seed % 2 == 0 ? 1 + random.nextInt(4) : 10_000;
        // and a third leaves some documents without any field of their values
        int maxValues = seed % 3 == 0 ? 6 : 1_000;
        DocumentSettings settings = DocumentSettings.builder().idType(UTF8Type.instance).textIndexes(indexes)
                                                    .limits(DocumentLimits.builder().maxIndexedValues(5)
                                                                          .maxArrayLength(5)
                                                                          .maxParsedValues(maxValues).build())
                                                    .maxAnalyzedTokens(maxTokens).build();
        DedicatedPaths paths = DedicatedPaths.create(10, List.of());
        DocumentBuilder builder = new DocumentBuilder(settings, paths);
        List<String> documents = new ArrayList<>();
        try (ShardEngine engine = RandomQueriesTest.luceneShard(folder.getRoot().toPath().resolve("shard" + seed)))
        {
            for (int i = 0; i < DOCUMENTS; i++)
            {
                documents.add(document(random));
                DocumentDescription document = document(builder, i, documents.get(i), random.nextInt(20) == 0);
                if (DescriptionMatcher.has(document, Fields.CUTS))
                    cut++;
                engine.apply(List.of(DocumentUpdate.replace(document)));
            }
            engine.refresh();
            try (ShardReader reader = engine.acquireReader())
            {
                for (int i = 0; i < FILTERS; i++)
                    checkFilter("seed " + seed, filter(random, lists, 3), indexes, settings, paths, documents, reader);
            }
        }
    }

    private void checkFilter(String seed,
                             String filter,
                             TextIndexes indexes,
                             DocumentSettings settings,
                             DedicatedPaths paths,
                             List<String> documents,
                             ShardReader reader) throws Exception
    {
        IdConditions ids = parse(filter, indexes);
        QueryBuilder.PreparedQuery query = new QueryBuilder(settings).prepare(ids.expression().filter(), ids);
        Set<Bytes> found = RandomQueriesTest.search(reader, query.bind(paths));
        Set<Bytes> unsure = RandomQueriesTest.search(reader, query.bindUndecided(paths));
        JsonMatcher matcher = new JsonMatcher(ids);
        for (int i = 0; i < documents.size(); i++)
        {
            String description = seed + ": " + filter + " on " + documents.get(i);
            Bytes key = Bytes.wrap(key(i).getBytes(StandardCharsets.UTF_8));
            boolean isAccepted = accepts(MAPPER.readTree(filter), MAPPER.readTree(documents.get(i)));
            assertThat(matcher.matches(utf8(key(i)), utf8(documents.get(i)), () -> false))
            .as("the matcher, " + description).isEqualTo(isAccepted);
            if (unsure.contains(key))
            {
                undecided++;
                assertThat(found).as(description).contains(key);
            }
            else
            {
                assertThat(found.contains(key)).as(description).isEqualTo(isAccepted);
            }
            if (isAccepted)
                accepted++;
        }
    }

    private static DocumentDescription document(DocumentBuilder builder, int i, String json, boolean mustRecheck)
    {
        DocumentVersion version = DocumentVersion.of(1, Long.MAX_VALUE, 0, Long.MAX_VALUE, utf8(json));
        return builder.document(DocumentBuilder.key(utf8(key(i)), i), new DocumentStamp(version, 0, false), utf8(json),
                                mustRecheck);
    }

    private static List<PathPattern> patterns(String list)
    {
        List<PathPattern> patterns = new ArrayList<>();
        for (String path : PathPattern.split(list))
            patterns.add(PathPattern.parse(path));
        return patterns;
    }

    private static String key(int i)
    {
        return "k" + i;
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String document(Random random)
    {
        return object(random, 3, true);
    }

    private static String object(Random random, int depth, boolean isRoot)
    {
        StringBuilder json = new StringBuilder("{\"n\":").append(random.nextInt(3));
        Set<String> names = new TreeSet<>();
        for (int i = random.nextInt(4); i > 0; i--)
            names.add(NAMES[random.nextInt(isRoot ? NAMES.length : NAMES.length - 1)]);
        for (String name : names)
            json.append(",\"").append(name).append("\":").append(value(random, depth - 1));
        return json.append('}').toString();
    }

    private static String value(Random random, int depth)
    {
        int kind = random.nextInt(depth > 0 ? 8 : 5);
        if (kind < 4)
            return '"' + text(random, 5) + '"';
        if (kind == 4)
            return OTHER_VALUES[random.nextInt(OTHER_VALUES.length)];
        if (kind < 7)
            return object(random, depth, false);
        StringBuilder json = new StringBuilder("[");
        for (int i = random.nextInt(4); i >= 0; i--)
            json.append(value(random, depth - 1)).append(i > 0 ? "," : "");
        return json.append(']').toString();
    }

    private static String text(Random random, int maxWords)
    {
        StringBuilder text = new StringBuilder();
        for (int i = random.nextInt(maxWords + 1); i > 0; i--)
            text.append(WORDS[random.nextInt(WORDS.length)])
                .append(SEPARATORS[random.nextInt(SEPARATORS.length)]);
        return text.toString();
    }

    private static String filter(Random random, String[] lists, int depth)
    {
        int kind = random.nextInt(depth > 0 ? 7 : 4);
        if (kind == 3)
            return "{\"n\":" + random.nextInt(3) + '}';
        if (kind < 3)
        {
            String list = lists[random.nextInt(lists.length)];
            String[] entries = list.split(", ");
            // the whole list, in any order, or one entry of it
            String paths = entries[random.nextInt(entries.length)];
            if (random.nextBoolean())
                paths = entries.length == 2 ? entries[1] + ',' + entries[0] : list;
            return "{\"" + paths + "\":{\"$match\":\"" + text(random, 2) + "\"}}";
        }
        if (kind == 4)
            return "{\"$not\":" + filter(random, lists, depth - 1) + '}';
        StringBuilder json = new StringBuilder(kind == 5 ? "{\"$and\":[" : "{\"$or\":[");
        for (int i = 1 + random.nextInt(3); i >= 0; i--)
            json.append(filter(random, lists, depth - 1)).append(i > 0 ? "," : "");
        return json.append("]}").toString();
    }

    private static boolean accepts(JsonNode filter, JsonNode document)
    {
        Map.Entry<String, JsonNode> condition = filter.fields().next();
        JsonNode operand = condition.getValue();
        switch (condition.getKey())
        {
            case "n":
                return operand.equals(document.get("n"));
            case "$not":
                return !accepts(operand, document);
            case "$and":
                for (JsonNode member : operand)
                {
                    if (!accepts(member, document))
                        return false;
                }
                return true;
            case "$or":
                for (JsonNode member : operand)
                {
                    if (accepts(member, document))
                        return true;
                }
                return false;
            default:
                break;
        }
        Set<String> wanted = words(operand.get("$match").textValue());
        Set<String> words = new TreeSet<>();
        for (String path : condition.getKey().split(","))
            collect(document, path.trim().replace("&.", "/").split("\\."), 0, words);
        return !wanted.isEmpty() && words.containsAll(wanted);
    }

    private static Set<String> words(String text)
    {
        Set<String> words = new TreeSet<>();
        for (String word : text.toLowerCase(Locale.ROOT).split("[^a-z0-9]+"))
        {
            if (!word.isEmpty())
                words.add(word);
        }
        return words;
    }

    private static void collect(JsonNode value, String[] path, int depth, Collection<String> words)
    {
        if (depth == path.length)
        {
            for (JsonNode element : value.isArray() ? value : List.of(value))
            {
                if (element.isTextual())
                    words.addAll(words(element.textValue()));
            }
            return;
        }
        String name = path[depth].replace('/', '.');
        if (name.equals("*") && value.isArray())
        {
            for (JsonNode element : value)
                collect(element, path, depth + 1, words);
        }
        Iterator<Map.Entry<String, JsonNode>> members = value.fields();
        while (members.hasNext())
        {
            Map.Entry<String, JsonNode> member = members.next();
            if (name.equals("*") ? !member.getKey().startsWith("$") : name.equals(member.getKey()))
                collect(member.getValue(), path, depth + 1, words);
        }
    }
}
