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
package org.apache.cassandra.index.json.read;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUPERUSER_SETUP_DELAY_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Filters with {@code $match} and sorts by score on a cluster, from the build of the index of a table with rows on.
 */
public class JsonTextSearchTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    private static final int ROWS = 240;
    /** The node whose settings do not allow the analyzer of the indexes. */
    private static final int NARROW = 3;
    private static final String[] COLORS = { "Red", "GREEN", "blue" };
    private static final String[] THINGS = { "shoes", "hats", "shirts", "boots" };

    /** What the rows have, by key. */
    private final Map<Integer, Item> items = new TreeMap<>();

    private static final class Item
    {
        private final Set<String> title;
        private final Set<String> comments;
        private final int price;

        private Item(Set<String> title, Set<String> comments, int price)
        {
            this.title = title;
            this.comments = comments;
            this.price = price;
        }
    }

    private static Map<String, Object> settings(int node)
    {
        return node == NARROW ? Map.of("allow_create", true, "allowed_analyzers", "keyword")
                              : Map.of("allow_create", true);
    }

    private void write(Cluster cluster, int key, int seed)
    {
        String color = COLORS[seed % COLORS.length];
        String thing = THINGS[seed % THINGS.length];
        int price = seed % 10;
        // one in five has no comment
        String comments = seed % 5 == 0 ? "[]"
                                        : "[{\"text\": \"Nice " + thing + "\", \"by\": \"hats\"}, {\"text\": 5}]";
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", QUORUM, key,
                                       "{\"title\": \"" + color + ' ' + thing + "\", \"comments\": " + comments +
                                       ", \"$lexical\": \"" + color + "\", \"price\": " + price + '}');
        items.put(key, new Item(Set.of(color.toLowerCase(), thing), seed % 5 == 0 ? Set.of() : Set.of("nice", thing),
                                price));
    }

    private static void awaitQueryable(Cluster cluster, String... indexes)
    {
        for (IInvokableInstance node : cluster)
        {
            for (String index : indexes)
                Awaitility.await().atMost(3, TimeUnit.MINUTES)
                          .until(() -> node.callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("docs")
                                                                         .indexManager.isIndexQueryable(index)));
        }
    }

    private static Object[][] find(Cluster cluster, int coordinator, String select, String filter, String rest)
    {
        String query = "SELECT " + select + " FROM " + TABLE + " WHERE expr(docs_index, '{\"filter\": " + filter + rest;
        return cluster.coordinator(coordinator).execute(query, QUORUM);
    }

    /**
     * Asks every coordinator for the rows, their number and their order by price.
     */
    private void assertFound(Cluster cluster, String filter, Predicate<Item> accepts)
    {
        Set<Integer> expected = new TreeSet<>();
        items.forEach((key, item) -> {
            if (accepts.test(item))
                expected.add(key);
        });
        assertThat(expected).as(filter).isNotEmpty().hasSizeLessThan(items.size());
        List<Integer> prices = expected.stream().map(key -> items.get(key).price).sorted(Comparator.reverseOrder())
                                       .limit(7).collect(Collectors.toList());
        for (int coordinator = 1; coordinator <= cluster.size(); coordinator++)
        {
            Set<Integer> found = new TreeSet<>();
            for (Object[] row : find(cluster, coordinator, "k", filter, "}')"))
                assertThat(found.add((Integer) row[0])).isTrue();
            assertThat(found).as(filter).isEqualTo(expected);
            assertThat(find(cluster, coordinator, "json_index_count(doc)", filter, "}')")[0][0])
            .as(filter).isEqualTo((long) expected.size());
            Object[][] sorted = find(cluster, coordinator, "k", filter, ", \"sort\": {\"price\": -1}}') LIMIT 7");
            assertThat(sorted).as(filter).hasDimensions(prices.size(), 1);
            for (int i = 0; i < sorted.length; i++)
            {
                assertThat(expected).as(filter).contains((Integer) sorted[i][0]);
                assertThat(items.get(sorted[i][0]).price).as(filter).isEqualTo(prices.get(i));
            }
        }
    }

    /**
     * Asks these coordinators for the rows with any of the words, by score.
     */
    private void assertRanked(Cluster cluster, String filter, String text, Predicate<Item> accepts, int... coordinators)
    {
        Set<Integer> expected = new TreeSet<>();
        items.forEach((key, item) -> {
            Set<String> words = new TreeSet<>(item.title);
            words.addAll(item.comments);
            if (accepts.test(item) && !Collections.disjoint(words, Set.of(text.split(" "))))
                expected.add(key);
        });
        String sort = ", \"sort\": {\"title, comments.*.text\": \"" + text + "\"}}') LIMIT ";
        for (int coordinator : coordinators)
        {
            Object[][] rows = find(cluster, coordinator, "k, json_index_score(doc)", filter, sort + 1000);
            List<Integer> found = new ArrayList<>();
            for (Object[] row : rows)
            {
                assertThat((Float) row[1]).as(text).isPositive();
                if (!found.isEmpty())
                    assertThat((Float) row[1]).as(text).isLessThanOrEqualTo((Float) rows[found.size() - 1][1]);
                found.add((Integer) row[0]);
            }
            assertThat(found).as(text).containsExactlyInAnyOrderElementsOf(expected);
            Object[][] first = find(cluster, coordinator, "k", filter, sort + 5);
            assertThat(first).as(text).hasDimensions(Math.min(5, found.size()), 1);
            for (Object[] row : first)
                assertThat(expected).as(text).contains((Integer) row[0]);
        }
    }

    private void assertRanked(Cluster cluster, int... coordinators)
    {
        assertRanked(cluster, "{}", "red", item -> true, coordinators);
        assertRanked(cluster, "{}", "nice hats blue", item -> true, coordinators);
        assertRanked(cluster, "{\"price\": {\"$gte\": 5}}", "shoes green", item -> item.price >= 5, coordinators);
        assertRanked(cluster, "{\"$lexical\": {\"$match\": \"blue\"}}", "hats shoes",
                     item -> item.title.contains("blue"), coordinators);
        for (int coordinator : coordinators)
            assertThatThrownBy(() -> find(cluster, coordinator, "json_index_score(doc)", "{}",
                                          ", \"sort\": {\"price\": 1}}') LIMIT 5"))
            .hasMessageContaining("json_index_score needs an expression of an index");
    }

    /**
     * Two nodes have documents that the others lack, so the replicas of a row give it different scores. The answer is
     * in the order of the scores that it has, also when it is made of the entries of two replicas of each row.
     */
    private void assertRankedWithOtherStatistics(Cluster cluster)
    {
        for (int node = 1; node <= 2; node++)
        {
            for (int key = 1000; key < 1000 + 100 * node; key++)
                cluster.get(node).executeInternal("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", key,
                                                  "{\"title\": \"a long text without a word of any of the queries\"}");
        }
        String sort = ", \"sort\": {\"title, comments.*.text\": \"nice hats blue\"}}') LIMIT 1000";
        for (boolean searchesQuorum : new boolean[]{ false, true })
        {
            cluster.forEach(node -> node.runOnInstance(
                () -> DatabaseDescriptor.getRawConfig().json_index.sort_searches_quorum = searchesQuorum));
            if (!searchesQuorum)
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> scoresOfOneRow(cluster, sort).size() > 1);
            assertRanked(cluster, 1, 2, 3);
        }
    }

    /**
     * @return those that the coordinators give, each of which searches its own index first
     */
    private Set<Float> scoresOfOneRow(Cluster cluster, String sort)
    {
        Integer key = null;
        Set<Float> scores = new TreeSet<>();
        for (int coordinator = 1; coordinator <= cluster.size(); coordinator++)
        {
            for (Object[] row : find(cluster, coordinator, "k, json_index_score(doc)", "{}", sort))
            {
                key = key == null ? (Integer) row[0] : key;
                if (key.equals(row[0]))
                    scores.add((Float) row[1]);
            }
        }
        return scores;
    }

    private void assertEveryFilter(Cluster cluster)
    {
        assertRanked(cluster, 1, 2, 3);
        String red = "{\"title\": {\"$match\": \"red\"}}";
        String hats = "{\"title, comments.*.text\": {\"$match\": \"HATS\"}}";
        assertFound(cluster, red, item -> item.title.contains("red"));
        assertFound(cluster, "{\"title\": {\"$match\": \"shoes Red\"}}",
                    item -> item.title.containsAll(Set.of("red", "shoes")));
        assertFound(cluster, hats, item -> item.title.contains("hats") || item.comments.contains("hats"));
        assertFound(cluster, "{\"comments.*.text\": {\"$match\": \"nice hats\"}}",
                    item -> item.comments.contains("hats"));
        // words of two paths
        assertFound(cluster, "{\"title, comments.*.text\": {\"$match\": \"nice blue\"}}",
                    item -> item.title.contains("blue") && !item.comments.isEmpty());
        assertFound(cluster, "{\"$lexical\": {\"$match\": \"green\"}}", item -> item.title.contains("green"));
        assertFound(cluster, "{\"$and\": [" + red + ", {\"price\": {\"$gte\": 5}}]}",
                    item -> item.title.contains("red") && item.price >= 5);
        assertFound(cluster, "{\"$or\": [" + red + ", {\"price\": 3}, {\"$lexical\": {\"$match\": \"blue\"}}]}",
                    item -> !item.title.contains("green") || item.price == 3);
        assertFound(cluster, "{\"$not\": " + hats + '}',
                    item -> !item.title.contains("hats") && !item.comments.contains("hats"));
        assertFound(cluster, "{\"$and\": [{\"$not\": " + red + "}, " + hats + ", {\"price\": {\"$ne\": 1}}]}",
                    item -> !item.title.contains("red") && item.title.contains("hats") && item.price != 1);
    }

    private void awaitEveryFilter(Cluster cluster)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertEveryFilter(cluster));
    }

    @Test
    public void testMatch() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SUPERUSER_SETUP_DELAY_MS, 0);
             Cluster cluster =
                 init(Cluster.build(3)
                             .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                         .set("storage_compatibility_mode", "NONE")
                                                         .set("json_index", settings(config.num())))
                             .start()))
        {
            cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
            for (int key = 0; key < ROWS; key++)
            {
                write(cluster, key, key);
                if (key == ROWS / 2)
                    cluster.forEach(node -> node.flush(KEYSPACE));
            }
            String create = "CREATE CUSTOM INDEX %s ON " + TABLE + " (doc) USING 'JsonIndex' WITH OPTIONS = {%s}";
            cluster.schemaChange(String.format(create, "docs_index", "'sort_paths': 'price'"));
            awaitQueryable(cluster, "docs_index");
            assertThatThrownBy(() -> cluster.coordinator(NARROW)
                                            .execute(String.format(create, "lexical", "'path': '$lexical', " +
                                                                                      "'index_analyzer': 'standard'"),
                                                     QUORUM))
            .hasMessageContaining("The analyzer 'standard' of the option index_analyzer is not allowed: " +
                                  "json_index.allowed_analyzers on the coordinator");
            // the coordinator decides: that node builds the indexes too, and opens them when it restarts
            cluster.schemaChange(String.format(create, "words", "'path': 'title, comments.*.text', " +
                                                                "'index_analyzer': 'standard'"));
            cluster.schemaChange(String.format(create, "lexical", "'path': '$lexical', 'index_analyzer': 'standard'"));
            awaitQueryable(cluster, "words", "lexical");
            awaitEveryFilter(cluster);

            // other words in some rows, some rows gone and some new
            for (int key = 0; key < ROWS; key += 7)
                write(cluster, key, key + 1);
            for (int key = 0; key < ROWS; key += 11)
            {
                cluster.coordinator(2).execute("DELETE FROM " + TABLE + " WHERE k = ?", QUORUM, key);
                items.remove(key);
            }
            for (int key = ROWS; key < ROWS + 30; key++)
                write(cluster, key, key);
            awaitEveryFilter(cluster);

            for (int node = 1; node <= cluster.size(); node++)
            {
                cluster.get(node).shutdown().get();
                cluster.get(node).startup();
                awaitQueryable(cluster, "docs_index", "words", "lexical");
            }
            awaitEveryFilter(cluster);

            assertRankedWithOtherStatistics(cluster);

            // each row still has two replicas
            cluster.get(3).shutdown().get();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .untilAsserted(() -> assertRanked(cluster, 1, 2));
        }
    }
}
