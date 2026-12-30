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

package org.apache.cassandra.index.json;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import com.google.common.collect.Sets;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The filter language of the Data API, asked of the JSON index through CQL. Each test has a set of documents and a
 * table of filters with the keys that they select, and runs it on an index that gives every path its own fields, then
 * on one that keeps every path in the catch-all fields.
 * <p>
 * A case has one of these kinds:
 * <ul>
 *   <li>the index answers as the Data API does;</li>
 *   <li>{@link Kind#DIFFERENT_BY_DESIGN}: the documentation of the index says that it answers in another way, and the
 *   case expects that answer;</li>
 *   <li>{@link Kind#KNOWN_GAPS}: the index is expected to answer as the case says and does not. The case fails when
 *   the index does, so that it is moved to another kind.</li>
 * </ul>
 */
public class DataApiFilterConformanceTest extends CQLTester
{
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final String LONG = "x".repeat(1100);
    private static final String UUID = "2f1c0e8a-7b1d-4c55-9a3e-0123456789ab";
    private static final String OBJECT_ID = "65a1b2c3d4e5f60718293a4b";

    /** The time of the last tick that the test made. */
    private static long lastTick;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private String indexName;

    private enum Kind
    {
        SAME, DIFFERENT_BY_DESIGN, KNOWN_GAPS
    }

    private static class Case
    {
        final Kind kind;
        final String filter;
        /** The keys selected, or null when the filter is refused. */
        final Set<String> keys;
        /** A part of the message of the refusal. */
        final String error;
        /** What the Data API does, or why the index fails. */
        final String note;

        Case(Kind kind, String filter, Set<String> keys, String error, String note)
        {
            this.kind = kind;
            this.filter = filter;
            this.keys = keys;
            this.error = error;
            this.note = note;
        }
    }

    /** Documents and the filters asked of them. */
    private class Cases
    {
        final List<String[]> documents = new ArrayList<>();
        final List<Case> cases = new ArrayList<>();
        /** The options of the index: every case is asked with each of them. */
        String[] options = { "", " WITH OPTIONS = {'max_paths': '0'}" };

        /** Of a path index, or null. */
        String lexicalIndex;

        Cases lexical(String options)
        {
            lexicalIndex = options;
            return this;
        }

        Cases options(String... options)
        {
            this.options = options;
            return this;
        }

        Cases doc(String key, String json)
        {
            documents.add(new String[]{ key, quoted(json) });
            return this;
        }

        Cases same(String filter, String... keys)
        {
            cases.add(new Case(Kind.SAME, filter, Sets.newHashSet(keys), null, ""));
            return this;
        }

        /** Every document but these. */
        Cases sameAllBut(String filter, String... keys)
        {
            cases.add(new Case(Kind.SAME, filter, allBut(keys), null, ""));
            return this;
        }

        Cases refused(String filter, String error)
        {
            cases.add(new Case(Kind.SAME, filter, null, error, ""));
            return this;
        }

        Cases different(String dataApi, String filter, String... keys)
        {
            cases.add(new Case(Kind.DIFFERENT_BY_DESIGN, filter, Sets.newHashSet(keys), null, dataApi));
            return this;
        }

        Cases differentRefused(String dataApi, String filter, String error)
        {
            cases.add(new Case(Kind.DIFFERENT_BY_DESIGN, filter, null, error, dataApi));
            return this;
        }

        /** The answer is expected, and the index does not give it. */
        Cases gap(String reason, String filter, String... keys)
        {
            cases.add(new Case(Kind.KNOWN_GAPS, filter, Sets.newHashSet(keys), null, reason));
            return this;
        }

        private Set<String> allBut(String... keys)
        {
            Set<String> rest = new TreeSet<>();
            for (String[] document : documents)
                rest.add(document[0]);
            assertThat(rest.containsAll(Arrays.asList(keys))).isTrue();
            rest.removeAll(Arrays.asList(keys));
            return rest;
        }

        /** Fails with every case whose answer is not the expected one. */
        void run() throws Throwable
        {
            List<String> failures = new ArrayList<>();
            for (String options : this.options)
            {
                createTableAndIndex("text", options);
                if (lexicalIndex != null)
                    awaitBuilt(createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' WITH OPTIONS = " +
                                                lexicalIndex));
                for (String[] document : documents)
                    execute("INSERT INTO %s (k, doc) VALUES (?, ?)", document[0], document[1]);
                refresh();
                for (Case test : cases)
                {
                    String failure = check(test, options);
                    if ((failure == null) == (test.kind == Kind.KNOWN_GAPS))
                        failures.add(options + ' ' + test.filter + ": " +
                                     (failure == null ? "no longer a gap: " + test.note : failure));
                }
            }
            assertThat(failures).as(String.join("\n", failures)).isEmpty();
        }

        /** @return what is wrong with the answer, or null */
        private String check(Case test, String options)
        {
            Set<String> keys = new TreeSet<>();
            try
            {
                for (UntypedResultSet.Row row : execute(select("k"), filter(test.filter)))
                    keys.add(row.getString("k"));
            }
            catch (InvalidRequestException e)
            {
                return test.keys == null && e.getMessage().contains(test.error) ? null : "refused: " + e.getMessage();
            }
            catch (Throwable e)
            {
                return e.toString();
            }
            if (!keys.equals(test.keys))
                return keys + " instead of " + (test.keys == null ? test.error : test.keys);
            return checkCount(test, options);
        }
    }

    /** The index alone counts the rows that the query returns, but for what it cannot tell apart. */
    private String checkCount(Case test, String options)
    {
        String query = "SELECT json_index_count(doc) FROM %s WHERE expr(" + indexName + ", ?)";
        long count;
        try
        {
            count = executeNet(query, filter(test.filter)).one().getLong(0);
        }
        catch (InvalidQueryException e)
        {
            // only an object at a value path has what the count needs
            return e.getMessage().contains("restricts the partition key")
                   || (!options.contains("value_paths") && e.getMessage().contains("in the option value_paths"))
                   ? null : e.toString();
        }
        return count == test.keys.size() ? null : count + " counted instead of " + test.keys.size();
    }

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_wait_delay_ms = (int) INTERVAL_MS;
            return config;
        });
        CQLTester.setUpClass();
        requireNetwork();
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        settings().allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        settings().allow_create = allowCreate;
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private void createTableAndIndex(String keyType, String options)
    {
        createTable("CREATE TABLE %s (k " + keyType + " PRIMARY KEY, doc text)");
        indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'" + options);
        awaitBuilt(indexName);
    }

    private static void awaitBuilt(String index)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                          KEYSPACE, index)
                               == Index.Status.BUILD_SUCCEEDED);
    }

    /** Makes the rows written so far visible: the timer of the refreshes ticks once an hour here. */
    private void refresh() throws Exception
    {
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        lastTick = Math.max(nanoTime(), lastTick) + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    private String select(String columns)
    {
        return "SELECT " + columns + " FROM %s WHERE expr(" + indexName + ", ?)";
    }

    private static String filter(String filter)
    {
        return "{\"filter\": " + quoted(filter) + '}';
    }

    /** The documents and the filters are written with single quotes. */
    private static String quoted(String json)
    {
        return json.replace('\'', '"');
    }

    /** One value of each type at the same path. */
    private Cases values()
    {
        return new Cases()
               .doc("text", "{'v': 'abc'}")
               .doc("upper", "{'v': 'ABC'}")
               .doc("empty", "{'v': ''}")
               .doc("digit", "{'v': '5'}")
               .doc("five", "{'v': 5}")
               .doc("fiveDecimal", "{'v': 5.0}")
               .doc("fraction", "{'v': 5.5}")
               .doc("negative", "{'v': -3}")
               .doc("true", "{'v': true}")
               .doc("false", "{'v': false}")
               .doc("null", "{'v': null}")
               .doc("date", "{'v': {'$date': 1672531200000}}")
               .doc("millis", "{'v': 1672531200000}")
               .doc("uuid", "{'v': {'$uuid': '" + UUID.toUpperCase() + "'}}")
               .doc("objectId", "{'v': {'$objectId': '" + OBJECT_ID + "'}}")
               .doc("array", "{'v': [5, 'abc', false]}")
               .doc("nullArray", "{'v': [null]}")
               .doc("emptyArray", "{'v': []}")
               .doc("object", "{'v': {'x': 1, 'y': 'b'}}")
               .doc("emptyObject", "{'v': {}}")
               .doc("missing", "{'w': 5}");
    }

    @Test
    public void testEquality() throws Throwable
    {
        values().same("{'v': 'abc'}", "text", "array")
                .same("{'v': {'$eq': 'abc'}}", "text", "array")
                .same("{'v': 'ABC'}", "upper")
                .same("{'v': 'ab'}")
                .same("{'v': ''}", "empty")
                .same("{'v': '5'}", "digit")
                .same("{'v': 5}", "five", "fiveDecimal", "array")
                .same("{'v': 5.0}", "five", "fiveDecimal", "array")
                .same("{'v': 5e0}", "five", "fiveDecimal", "array")
                .same("{'v': 5.5}", "fraction")
                .same("{'v': -3}", "negative")
                .same("{'v': true}", "true")
                .same("{'v': false}", "false", "array")
                .same("{'v': null}", "null")
                .same("{'v': {'$eq': null}}", "null")
                .same("{'v': {'$date': 1672531200000}}", "date")
                .same("{'v': {'$eq': {'$date': 1672531200000}}}", "date")
                .different("the number of a $date is an integer without a fraction",
                           "{'v': {'$date': 1672531200000.0}}", "date")
                .same("{'v': 1672531200000}", "millis")
                .same("{'v': {'$uuid': '" + UUID + "'}}", "uuid")
                .same("{'v': {'$uuid': '" + UUID.toUpperCase() + "'}}", "uuid")
                .same("{'v': '" + UUID + "'}", "uuid")
                .same("{'v': '" + UUID.toUpperCase() + "'}")
                .same("{'v': {'$objectId': '" + OBJECT_ID + "'}}", "objectId")
                .same("{'v': '" + OBJECT_ID + "'}", "objectId")
                .same("{'other': 5}")
                .same("{'other': null}")
                .same("{'v': 5, 'w': 5}")
                .same("{'v': {'$eq': 5, '$gt': 1}}", "five", "fiveDecimal")
                .run();
    }

    @Test
    public void testNotEqual() throws Throwable
    {
        values().sameAllBut("{'v': {'$ne': 'abc'}}", "text", "array")
                .sameAllBut("{'v': {'$ne': 5}}", "five", "fiveDecimal", "array")
                .sameAllBut("{'v': {'$ne': true}}", "true")
                .sameAllBut("{'v': {'$ne': null}}", "null")
                .sameAllBut("{'v': {'$ne': {'$date': 1672531200000}}}", "date")
                .sameAllBut("{'v': {'$ne': {'$uuid': '" + UUID + "'}}}", "uuid")
                .sameAllBut("{'v': {'$ne': {'x': 1, 'y': 'b'}}}", "object")
                .sameAllBut("{'v': {'$ne': [5, 'abc', false]}}", "array")
                .sameAllBut("{'other': {'$ne': 5}}")
                .sameAllBut("{'other': {'$ne': null}}")
                .sameAllBut("{'v': {'$ne': 5, '$exists': true}}", "five", "fiveDecimal", "array", "missing")
                .run();
    }

    @Test
    public void testIn() throws Throwable
    {
        values().same("{'v': {'$in': ['abc', -3, true]}}", "text", "array", "negative", "true")
                .same("{'v': {'$in': [5]}}", "five", "fiveDecimal", "array")
                .same("{'v': {'$in': [null]}}", "null", "nullArray")
                .same("{'v': {'$in': [{'$date': 1672531200000}, {'$uuid': '" + UUID + "'}]}}", "date", "uuid")
                .same("{'v': {'$in': [{'x': 1, 'y': 'b'}, []]}}", "object", "emptyArray")
                .same("{'v': {'$in': [[5, 'abc', false], 'none']}}", "array")
                .same("{'v': {'$in': []}}")
                .same("{'v': {'$in': []}, 'w': 5}")
                .same("{'other': {'$in': [5, null]}}")
                .sameAllBut("{'v': {'$nin': ['abc', -3, true]}}", "text", "array", "negative", "true")
                .sameAllBut("{'v': {'$nin': [null]}}", "null", "nullArray")
                .sameAllBut("{'v': {'$nin': [{'x': 1, 'y': 'b'}, [null]]}}", "object", "nullArray")
                .sameAllBut("{'v': {'$nin': []}}")
                .sameAllBut("{'other': {'$nin': [5]}}")
                .same("{'v': {'$in': [5, 5.5], '$nin': [5]}}", "fraction")
                .same("{'$or': [{'v': {'$in': []}}, {'w': 5}]}", "missing")
                .sameAllBut("{'$or': [{'v': {'$nin': []}}, {'w': 5}]}")
                .different("an empty $in is dropped beside another $in that has values",
                           "{'v': {'$in': []}, 'w': {'$in': [5]}}")
                .different("an $or of empty lists only is dropped, so every document matches",
                           "{'$or': [{'v': {'$in': []}}]}")
                .refused("{'v': {'$in': 5}}", "Not an array of values")
                .refused("{'v': {'$nin': 'abc'}}", "Not an array of values")
                .run();
    }

    /** The index alone has it. */
    @Test
    public void testWildcard() throws Throwable
    {
        String unknown = "an unknown operator";
        String prefix = "p".repeat(1023);
        values().doc("star", "{'v': 'a*c'}")
                .doc("backslash", "{'v': 'a\\\\c'}")
                .doc("accent", "{'v': 'caf\u00e9'}")
                .doc("words", "{'v': 'The son of the smith'}")
                .doc("cut", "{'v': '" + prefix + "\u20acson'}")
                .doc("cutToo", "{'v': ['" + prefix + "\u20acmith']}")
                .doc("nested", "{'v': [['abc']]}")
                .different(unknown, "{'v': {'$wildcard': 'a*'}}", "text", "array", "star", "backslash")
                .different(unknown, "{'v': {'$wildcard': 'a?c'}}", "text", "array", "star", "backslash")
                .different(unknown, "{'v': {'$wildcard': 'a\\\\*c'}}", "star")
                .different(unknown, "{'v': {'$wildcard': 'a\\\\\\\\*'}}", "backslash")
                .different(unknown, "{'v': {'$wildcard': 'abc'}}", "text", "array")
                .different(unknown, "{'v': {'$wildcard': ''}}", "empty")
                .different(unknown, "{'v': {'$wildcard': '?'}}", "digit")
                .different(unknown, "{'v': {'$wildcard': 'caf?'}}", "accent")
                .different(unknown, "{'v': {'$wildcard': 'cafe*'}}")
                .different(unknown, "{'v': {'$wildcard': '*Son*'}}")
                .different(unknown, "{'v': {'$wildcard': '*son*'}}", "words", "cut")
                .different(unknown, "{'v': {'$wildcard': '*son'}}", "cut")
                .different(unknown, "{'v': {'$wildcard': 'p*mith'}}", "cutToo")
                .different(unknown, "{'v': {'$wildcard': 'p*'}}", "cut", "cutToo")
                .different(unknown, "{'v': {'$wildcard': '2f*-*ab'}}", "uuid")
                .different(unknown, "{'v': {'$wildcard': '*'}}", "text", "upper", "empty", "digit", "uuid", "objectId",
                           "array", "star", "backslash", "accent", "words", "cut", "cutToo")
                .different(unknown, "{'$not': {'v': {'$wildcard': '*'}}}", "five", "fiveDecimal", "fraction",
                           "negative", "true", "false", "null", "date", "millis", "nullArray", "emptyArray", "object",
                           "emptyObject", "missing", "nested")
                .different(unknown, "{'$not': {'v': {'$wildcard': '*?*'}}, 'v': {'$wildcard': '*'}}", "empty")
                .different(unknown, "{'$and': [{'v': {'$wildcard': '*s*'}}, {'$not': {'v': {'$wildcard': '*son'}}}]}",
                           "words")
                .different(unknown, "{'v': {'$wildcard': 'a*', '$ne': 'abc'}}", "star", "backslash")
                .different(unknown, "{'$or': [{'v': {'$wildcard': '*b?'}}, {'v': 5.5}]}", "text", "array", "fraction")
                .different(unknown, "{'other': {'$wildcard': '*'}}")
                .refused("{'v': {'$wildcard': 'a\\\\b'}}", "A backslash must be followed by")
                .refused("{'v': {'$wildcard': 5}}", "Not a string with a pattern")
                .refused("{'_id': {'$wildcard': 'a*'}}", "The operator is not accepted on _id")
                .run();
    }

    @Test
    public void testRanges() throws Throwable
    {
        values().same("{'v': {'$gt': 5}}", "fraction", "millis")
                .same("{'v': {'$gte': 5}}", "five", "fiveDecimal", "fraction", "millis")
                .same("{'v': {'$lt': 5}}", "negative")
                .same("{'v': {'$lte': 5.0}}", "negative", "five", "fiveDecimal")
                .same("{'v': {'$gt': -3, '$lt': 5.5}}", "five", "fiveDecimal")
                .same("{'v': {'$gt': 6, '$lt': 5}}")
                .same("{'v': {'$gt': {'$date': 1672531199999}}}", "date")
                .same("{'v': {'$gte': {'$date': 1672531200000}, '$lte': {'$date': 1672531200000}}}", "date")
                .same("{'v': {'$lt': {'$date': 1672531200000}}}")
                .same("{'v': {'$gt': false}}", "true")
                .same("{'v': {'$gte': false}}", "true", "false")
                .same("{'v': {'$lt': true}}", "false")
                .same("{'other': {'$gt': 0}}")
                .different("the text column of the Data API also holds the hashes of arrays and objects, which match",
                           "{'v': {'$gte': ''}}", "text", "upper", "empty", "digit", "uuid", "objectId")
                .same("{'v': {'$gte': 'ab', '$lt': 'abd'}}", "text")
                .same("{'v': {'$lt': '3'}}", "empty", "uuid")
                .refused("{'v': {'$gt': null}}", "Not a value with an order")
                .refused("{'v': {'$gt': [1]}}", "Not a value with an order")
                .refused("{'v': {'$lte': {'x': 1}}}", "Not a value with an order")
                .run();
    }

    @Test
    public void testExists() throws Throwable
    {
        values().sameAllBut("{'v': {'$exists': true}}", "missing")
                .same("{'v': {'$exists': false}}", "missing")
                .same("{'v.x': {'$exists': true}}", "object")
                .same("{'v.0': {'$exists': true}}", "array", "nullArray")
                .same("{'v.1': {'$exists': true}}", "array")
                .same("{'other': {'$exists': true}}")
                .sameAllBut("{'other': {'$exists': false}}")
                .same("{'v': {'$exists': true, '$eq': null}}", "null")
                .refused("{'v': {'$exists': 1}}", "Not a boolean")
                .refused("{'v': {'$exists': 'true'}}", "Not a boolean")
                .run();
    }

    @Test
    public void testNot() throws Throwable
    {
        values().sameAllBut("{'$not': {'v': 'abc'}}", "text", "array")
                .same("{'$not': {'v': {'$ne': 'abc'}}}", "text", "array")
                .sameAllBut("{'$not': {'v': {'$in': [5, true]}}}", "five", "fiveDecimal", "array", "true")
                .same("{'$not': {'v': {'$nin': [5, true]}}}", "five", "fiveDecimal", "array", "true")
                .same("{'$not': {'v': {'$gt': 5}}}", "negative", "five", "fiveDecimal")
                .same("{'$not': {'v': {'$gte': 5}}}", "negative")
                .same("{'$not': {'v': {'$lt': 5}}}", "five", "fiveDecimal", "fraction", "millis")
                .same("{'$not': {'v': {'$lte': 5}}}", "fraction", "millis")
                .same("{'$not': {'v': {'$lt': true}}}", "true")
                .same("{'$not': {'v': {'$gt': {'$date': 0}}}}")
                .same("{'$not': {'v': {'$exists': true}}}", "missing")
                .sameAllBut("{'$not': {'v': {'$exists': false}}}", "missing")
                .sameAllBut("{'$not': {'v': {'$size': 1}}}", "nullArray")
                .sameAllBut("{'$not': {'v': {'$size': 0}}}", "emptyArray")
                .sameAllBut("{'$not': {'v': {'$all': [5, 'abc']}}}", "array")
                .sameAllBut("{'$not': {'v': {'$all': [5]}}}", "five", "fiveDecimal", "array")
                .sameAllBut("{'$not': {'v': null}}", "null")
                .sameAllBut("{'$not': {'v': {'x': 1, 'y': 'b'}}}", "object")
                .same("{'$not': {'$not': {'v': true}}}", "true")
                .sameAllBut("{'$not': {'$not': {'$not': {'v': true}}}}", "true")
                .sameAllBut("{'$not': {'v': 5.5, 'w': 5}}")
                .sameAllBut("{'$not': {'$and': [{'v': 'abc'}, {'v': 5}]}}", "array")
                .sameAllBut("{'$not': {'$or': [{'v': 5.5}, {'w': 5}]}}", "fraction", "missing")
                .sameAllBut("{'$not': {'$or': [{'v': 5.5}, {'$not': {'v': {'$ne': true}}}], " +
                            "'v': {'$in': [true, 5.5]}}}", "fraction", "true")
                .refused("{'v': {'$not': {'$eq': 5}}}", "Unknown operator")
                .refused("{'$not': [{'v': 5}]}", "Not an object with conditions")
                .refused("{'$not': 5}", "Not an object with conditions")
                .different("a negation without a condition is dropped, so every document matches", "{'$not': {}}")
                .different("the same", "{'$not': {'$and': []}}")
                .run();
    }

    @Test
    public void testAndOr() throws Throwable
    {
        values().same("{'$and': [{'v': {'$gte': 5}}, {'v': {'$lt': 6}}]}", "five", "fiveDecimal", "fraction")
                .same("{'$or': [{'v': true}, {'v': 5.5}]}", "true", "fraction")
                .same("{'$or': [{'v': true, 'w': 5}, {'v': 5.5}]}", "fraction")
                .same("{'v': {'$exists': true}, '$or': [{'v': true}, {'w': 5}]}", "true")
                .same("{'$and': [{'$or': [{'v': 5}, {'v': true}]}, {'$or': [{'v': 'abc'}, {'w': 5}]}]}", "array")
                .same("{'$or': [{'$and': [{'v': 5}, {'v': 'abc'}]}, {'$and': [{'w': 5}, {'v': {'$exists': false}}]}]}",
                      "array", "missing")
                .same("{'$and': [{'$and': [{'$and': [{'v': true}]}]}]}", "true")
                .sameAllBut("{}")
                .sameAllBut("{'$and': []}")
                .sameAllBut("{'$and': [{}]}")
                .same("{'$and': [], 'v': true}", "true")
                .sameAllBut("{'$not': {'$or': []}}")
                .different("an $or without a member is dropped, so every document matches", "{'$or': []}")
                .different("the same", "{'$or': [], 'v': true}")
                .refused("{'$and': {'v': 5}}", "Not an array of filters")
                .refused("{'$or': [5]}", "Not an object with conditions")
                .refused("{'$nor': [{'v': 5}]}", "Unknown operator")
                .run();
    }

    @Test
    public void testArrays() throws Throwable
    {
        new Cases().doc("tags", "{'a': ['x', 'y', 1, true, null]}")
                   .doc("reversed", "{'a': [null, true, 1, 'y', 'x']}")
                   .doc("one", "{'a': ['x']}")
                   .doc("scalar", "{'a': 'x'}")
                   .doc("number", "{'a': 1}")
                   .doc("null", "{'a': null}")
                   .doc("empty", "{'a': []}")
                   .doc("nested", "{'a': [['x', 'y'], ['z', null]]}")
                   .doc("objects", "{'a': [{'n': 1, 's': 'p'}, {'n': 2}]}")
                   .doc("object", "{'a': {'n': 1, 's': 'p'}}")
                   .doc("dates", "{'a': [{'$date': 5}]}")
                   .doc("uuids", "{'a': [{'$uuid': '" + UUID + "'}]}")
                   .doc("missing", "{}")
                   // an element
                   .same("{'a': 'x'}", "tags", "reversed", "one", "scalar")
                   .same("{'a': 1}", "tags", "reversed", "number")
                   .same("{'a': true}", "tags", "reversed")
                   .same("{'a': {'$date': 5}}", "dates")
                   .same("{'a': {'n': 1, 's': 'p'}}", "object")
                   .same("{'a': {'$in': [{'n': 2}, 'none']}}")
                   .same("{'a': {'$gte': 1}}", "number")
                   .same("{'a': {'$gte': 'w', '$lt': 'z'}}", "scalar")
                   .sameAllBut("{'a': {'$ne': 'x'}}", "tags", "reversed", "one", "scalar")
                   // $all
                   .same("{'a': {'$all': ['x']}}", "tags", "reversed", "one", "scalar")
                   .same("{'a': {'$all': ['y', 'x']}}", "tags", "reversed")
                   .same("{'a': {'$all': ['x', 1, true, null]}}", "tags", "reversed")
                   .same("{'a': {'$all': ['x', 2]}}")
                   .same("{'a': {'$all': ['x', 'x']}}", "tags", "reversed", "one", "scalar")
                   .same("{'a': {'$all': [null]}}", "tags", "reversed", "null")
                   .same("{'a': {'$all': [{'n': 2}]}}", "objects")
                   .same("{'a': {'$all': [{'n': 1, 's': 'p'}]}}", "objects")
                   .same("{'a': {'$all': [{'s': 'p', 'n': 1}]}}")
                   .same("{'a': {'$all': [['x', 'y']]}}", "nested")
                   .same("{'a': {'$all': [{'$date': 5}]}}", "dates")
                   .same("{'other': {'$all': ['x']}}")
                   .refused("{'a': {'$all': []}}", "Empty list")
                   .refused("{'a': {'$all': 'x'}}", "Not an array of values")
                   // $size
                   .same("{'a': {'$size': 5}}", "tags", "reversed")
                   .same("{'a': {'$size': 5.0}}", "tags", "reversed")
                   .same("{'a': {'$size': 1}}", "one", "dates", "uuids")
                   .same("{'a': {'$size': 0}}", "empty")
                   .same("{'a': {'$size': 3}}")
                   .same("{'a.0': {'$size': 2}}", "nested")
                   .refused("{'a': {'$size': -1}}", "Not an integer of 0 or more")
                   .refused("{'a': {'$size': 1.5}}", "Not an integer of 0 or more")
                   .refused("{'a': {'$size': '1'}}", "Not an integer of 0 or more")
                   // the whole array
                   .same("{'a': {'$eq': ['x', 'y', 1, true, null]}}", "tags")
                   .same("{'a': {'$eq': ['x', 'y', 1.0, true, null]}}", "tags")
                   .same("{'a': {'$eq': ['x', 'y', 1, true]}}")
                   .same("{'a': {'$eq': ['x']}}", "one")
                   .same("{'a': {'$eq': []}}", "empty")
                   .same("{'a': {'$eq': [['x', 'y'], ['z', null]]}}", "nested")
                   .same("{'a': {'$eq': [['x', 'y'], ['z', null], ['w']]}}")
                   .sameAllBut("{'a': {'$ne': ['x']}}", "one")
                   .same("{'a': {'$in': [['x'], []]}}", "one", "empty")
                   .different("an array without $eq is refused", "{'a': ['x']}", "one")
                   // by position
                   .same("{'a.0': 'x'}", "tags", "one", "nested")
                   .same("{'a.4': 'x'}", "reversed")
                   .same("{'a.4': null}", "tags")
                   .same("{'a.2': {'$gte': 1}}", "tags", "reversed")
                   .same("{'a.0.1': 'y'}", "nested")
                   .same("{'a.0.n': 1}", "objects")
                   .same("{'a.n': 1}", "object")
                   .same("{'a.1.n': {'$gt': 1}}", "objects")
                   .same("{'a.0': {'$eq': {'n': 1, 's': 'p'}}}", "objects")
                   .same("{'a.00': 'x'}")
                   .same("{'a.9': {'$exists': true}}")
                   .sameAllBut("{'a.0': {'$ne': 'x'}}", "tags", "one", "nested")
                   .different("a $uuid in an array is hashed as an object, so it is not found",
                              "{'a': {'$uuid': '" + UUID + "'}}", "uuids")
                   .different("the same", "{'a': {'$all': ['" + UUID + "']}}", "uuids")
                   .run();
    }

    @Test
    public void testSubDocuments() throws Throwable
    {
        new Cases().doc("full", "{'s': {'a': 5, 'b': {'c': 'v', 'd': false}}}")
                   .doc("reordered", "{'s': {'b': {'c': 'v', 'd': false}, 'a': 5}}")
                   .doc("inner", "{'s': {'a': 5, 'b': {'d': false, 'c': 'v'}}}")
                   .doc("decimal", "{'s': {'a': 5.0, 'b': {'c': 'v', 'd': false}}}")
                   .doc("more", "{'s': {'a': 5, 'b': {'c': 'v', 'd': false}, 'e': 1}}")
                   .doc("empty", "{'s': {}}")
                   .doc("numbers", "{'s': {'0': 'zero', '1': 'one'}}")
                   .doc("list", "{'s': ['zero', 'one']}")
                   .doc("dated", "{'s': {'when': {'$date': 7}, 'who': {'$uuid': '" + UUID + "'}}}")
                   .same("{'s': {'a': 5, 'b': {'c': 'v', 'd': false}}}", "full", "decimal")
                   .same("{'s': {'$eq': {'a': 5, 'b': {'c': 'v', 'd': false}}}}", "full", "decimal")
                   .same("{'s': {'$eq': {'a': 5, 'b': {'d': false, 'c': 'v'}}}}", "inner")
                   .same("{'s': {'$eq': {'a': 5}}}")
                   .same("{'s': {'$eq': {}}}", "empty")
                   .same("{'s.b': {'c': 'v', 'd': false}}", "full", "reordered", "decimal", "more")
                   .same("{'s.b.c': 'v'}", "full", "reordered", "inner", "decimal", "more")
                   .same("{'s.b.d': false, 's.e': 1}", "more")
                   .same("{'s.a': {'$gt': 4, '$lt': 6}}", "full", "reordered", "inner", "decimal", "more")
                   .same("{'s.b': {'$exists': false}}", "empty", "numbers", "list", "dated")
                   .same("{'s.0': 'zero'}", "numbers", "list")
                   .same("{'s.1': {'$ne': 'one'}, 's.0': {'$exists': true}}")
                   .same("{'s.when': {'$lte': {'$date': 7}}}", "dated")
                   .same("{'s.who': '" + UUID + "'}", "dated")
                   .same("{'s.a.x': {'$exists': true}}")
                   .sameAllBut("{'s.a.x': {'$ne': 5}}")
                   .different("an empty object is no condition, so every document matches", "{'s': {}}", "empty")
                   .refused("{'s': {'a': {'$gt': 1}}}", "Member name that starts with $ in a value")
                   .differentRefused("the members after an operator are an equality with the whole object",
                                     "{'s': {'$gt': 1, 'a': 2}}", "Unknown operator")
                   .run();
    }

    @Test
    public void testNumbers() throws Throwable
    {
        new Cases().doc("zero", "{'n': 0}")
                   .doc("minusZero", "{'n': -0.0}")
                   .doc("tenth", "{'n': 0.1}")
                   .doc("exponent", "{'n': 1e2}")
                   .doc("hundred", "{'n': 100}")
                   .doc("large", "{'n': 9007199254740993}")
                   .doc("below", "{'n': 9007199254740992}")
                   .doc("max", "{'n': 9223372036854775807}")
                   .doc("min", "{'n': -9223372036854775808}")
                   .doc("over", "{'n': 1e19}")
                   .doc("huge", "{'n': 1.5e300}")
                   .doc("tiny", "{'n': 1e-300}")
                   .doc("precise", "{'n': 0.12345678901234567890123}")
                   .same("{'n': 0}", "zero", "minusZero")
                   .same("{'n': 0.1}", "tenth")
                   .same("{'n': 0.10}", "tenth")
                   .same("{'n': 100}", "exponent", "hundred")
                   .same("{'n': 100.00}", "exponent", "hundred")
                   .same("{'n': 9007199254740993}", "large")
                   .same("{'n': 9007199254740992}", "below")
                   .same("{'n': {'$gt': 9007199254740992}}", "large", "max", "over", "huge")
                   .same("{'n': {'$lt': 9007199254740993, '$gt': 100}}", "below")
                   .same("{'n': 9223372036854775807}", "max")
                   .same("{'n': {'$lte': -9223372036854775808}}", "min")
                   .same("{'n': 10000000000000000000}", "over")
                   .same("{'n': {'$gt': 1e300}}", "huge")
                   .same("{'n': {'$gt': 0, '$lt': 0.1}}", "tiny")
                   .same("{'n': 0.12345678901234567890123}", "precise")
                   .sameAllBut("{'n': {'$ne': 100.0}}", "exponent", "hundred")
                   .different("decimals are compared exactly", "{'n': 0.12345678901234567890124}", "precise")
                   .different("the same", "{'n': 0.1000000000000000000001}", "tenth")
                   .refused("{'n': 1" + "0".repeat(120) + '}', "Number out of range")
                   .differentRefused("exact decimals of any exponent are accepted", "{'n': 1e400}",
                                     "Number out of range")
                   .run();
    }

    /** Those near each other have the same nearest double, the largest ones that of 2^63. */
    @Test
    public void testLargeIntegers() throws Throwable
    {
        new Cases().doc("id0", "{'n': 1152921504606846976}")
                   .doc("id1", "{'n': 1152921504606846977}")
                   .doc("id2", "{'n': 1152921504606846978}")
                   .doc("minusId1", "{'n': -1152921504606846977}")
                   .doc("minusId2", "{'n': -1152921504606846978}")
                   .doc("nearMax", "{'n': 9223372036854775800}")
                   .doc("max", "{'n': 9223372036854775807}")
                   .doc("over", "{'n': 9223372036854775808}")
                   .same("{'n': {'$gt': 1152921504606846977}}", "id2", "nearMax", "max", "over")
                   .same("{'n': {'$gte': 1152921504606846977, '$lt': 1152921504606846978}}", "id1")
                   .same("{'n': {'$lt': -1152921504606846977}}", "minusId2")
                   .same("{'n': {'$gte': -1152921504606846977, '$lte': 1152921504606846976}}", "minusId1", "id0")
                   .same("{'n': {'$gt': 9223372036854775800}}", "max", "over")
                   .same("{'n': {'$gte': 9223372036854775808}}", "over")
                   .same("{'n': {'$lt': 9223372036854775808, '$gt': 9000000000000000000}}", "nearMax", "max")
                   .same("{'n': {'$lte': 9223372036854775800, '$gt': 9000000000000000000}}", "nearMax")
                   .run();
    }

    @Test
    public void testStrings() throws Throwable
    {
        new Cases().doc("longA", "{'s': '" + LONG + "a'}")
                   .doc("longB", "{'s': '" + LONG + "b'}")
                   .doc("prefix", "{'s': '" + LONG + "'}")
                   .doc("inArray", "{'s': ['" + LONG + "a', 'q']}")
                   .doc("huge", "{'s': '" + "y".repeat(9000) + "'}")
                   .doc("composed", "{'s': 'caf\u00e9'}")
                   .doc("decomposed", "{'s': 'cafe\u0301'}")
                   .doc("emoji", "{'s': '\ud83d\ude00'}")
                   .doc("private", "{'s': '\uff5e'}")
                   .doc("escaped", "{'s': 'a\\\"b\\\\c\\n'}")
                   .doc("nul", "{'s': 'a\\u0000b'}")
                   .doc("space", "{'s': ' a '}")
                   // the index has the first bytes of the long strings
                   .same("{'s': '" + LONG + "a'}", "longA", "inArray")
                   .same("{'s': '" + LONG + "'}", "prefix")
                   .same("{'s': {'$in': ['" + LONG + "b', 'q']}}", "longB", "inArray")
                   .same("{'s': {'$all': ['" + LONG + "a', 'q']}}", "inArray")
                   .same("{'s': {'$gt': '" + LONG + "a', '$lt': 'y'}}", "longB")
                   .same("{'s': {'$gte': '" + LONG + "a', '$lt': 'y'}}", "longA", "longB")
                   .same("{'s': {'$gte': 'x', '$lt': '" + LONG + "a'}}", "prefix")
                   .same("{'s': {'$eq': ['" + LONG + "a', 'q']}}", "inArray")
                   .sameAllBut("{'s': {'$ne': '" + LONG + "a'}}", "longA", "inArray")
                   .sameAllBut("{'s': {'$nin': ['" + LONG + "a', '" + LONG + "']}}", "longA", "inArray", "prefix")
                   .same("{'s': 'caf\u00e9'}", "composed")
                   .same("{'s': 'caf\\u00e9'}", "composed")
                   .same("{'s': 'cafe\u0301'}", "decomposed")
                   .same("{'s': '\\ud83d\\ude00'}", "emoji")
                   .same("{'s': {'$gt': '\uff5e'}}", "emoji")
                   .same("{'s': 'a\\\"b\\\\c\\n'}", "escaped")
                   .same("{'s': 'a\\u0000b'}", "nul")
                   .same("{'s': 'a'}")
                   .same("{'s': ' a '}", "space")
                   .different("a document with a string over 8,000 bytes is refused",
                              "{'s': '" + "y".repeat(9000) + "'}", "huge")
                   .run();
    }

    @Test
    public void testPaths() throws Throwable
    {
        new Cases().doc("dot", "{'a.b': 1}")
                   .doc("nested", "{'a': {'b': 1}}")
                   .doc("ampersand", "{'a&b': 1}")
                   .doc("both", "{'x&.y': {'z.w': 1}}")
                   .doc("dollar", "{'a$b': 1}")
                   .doc("hyphen", "{'user-name': 1}")
                   .doc("space", "{'user name': 1}")
                   .doc("unicode", "{'\u00e9t\u00e9': {'\u6771\u4eac': 1}}")
                   .doc("case", "{'A': {'B': 1}}")
                   .doc("comma", "{'a,b*': 1}")
                   .same("{'a.b': 1}", "nested")
                   .same("{'a&.b': 1}", "dot")
                   .same("{'a&&b': 1}", "ampersand")
                   .same("{'x&&&.y.z&.w': 1}", "both")
                   .same("{'a$b': 1}", "dollar")
                   .same("{'user-name': 1}", "hyphen")
                   .same("{'user name': 1}", "space")
                   .same("{'\u00e9t\u00e9.\u6771\u4eac': 1}", "unicode")
                   .same("{'A.B': 1}", "case")
                   .same("{'a,b*': 1}", "comma")
                   .sameAllBut("{'a&.b': {'$exists': false}}", "dot")
                   .refused("{'': 1}", "Empty path")
                   .refused("{'a&b': 1}", "An ampersand must be followed by a dot or an ampersand")
                   .refused("{'a&': 1}", "An ampersand must be followed by a dot or an ampersand")
                   .refused("{'$gt': {'a': 5}}", "Unknown operator")
                   .refused("{'$a': 5}", "Unknown operator")
                   .refused("{'a': {'$regex': 'b'}}", "Unknown operator")
                   .refused("{'a': {'$elemMatch': {'$eq': 1}}}", "Unknown operator")
                   .refused("{'a': {'$eq': {'$date': 'monday'}}}", "Invalid value")
                   .refused("{'a': {'$uuid': 'abc'}}", "Invalid value")
                   .refused("{'a': {'$objectId': 'abc'}}", "Invalid value")
                   .refused("{'a': 1, 'a': 2}", "Duplicate member name")
                   .refused("5", "Not an object with conditions")
                   .run();
    }

    /** The keys are texts here; an integer key is in {@link #testNumericIds}. */
    @Test
    public void testIds() throws Throwable
    {
        new Cases().doc("doc1", "{'_id': 'doc1', 'a': 1}")
                   .doc("doc2", "{'_id': 'doc2', 'a': 2}")
                   .doc("doc3", "{'_id': 'doc3', 'a': 1}")
                   .doc("Doc4", "{'_id': 'Doc4', 'a': 2}")
                   .same("{'_id': 'doc1'}", "doc1")
                   .same("{'_id': {'$eq': 'doc1'}}", "doc1")
                   .same("{'_id': 'none'}")
                   .same("{'_id': 'doc1', 'a': 1}", "doc1")
                   .same("{'_id': 'doc1', 'a': 2}")
                   .same("{'_id': {'$in': ['doc1', 'doc2', 'none']}}", "doc1", "doc2")
                   .same("{'_id': {'$in': ['doc1', 'doc2', 'doc3']}, 'a': 1}", "doc1", "doc3")
                   .same("{'_id': {'$in': []}}")
                   .same("{'_id': {'$in': ['doc1', 'doc2']}, '$or': [{'a': 2}, {'a': 3}]}", "doc2")
                   .same("{'$and': [{'_id': 'doc1'}, {'a': 1}]}", "doc1")
                   .sameAllBut("{'_id': {'$ne': 'doc1'}}", "doc1")
                   .sameAllBut("{'_id': {'$nin': ['doc1', 'Doc4']}}", "doc1", "Doc4")
                   .sameAllBut("{'$not': {'_id': 'doc1'}}", "doc1")
                   .same("{'$not': {'_id': {'$ne': 'doc1'}}}", "doc1")
                   .same("{'_id': {'$gt': 'doc1'}}", "doc2", "doc3")
                   .same("{'_id': {'$lt': 'a'}}", "Doc4")
                   .sameAllBut("{'_id': {'$exists': true}}")
                   .same("{'_id': {'$exists': false}}")
                   .different("_id is refused under an $or", "{'$or': [{'_id': 'doc1'}, {'a': 2}]}",
                              "doc1", "doc2", "Doc4")
                   .different("only one condition on _id is accepted", "{'_id': {'$gte': 'doc1', '$lt': 'doc3'}}",
                              "doc1", "doc2")
                   .different("the same",
                              "{'$and': [{'_id': {'$in': ['doc1', 'doc2']}}, {'_id': {'$in': ['doc2', 'doc3']}}]}",
                              "doc2")
                   .different("an empty _id is refused", "{'_id': ''}")
                   .differentRefused("an _id has its own type, and none is a number here", "{'_id': 5}", "text")
                   .differentRefused("null is an _id", "{'_id': null}", "null is not accepted on _id")
                   .refused("{'_id': {'$size': 1}}", "The operator is not accepted on _id")
                   .differentRefused("a path below _id matches nothing", "{'_id.a': 1}", "Path below _id")
                   .run();
    }

    @Test
    public void testNumericIds() throws Throwable
    {
        createTableAndIndex("int", "");
        for (int k = 1; k <= 5; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"a\": " + k % 2 + '}');
        refresh();
        assertThat(numbers("{'_id': 3}")).containsExactly(3);
        assertThat(numbers("{'_id': 3.0}")).containsExactly(3);
        assertThat(numbers("{'_id': {'$in': [1, 2, 9]}, 'a': 0}")).containsExactly(2);
        assertThat(numbers("{'_id': {'$gt': 3}}")).containsExactly(4, 5);
        assertThat(numbers("{'_id': {'$ne': 3}}")).containsExactly(1, 2, 4, 5);
        assertThat(numbers("{'_id': {'$nin': [1, 2, 3]}}")).containsExactly(4, 5);
        assertThatThrownBy(() -> numbers("{'_id': '3'}")).isInstanceOf(InvalidRequestException.class);
    }

    /**
     * The keys of a collection of the Data API, with every operator, against what the Data API answers: ranges and
     * {@code $ne} on the value of the {@code _id}, {@code $eq} and {@code $in} on its key.
     */
    @Test
    public void testDataApiIds() throws Throwable
    {
        List<DataApiId> ids = new ArrayList<>();
        for (String text : new String[]{ "9", "10", "Doc", "doc", "it's", LONG + 'a', LONG + 'b', "\uff5e",
                                         "\ud83d\ude00", UUID, OBJECT_ID, "true" })
            ids.add(new DataApiId(1, text));
        for (String number : new String[]{ "9", "10", "10.0", "1E+1", "-5", "0.5", "9007199254740992",
                                           "9007199254740993", "9223372036854775807", "1.5E+300", "0.3" })
            ids.add(new DataApiId(2, number));
        ids.add(new DataApiId(3, "false"));
        ids.add(new DataApiId(3, "true"));
        ids.add(new DataApiId(4, "null"));
        for (String millis : new String[]{ "-1", "0", "9", "10", "1672531200000" })
            ids.add(new DataApiId(5, millis));
        int operands = ids.size();
        // the Data API writes none of these: no range has them
        ids.add(new DataApiId(2, "abc"));
        ids.add(new DataApiId(2, "1e400"));
        ids.add(new DataApiId(3, "yes"));
        ids.add(new DataApiId(5, "1.5"));
        ids.add(new DataApiId(9, "9"));
        ids.add(new DataApiId(2, null));
        ids.add(new DataApiId(1, ""));
        ids.add(new DataApiId(4, ""));
        // bytes that are not well-formed UTF-8, which the type of the text accepts
        for (int type : new int[]{ 1, 2, 3, 4, 5, 9 })
            ids.add(new DataApiId(type, "0xc080"));
        ids.add(new DataApiId(5, "0xeda080"));

        for (String options : new String[]{ "", ", 'max_paths': '0'" })
        {
            createTableAndIndex("frozen<tuple<tinyint, text>>",
                                " WITH OPTIONS = {'id_format': 'data_api'" + options + '}');
            for (int i = 0; i < ids.size(); i++)
                execute("INSERT INTO %s (k, doc) VALUES (" + ids.get(i).cql() + ", ?)",
                        "{\"i\":" + i + ",\"even\":" + (i % 2 == 0) + '}');
            refresh();
            for (int i = 0; i < operands; i++)
                checkOperand(ids, ids.get(i));

            DataApiId nine = new DataApiId(2, "9.00");
            DataApiId doc = new DataApiId(1, "doc");
            // a range is flipped into a range, which has the keys of the same type only
            assertIds(ids, id -> id.compare(nine) <= 0, "{'$not': {'_id': {'$gt': " + nine.literal() + "}}}");
            assertIds(ids, id -> id.compare(nine) > 0 && id.compare(new DataApiId(2, "1e15")) < 0,
                      "{'_id': {'$gt': " + nine.literal() + ", '$lt': '(2, ~1e15~)'}}");
            assertIds(ids, id -> id.compare(nine) >= 0 && ids.indexOf(id) % 2 == 0,
                      "{'_id': {'$gte': " + nine.literal() + "}, 'even': true}");
            assertIds(ids, id -> id.compare(nine) < 0 || id.compare(doc) >= 0 || ids.indexOf(id) == 0,
                      "{'$or': [{'_id': {'$lt': " + nine.literal() + "}}, {'_id': {'$gte': " + doc.literal() +
                      "}}, {'i': 0}]}");
            assertIds(ids, id -> id.compare(nine) != 0 && id.compare(doc) != 0,
                      "{'_id': {'$nin': [" + nine.literal() + ", " + doc.literal() + "]}}");
            assertIds(ids, id -> id.equals(doc) || id.equals(new DataApiId(2, "10")),
                      "{'_id': {'$in': [" + doc.literal() + ", '(2, ~10~)', '(2, ~10.00~)']}}");
            assertIds(ids, id -> true, "{'_id': {'$exists': true}}");
            // both bounds, of two types
            assertIds(ids, id -> false, "{'_id': {'$gt': " + nine.literal() + ", '$lt': " + doc.literal() + "}}");

            // on a read by key only the row decides
            assertIds(ids, id -> id.equals(new DataApiId(2, "9")),
                      "{'_id': {'$in': ['(2, ~10~)', '(2, ~9~)'], '$ne': '(2, ~10.0~)'}}");
            assertIds(ids, id -> id.equals(new DataApiId(2, "9")),
                      "{'_id': {'$in': ['(2, ~10~)', '(2, ~9~)'], '$nin': ['(2, ~10.0~)', '(1, ~9~)']}}");

            // the nearest double is that of 0.3: one value, and two keys
            DataApiId near = new DataApiId(2, "0.30000000000000000001");
            DataApiId near3 = new DataApiId(2, "0.3");
            assertIds(ids, id -> false, "{'_id': " + near.literal() + '}');
            assertIds(ids, near3::equals, "{'_id': " + near3.literal() + '}');
            assertIds(ids, id -> !id.equals(near3), "{'_id': {'$ne': " + near.literal() + "}}");
            assertIds(ids, near3::equals, "{'_id': {'$gte': " + near.literal() + ", '$lt': '(2, ~0.4~)'}}");
            assertIds(ids, id -> false, "{'_id': {'$gt': '(2, ~0.29999999999999999999~)', '$lt': '(2, ~0.4~)'}}");

            assertRefusedBound("(4, ~null~)", "null has no order: only equality is accepted, at path 'filter._id.$gt'");
            for (String notAnId : new String[]{ "(2, ~abc~)", "(3, ~yes~)", "(5, ~1.5~)", "(9, ~a~)" })
                assertRefusedBound(notAnId, "Not the partition key of a Data API document");
            assertRefusedBound("(2, ~1e400~)", "Number out of range");
            assertRefusedBound("9", "Not a value of the partition key, of type tuple<tinyint, text>");
        }
    }

    private void checkOperand(List<DataApiId> ids, DataApiId operand) throws Throwable
    {
        String literal = operand.literal();
        assertIds(ids, operand::equals, "{'_id': " + literal + '}');
        assertIds(ids, operand::equals, "{'$not': {'_id': {'$ne': " + literal + "}}}");
        assertIds(ids, id -> id.compare(operand) != 0, "{'_id': {'$ne': " + literal + "}}");
        assertIds(ids, id -> id.compare(operand) != 0, "{'$not': {'_id': " + literal + "}}");
        if (operand.type == 4)
            return;
        assertIds(ids, id -> id.compare(operand) > 0, "{'_id': {'$gt': " + literal + "}}");
        assertIds(ids, id -> id.compare(operand) >= 0, "{'_id': {'$gte': " + literal + "}}");
        assertIds(ids, id -> id.compare(operand) < 0, "{'_id': {'$lt': " + literal + "}}");
        assertIds(ids, id -> id.compare(operand) <= 0, "{'_id': {'$lte': " + literal + "}}");
    }

    private void assertIds(List<DataApiId> ids, Predicate<DataApiId> expected, String filter) throws Throwable
    {
        List<DataApiId> found = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(select("doc"), dataApiFilter(filter)))
        {
            String doc = row.getString("doc");
            found.add(ids.get(Integer.parseInt(doc.substring(5, doc.indexOf(',')))));
        }
        List<DataApiId> matching = new ArrayList<>(ids);
        matching.removeIf(expected.negate());
        assertThat(found).as(filter).containsExactlyInAnyOrderElementsOf(matching);
    }

    private void assertRefusedBound(String key, String message)
    {
        String bound = key.startsWith("(") ? '\'' + key + '\'' : key;
        assertThatThrownBy(() -> execute(select("doc"), dataApiFilter("{'_id': {'$gt': " + bound + "}}")))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining(message);
    }

    /** The quotes of CQL are written as {@code ~}. */
    private static String dataApiFilter(String filter)
    {
        return filter(filter).replace('~', '\'');
    }

    /** The key of a document: the code of the type of the {@code _id}, and its text, or its bytes after {@code 0x}. */
    private static class DataApiId
    {
        final int type;
        final String text;

        DataApiId(int type, String text)
        {
            this.type = type;
            this.text = text;
        }

        String cql()
        {
            String value = text == null ? "null"
                                        : isBytes() ? "blob_as_text(" + text + ')'
                                                    : '\'' + text.replace("'", "''") + '\'';
            return "(" + type + ", " + value + ')';
        }

        String literal()
        {
            return '\'' + cql().replace('\'', '~') + '\'';
        }

        private boolean isBytes()
        {
            return text != null && text.startsWith("0x");
        }

        private byte[] utf8()
        {
            return isBytes() ? Hex.hexToBytes(text.substring(2)) : text.getBytes(UTF_8);
        }

        /** {@code NaN}, which no comparison accepts but {@code !=}, for another type or a text that has no value. */
        double compare(DataApiId other)
        {
            if (type != other.type || text == null)
                return Double.NaN;
            try
            {
                switch (type)
                {
                    case 1:
                        return Arrays.compareUnsigned(utf8(), other.utf8());
                    case 2:
                        // a number that the index does not represent
                        return text.equals("1e400") ? Double.NaN
                                                    : new BigDecimal(text).compareTo(new BigDecimal(other.text));
                    case 3:
                        return text.equals("true") || text.equals("false") ? text.compareTo(other.text) : Double.NaN;
                    case 4:
                        // equal as keys only
                        return text.equals(other.text) ? 0 : Double.NaN;
                    case 5:
                        return Long.compare(Long.parseLong(text), Long.parseLong(other.text));
                    default:
                        return Double.NaN;
                }
            }
            catch (NumberFormatException e)
            {
                return Double.NaN;
            }
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof DataApiId && cql().equals(((DataApiId) other).cql());
        }

        @Override
        public int hashCode()
        {
            return cql().hashCode();
        }

        @Override
        public String toString()
        {
            return cql();
        }
    }

    private Set<Integer> numbers(String filter) throws Throwable
    {
        Set<Integer> keys = new TreeSet<>();
        for (UntypedResultSet.Row row : execute(select("k"), filter(filter)))
            keys.add(row.getInt("k"));
        return keys;
    }

    @Test
    public void testReservedFields() throws Throwable
    {
        new Cases().doc("vector", "{'$vector': [0.1, 0.2], 'a': 1}")
                   .doc("lexical", "{'$lexical': 'red shoes', 'a': 1}")
                   .doc("none", "{'a': 1}")
                   .same("{'$vector': {'$exists': true}}", "vector")
                   .same("{'$vector': {'$exists': false}}", "lexical", "none")
                   .same("{'$vectorize': {'$exists': true}}")
                   .refused("{'$vector': [0.1, 0.2]}", "Only $exists is accepted on this path")
                   .refused("{'$vector': {'$eq': [0.1, 0.2]}}", "Only $exists is accepted on this path")
                   .refused("{'$vectorize': 'red shoes'}", "Only $exists is accepted on this path")
                   .refused("{'$lexical': 'red shoes'}", "Only $exists is accepted on this path")
                   .different("only $match is accepted on $lexical", "{'$lexical': {'$exists': true}}", "lexical")
                   // a collection without lexical search
                   .refused("{'$lexical': {'$match': 'shoes'}}", "No path index with an analyzer has this path")
                   .run();
    }

    /** With the analyzer that the Data API gives to a collection by default, and one of its definitions in JSON. */
    @Test
    public void testLexicalSearch() throws Throwable
    {
        String json = "{\"tokenizer\": {\"name\": \"standard\"}, \"filters\": [{\"name\": \"lowercase\"}, " +
                      "{\"name\": \"stop\"}, {\"name\": \"porterstem\"}, {\"name\": \"asciifolding\"}]}";
        for (String analyzer : new String[]{ "standard", json })
        {
            boolean isStemmed = analyzer.equals(json);
            String[] shoe = isStemmed ? new String[]{ "red", "upper" } : new String[]{ "upper" };
            new Cases().lexical("{'path': '$lexical', 'index_analyzer': '" + analyzer + "'}")
                       .doc("red", "{'$lexical': 'red shoes', 'a': 1}")
                       .doc("blue", "{'$lexical': 'Blue hats and boots', 'a': 1}")
                       .doc("upper", "{'$lexical': 'RED, SHOE!', 'a': 2}")
                       .doc("null", "{'$lexical': null, 'a': 1}")
                       .doc("other", "{'text': 'red shoes', 'a': 1}")
                       .same("{'$lexical': {'$match': 'shoe'}}", shoe)
                       .same("{'$lexical': {'$match': 'Red'}}", "red", "upper")
                       .same("{'$lexical': {'$match': 'shoes red'}, 'a': 1}", "red")
                       .same("{'$or': [{'$lexical': {'$match': 'hats'}}, {'a': 2}]}", "blue", "upper")
                       .same("{'$lexical': {'$match': 'red hats'}}")
                       .same("{'$not': {'$lexical': {'$match': 'red'}}}", "blue", "null", "other")
                       .refused("{'$lexical': 'red shoes'}", "Only $exists is accepted on this path")
                       .refused("{'$lexical': {'$match': 5}}", "Not a string with the words to search")
                       .refused("{'text': {'$match': 'red'}}", "No path index with an analyzer has this path")
                       .run();
        }
    }

    @Test
    public void testLimits() throws Throwable
    {
        StringBuilder values = new StringBuilder("0");
        for (int i = 1; i < 100; i++)
            values.append(", ").append(i);
        StringBuilder conditions = new StringBuilder("'a0': {'$ne': 0}");
        for (int i = 1; i < 64; i++)
            conditions.append(", 'a").append(i).append("': {'$ne': ").append(i).append('}');
        new Cases().doc("one", "{'a': 1}")
                   .doc("other", "{'a': 200}")
                   .same("{'a': {'$in': [" + values + "]}}", "one")
                   .same("{'a': {'$nin': [" + values + "]}}", "other")
                   .refused("{'a': {'$in': [" + values + ", 100]}}", "List of 101 values, more than 100")
                   .refused("{'a': {'$nin': [" + values + ", 100]}}", "List of 101 values, more than 100")
                   .sameAllBut('{' + conditions.toString() + '}')
                   .refused('{' + conditions.toString() + ", 'b': 1}", "More than 64 operators")
                   .differentRefused("$all has no limit on its values", "{'a': {'$all': [" + values + ", 100]}}",
                                     "List of 101 values, more than 100")
                   .same("{'$and': [".repeat(16) + "{'a': 1}" + "]}".repeat(16), "one")
                   .differentRefused("only the number of conditions is limited",
                                     "{'$and': [".repeat(17) + "{'a': 1}" + "]}".repeat(17), "More than 16 nested")
                   .run();
    }

    /** What the Data API does around a filter, asked in CQL. */
    @Test
    public void testAroundTheFilter() throws Throwable
    {
        createTableAndIndex("text", "");
        for (int i = 0; i < 25; i++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", "k" + i, "{\"a\": " + i % 5 + ", \"n\": " + i + '}');
        refresh();
        String filter = "{\"filter\": {\"a\": 3}}";
        Set<String> expected = Sets.newHashSet("k3", "k8", "k13", "k18", "k23");

        assertRows(execute(select("count(*)"), filter), row(5L));
        assertRows(execute(select("count(*)"), "{}"), row(25L));
        assertThat(execute(select("k") + " LIMIT 2", filter).size()).isEqualTo(2);
        for (int pageSize = 1; pageSize <= 3; pageSize++)
        {
            ResultSet pages = executeNetWithPaging(select("k"), pageSize, filter);
            List<String> keys = new ArrayList<>();
            for (Row row : pages)
                keys.add(row.getString("k"));
            assertThat(keys).as("by %d", pageSize).hasSize(5).containsExactlyInAnyOrderElementsOf(expected);
        }

        assertRefused("{\"sort\": {\"n\": 1}}", " LIMIT 5", "Not a sort path of the table", "sort.n");
        assertRefused("{\"skip\": 2}", " LIMIT 5", "Accepted only with a sort by paths", "skip");
        assertRefused("{\"sort\": {\"$vector\": [0.1, 0.2]}}", " LIMIT 5", "does not support vector search",
                      "sort.$vector");
        assertRefused("{\"sort\": {\"$lexical\": \"shoes\"}}", " LIMIT 5",
                      "No path index with an analyzer has this path",
                      "sort.$lexical");
        assertRefused("{\"aggs\": {}}", "", "This release does not support", "aggs");
        for (String function : new String[]{ "json_index_aggs", "json_index_similarity" })
        {
            assertThatThrownBy(() -> execute(select(function + "(doc)"), filter))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Unknown function '" + function + '\'');
        }
    }

    private void assertRefused(String expression, String suffix, String message, String key)
    {
        assertThatThrownBy(() -> execute(select("k") + suffix, expression))
        .as(expression)
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining(message)
        .hasMessageContaining("at path '" + key + '\'');
        assertThatThrownBy(() -> executeNet(select("k") + suffix, expression))
        .isInstanceOf(InvalidQueryException.class);
    }

    /**
     * The Data API reads its own writes. Here a write that is not refreshed is not seen, unless the query waits for it:
     * for the inserts, updates and deletes that ended before it started.
     */
    @Test
    public void testReadYourWrites() throws Throwable
    {
        createTableAndIndex("text", "");
        String now = "{\"filter\": {\"a\": 1}}";
        String waits = "{\"filter\": {\"a\": 1}, \"refresh\": \"wait_for\"}";
        // nothing to wait for
        assertRowsNet(executeNet(select("k"), waits));

        executeNet("INSERT INTO %s (k, doc) VALUES ('a', '{\"a\": 1}')");
        assertRowsNet(executeNet(select("k"), now));
        assertRowsNet(waitingQuery(select("k"), waits), row("a"));
        assertRowsNet(executeNet(select("k"), waits), row("a"));

        executeNet("INSERT INTO %s (k, doc) VALUES ('b', '{\"a\": 1}')");
        assertRowsNet(waitingQuery(select("count(*)"), waits), row(2L));
        executeNet("UPDATE %s SET doc = '{\"a\": 2}' WHERE k = 'a'");
        assertRowsNet(waitingQuery(select("k"), "{\"filter\": {\"a\": 2}, \"refresh\": \"wait_for\"}"), row("a"));
        executeNet("DELETE FROM %s WHERE k = 'b'");
        assertRowsNet(waitingQuery(select("k"), waits));
        // a read by key needs no refresh
        executeNet("INSERT INTO %s (k, doc) VALUES ('c', '{\"a\": 1}')");
        assertRowsNet(executeNet(select("k"), "{\"filter\": {\"_id\": \"c\"}, \"refresh\": \"wait_for\"}"), row("c"));
        assertRowsNet(executeNet(select("k"), now));
        assertRowsNet(executeNet(select("k") + " AND k = 'c'", waits), row("c"));

        assertRefused("{\"filter\": {\"a\": 1}, \"strict\": true}", "", "does not support strict reads", "strict");
    }

    /**
     * What ends the table under a query that waits ends the wait. The client can tell a table that was dropped from one
     * without its index.
     */
    @Test
    public void testTableChangesWhileAQueryWaits() throws Throwable
    {
        String waits = "{\"filter\": {\"a\": 1}, \"refresh\": \"wait_for\"}";
        createTableAndIndex("text", "");
        executeNet("INSERT INTO %s (k, doc) VALUES ('a', '{\"a\": 1}')");
        ResultSetFuture answer = parkedQuery(select("k"), waits);
        executeNet("TRUNCATE %s");
        refresh();
        assertRowsNet(answer.get(1, TimeUnit.MINUTES));

        executeNet("INSERT INTO %s (k, doc) VALUES ('a', '{\"a\": 1}')");
        ResultSetFuture dropped = parkedQuery(select("k"), waits);
        dropIndex("DROP INDEX %s." + indexName);
        assertFails(dropped, RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(RefreshScheduler.node().waits()).isZero();

        createTableAndIndex("text", "");
        executeNet("INSERT INTO %s (k, doc) VALUES ('a', '{\"a\": 1}')");
        dropped = parkedQuery(select("k"), waits);
        dropTable("DROP TABLE %s");
        assertFails(dropped, RequestFailureReason.UNKNOWN_TABLE);
        assertThat(RefreshScheduler.node().waits()).isZero();
    }

    @Test
    public void testTooManyQueriesWait() throws Throwable
    {
        createTableAndIndex("text", "");
        executeNet("INSERT INTO %s (k, doc) VALUES ('a', '{\"a\": 1}')");
        int maxWaits = settings().refresh_wait_max_requests;
        settings().refresh_wait_max_requests = 0;
        try
        {
            assertThatThrownBy(() -> executeNet(select("k"), "{\"filter\": {\"a\": 1}, \"refresh\": \"wait_for\"}"))
            .isInstanceOfSatisfying(ReadFailureException.class,
                                    e -> assertThat(e.getFailuresMap().values())
                                         .containsOnly(RequestFailureReason.INDEX_OVERLOADED.codeForNativeProtocol()));
        }
        finally
        {
            settings().refresh_wait_max_requests = maxWaits;
        }
    }

    private static void assertFails(ResultSetFuture answer, RequestFailureReason reason)
    {
        assertThatThrownBy(answer::getUninterruptibly)
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.getFailuresMap().values())
                                     .containsOnly(reason.codeForNativeProtocol()));
    }

    private ResultSetFuture parkedQuery(String query, String expression)
    {
        ResultSetFuture answer = sessionNet().executeAsync(formatQuery(query), expression);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> RefreshScheduler.node().waits() == 1);
        assertThat(answer.isDone()).isFalse();
        return answer;
    }

    /** @return the answer of a query that waits until the shards are refreshed, which the timer of the test does not do */
    private ResultSet waitingQuery(String query, String expression) throws Exception
    {
        ResultSetFuture answer = parkedQuery(query, expression);
        refresh();
        assertThat(RefreshScheduler.node().waits()).isZero();
        return answer.get(1, TimeUnit.MINUTES);
    }

    /** The index alone has it. */
    @Test
    public void testHasValue() throws Throwable
    {
        String unknown = "an unknown operator";
        new Cases()
               .options("", " WITH OPTIONS = {'value_paths': 'm'}",
                        " WITH OPTIONS = {'max_paths': '0', 'value_paths': 'm'}")
               .doc("five", "{'m': {'x': 5}}")
               .doc("decimal", "{'m': {'x': 1, 'y': 5.0}}")
               .doc("scalar", "{'m': 5}")
               .doc("array", "{'m': [5]}")
               .doc("deep", "{'m': {'x': {'y': 5}}}")
               .doc("list", "{'m': {'x': [5]}}")
               .doc("null", "{'m': {'x': null}}")
               .doc("long", "{'m': {'x': '" + "p".repeat(2000) + "'}}")
               .doc("empty", "{'m': {}}")
               .doc("missing", "{}")
               .different(unknown, "{'m': {'$hasValue': 5}}", "five", "decimal")
               .different(unknown, "{'m': {'$hasValue': [5]}}", "list")
               .different(unknown, "{'m': {'$hasValue': {'y': 5}}}", "deep")
               .different(unknown, "{'m': {'$hasValue': null}}", "null")
               .different(unknown, "{'m': {'$hasValue': '" + "p".repeat(2000) + "'}}", "long")
               .different(unknown, "{'m': {'$hasValue': '" + "p".repeat(1999) + "q'}}")
               .different(unknown, "{'$not': {'m': {'$hasValue': 5}}}", "scalar", "array", "deep", "list", "null",
                          "long", "empty", "missing")
               .refused("{'_id': {'$hasValue': 5}}", "The operator is not accepted on _id")
               .run();
    }
}
