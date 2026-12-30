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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.slf4j.LoggerFactory;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A row on which the code of the index fails unexpectedly does not fail the index, nor the queries that read it.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = {
        @BMRule(name = "document of a bad row",
                targetClass = "org.apache.cassandra.index.json.document.DocumentBuilder",
                targetMethod = "document",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.failsToIndex($3)",
                action = "throw new java.lang.IllegalStateException(\"injected\")"),
        @BMRule(name = "error of the document of a bad row",
                targetClass = "org.apache.cassandra.index.json.document.DocumentBuilder",
                targetMethod = "document",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.breaksTheShard($3)",
                action = "throw new java.lang.LinkageError(\"injected\")"),
        @BMRule(name = "document of a bad row that is too much for the stack",
                targetClass = "org.apache.cassandra.index.json.document.DocumentBuilder",
                targetMethod = "document",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.overflows($3)",
                action = "throw new java.lang.StackOverflowError(\"injected\")"),
        @BMRule(name = "analysis of a bad text",
                targetClass = "org.apache.cassandra.index.json.engine.LuceneTextAnalyzer",
                targetMethod = "analyze(org.apache.cassandra.index.json.engine.LuceneTextAnalyzer$Analysis, " +
                               "java.lang.String)",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.failsToAnalyze($2)",
                action = "throw new java.lang.StackOverflowError(\"injected\")"),
        @BMRule(name = "analysis that breaks the node",
                targetClass = "org.apache.cassandra.index.json.engine.LuceneTextAnalyzer",
                targetMethod = "analyze(org.apache.cassandra.index.json.engine.LuceneTextAnalyzer$Analysis, " +
                               "java.lang.String)",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.breaksTheAnalysis($2)",
                action = "throw new java.lang.InternalError(\"injected\")"),
        @BMRule(name = "a row of a sort that comes too late",
                targetClass = "org.apache.cassandra.index.json.read.SortCoordinator",
                targetMethod = "position",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.isLate()",
                action = "org.apache.cassandra.index.json.JsonIndexBadRowTest.endTheTime()"),
        @BMRule(name = "filter on a bad row",
                targetClass = "org.apache.cassandra.index.json.matcher.JsonMatcher",
                targetMethod = "matches",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.failsToMatch($2)",
                action = "throw new java.lang.IllegalStateException(\"injected\")"),
        @BMRule(name = "sort of a bad row",
                targetClass = "org.apache.cassandra.index.json.document.DocumentSort",
                targetMethod = "position",
                targetLocation = FaultPointRule.AT_ENTRY,
                condition = "org.apache.cassandra.index.json.JsonIndexBadRowTest.failsToSort($3)",
                action = "throw new java.lang.IllegalStateException(\"injected\")")
})
public class JsonIndexBadRowTest extends CQLTester
{
    private static final String BAD = "{\"a\": 1, \"bad\": true}";
    private static final String GOOD = "{\"a\": 1}";

    private static volatile boolean failsToIndex;
    private static volatile boolean failsToMatch;
    private static volatile boolean failsToSort;
    private static volatile boolean breaksTheShard;
    private static volatile boolean overflows;
    private static volatile boolean failsToAnalyze;
    private static volatile boolean breaksTheAnalysis;
    private static volatile boolean isLate;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private long timeout;

    @BeforeClass
    public static void connect()
    {
        requireNetwork();
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        timeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
    }

    @After
    public void restore()
    {
        failsToIndex = false;
        failsToMatch = false;
        failsToSort = false;
        breaksTheShard = false;
        overflows = false;
        failsToAnalyze = false;
        breaksTheAnalysis = false;
        isLate = false;
        DatabaseDescriptor.setRangeRpcTimeout(timeout);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    /** Called by a rule. */
    public static boolean failsToIndex(ByteBuffer document)
    {
        return failsToIndex && isBad(document);
    }

    /** Called by a rule. */
    public static boolean failsToMatch(ByteBuffer document)
    {
        return failsToMatch && isBad(document);
    }

    /** Called by a rule. */
    public static boolean failsToSort(ByteBuffer document)
    {
        return failsToSort && isBad(document);
    }

    /** Called by a rule. */
    public static boolean breaksTheShard(ByteBuffer document)
    {
        return breaksTheShard && isBad(document);
    }

    /** Called by a rule. */
    public static boolean overflows(ByteBuffer document)
    {
        return overflows && isBad(document);
    }

    /** Called by a rule. */
    public static boolean failsToAnalyze(String text)
    {
        return failsToAnalyze && text.contains("bad");
    }

    /** Called by a rule. */
    public static boolean breaksTheAnalysis(String text)
    {
        return breaksTheAnalysis && text.contains("bad");
    }

    /** Called by a rule. */
    public static boolean isLate()
    {
        return isLate;
    }

    /** Called by a rule. */
    public static void endTheTime()
    {
        DatabaseDescriptor.setRangeRpcTimeout(1);
    }

    private static boolean isBad(ByteBuffer document)
    {
        return document != null && UTF_8.decode(document.duplicate()).toString().equals(BAD);
    }

    @Test
    public void testBadRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        failsToIndex = true;
        insert(1, GOOD);
        insert(2, BAD);
        insert(3, GOOD);
        JsonIndex index = createJsonIndex("i");
        assertThat(index.lifecycle().shards().rejectedDocuments()).isEqualTo(1);

        insert(4, BAD);
        insert(5, GOOD);
        // each query reads the rows of the rejected documents
        assertKeys("{\"a\": 1}", 1, 2, 3, 4, 5);
        assertKeys("{\"bad\": true}", 2, 4);
        assertKeys("{\"a\": 2}");
        assertThat(index.lifecycle().shards().rejectedDocuments()).isEqualTo(2);
        assertThat(index.reads().metrics().matchFailures.getCount()).isZero();

        // such a row matches nothing
        failsToMatch = true;
        assertKeys("{\"a\": 1}", 1, 3, 5);
        assertThat(index.reads().metrics().matchFailures.getCount()).isEqualTo(2);
        assertKeys("{\"a\": {\"$ne\": 2}}", 1, 3, 5);
        String byKey = "SELECT k FROM %s WHERE k = ? AND expr(i, '{\"filter\": {\"a\": 1}}')";
        assertRowsNet(executeNet(byKey, 2));
        assertRowsNet(executeNet(byKey, 3), row(3));

        // a write takes the place of a rejected document
        failsToMatch = false;
        failsToIndex = false;
        insert(2, BAD);
        insert(4, "{\"a\": 2}");
        assertKeys("{\"a\": 1}", 1, 2, 3, 5);
        assertKeys("{\"a\": 2}", 4);
        assertThat(index.lifecycle().shards().rejectedDocuments()).isEqualTo(2);
        assertThat(hasFailedShard(index)).isFalse();
        assertThat(index.status().failure()).isNull();
    }

    @Test
    public void testDocumentThatIsTooMuchForTheStack() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("i");
        overflows = true;
        insert(1, GOOD);
        insert(2, BAD);
        insert(3, GOOD);
        assertKeys("{\"a\": 1}", 1, 2, 3);
        assertThat(index.lifecycle().shards().rejectedDocuments()).isEqualTo(1);
        assertThat(hasFailedShard(index)).isFalse();
    }

    /**
     * The text of a row on which an analyzer fails is lost for the index only: the other conditions find the row, and
     * those on its words fail, as long as the analyzer does.
     */
    @Test
    public void testAnalyzerThatFails() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("i");
        createJsonIndex("words", " WITH OPTIONS = {'path': 't', 'index_analyzer': 'standard'}");
        String good = "{\"t\": {\"$match\": \"good\"}}";
        failsToAnalyze = true;
        String key = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(2)).toString();
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        root.addAppender(log);
        try
        {
            insert(1, "{\"a\": 1, \"t\": \"good\"}");
            insert(2, "{\"a\": 1, \"t\": \"good or bad\"}");
            insert(3, "{\"a\": 1, \"t\": \"other\"}");
            assertKeys("{\"a\": 1}", 1, 2, 3);
            for (String filter : List.of(good, "{\"$not\": " + good + '}'))
                assertThatThrownBy(() -> assertKeys(filter)).as(filter).isInstanceOf(ReadFailureException.class);
            String byKey = "SELECT k FROM %s WHERE k = ? AND expr(i, '{\"filter\": " + good + "}')";
            assertRowsNet(executeNet(byKey, 1), row(1));
            assertThatThrownBy(() -> executeNet(byKey, 2)).isInstanceOf(ReadFailureException.class);
        }
        finally
        {
            root.detachAppender(log);
        }
        List<String> errors = new ArrayList<>();
        for (ILoggingEvent event : List.copyOf(log.list))
        {
            if (event.getLevel() == Level.ERROR)
                errors.add(event.getFormattedMessage());
        }
        // once each, with the row and the index to look at
        String path = currentTableMetadata() + ".words";
        assertThat(errors)
        .filteredOn(error -> error.contains("The path index " + path + " lacks words of the document of " +
                                            "00000002@")).hasSize(1);
        assertThat(errors)
        .filteredOn(error -> error.contains("Every $match and every sort by score on the path index " + path +
                                          " that reads the row of " +
                                            key + " fails until")).hasSize(1);
        // for the reads too, as a failure that is expected and not as a defect of the node
        assertThat(errors).anyMatch(error -> error.startsWith("TextNotAnalyzedException: ") &&
                                             error.contains("the path index " + path + " failed on the text of a row"));
        assertThatThrownBy(() -> assertKeys("{\"t\": {\"$match\": \"bad\"}}"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("The query analyzer of the path index on 't' fails on the text");
        assertThat(hasFailedShard(index)).isFalse();
        assertThat(index.lifecycle().shards().rejectedDocuments()).isZero();
        assertThat(index.reads().metrics().matchFailures.getCount()).isZero();
        assertThat(index.lifecycle().shards().analysisCutDocuments()).isZero();
        index.lifecycle().shards().refreshPlaceholders().get(1, TimeUnit.MINUTES);
        assertThat(index.lifecycle().shards().analysisCutDocuments()).isEqualTo(1);

        failsToAnalyze = false;
        assertKeys(good, 1, 2);
        assertKeys("{\"$not\": " + good + '}', 3);
        assertKeys("{\"t\": {\"$match\": \"bad\"}}", 2);
    }

    /** A failure that may have nothing to do with the text fails the shard. */
    @Test
    public void testAnalysisThatBreaksTheNode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("i");
        createJsonIndex("words", " WITH OPTIONS = {'path': 't', 'index_analyzer': 'standard'}");
        breaksTheAnalysis = true;
        insert(1, "{\"a\": 1, \"t\": \"bad\"}");
        assertThatThrownBy(() -> assertKeys("{\"a\": 1}", 1)).isInstanceOf(ReadFailureException.class);
        assertThat(hasFailedShard(index)).isTrue();
    }

    /** The coordinator does not look at a row of a sort after the time of the statement. */
    @Test
    public void testSortThatEndsAtItsTime() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createJsonIndex("sorted", " WITH OPTIONS = {'sort_paths': 'n'}");
        insert(1, "{\"n\": 5}");
        String query = "SELECT k FROM %s " +
                       "WHERE expr(sorted, '{\"sort\": {\"n\": 1}, \"refresh\": \"wait_for\"}') LIMIT 5";
        assertRowsNet(executeNet(query), row(1));
        isLate = true;
        assertThatThrownBy(() -> executeNet(query)).isInstanceOf(ReadTimeoutException.class);
    }

    /** A filter on a row read by its key has a time to end, that of a range read. */
    @Test
    public void testFilterThatTakesTooLong() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createJsonIndex("i");
        createJsonIndex("words", " WITH OPTIONS = {'path': 't', 'index_analyzer': 'english'}");
        insert(1, "{\"t\": \"" + "running ".repeat(300_000) + "\"}");
        String query = "SELECT k FROM %s WHERE k = 1 AND expr(i, '{\"filter\": {\"t\": {\"$match\": \"x\"}}}')";
        assertRowsNet(executeNet(query));
        DatabaseDescriptor.setRangeRpcTimeout(1);
        assertThatThrownBy(() -> executeNet(query)).isInstanceOf(ReadTimeoutException.class);
    }

    /** The coordinator computes where the row is now. */
    @Test
    public void testSortThatFailsOnARow() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("sorted", " WITH OPTIONS = {'sort_paths': 'n'}");
        insert(1, "{\"n\": 5}");
        insert(2, BAD);
        insert(3, "{\"n\": 4}");
        String query = "SELECT k FROM %s " +
                       "WHERE expr(sorted, '{\"sort\": {\"n\": 1}, \"refresh\": \"wait_for\"}') LIMIT 5";
        assertRowsNet(executeNet(query), row(2), row(3), row(1));
        failsToSort = true;
        assertRowsNet(executeNet(query), row(3), row(1));
        assertThat(index.reads().metrics().matchFailures.getCount()).isEqualTo(1);
    }

    @Test
    public void testErrorFailsTheShard() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("broken");
        breaksTheShard = true;
        insert(1, BAD);
        // this query waits for the write
        assertThatThrownBy(() -> executeNet("SELECT k FROM %s WHERE expr(broken, ?)",
                                            "{\"filter\": {\"a\": 1}, \"refresh\": \"wait_for\"}"))
            .isInstanceOf(ReadFailureException.class);
        assertThat(hasFailedShard(index)).isTrue();
        assertThat(index.lifecycle().shards().rejectedDocuments()).isZero();
    }

    private JsonIndex createJsonIndex(String name) throws Throwable
    {
        return createJsonIndex(name, "");
    }

    private JsonIndex createJsonIndex(String name, String options) throws Throwable
    {
        createIndexAsync("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex'" + options);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                          KEYSPACE, name)
                               == Index.Status.BUILD_SUCCEEDED);
        return (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
    }

    private static boolean hasFailedShard(JsonIndex index)
    {
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            if (queue.hasFailed())
                return true;
        return false;
    }

    private void insert(int key, String document) throws Throwable
    {
        executeNet("INSERT INTO %s (k, doc) VALUES (?, ?)", key, document);
    }

    private void assertKeys(String filter, Integer... keys) throws Throwable
    {
        List<Integer> found = new ArrayList<>();
        for (Row row : executeNet("SELECT k FROM %s WHERE expr(i, ?)",
                                  "{\"filter\": " + filter + ", \"refresh\": \"wait_for\"}"))
            found.add(row.getInt("k"));
        assertThat(found).containsExactlyInAnyOrder(keys);
    }
}
