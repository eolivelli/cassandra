/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.index;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.assertj.core.api.Assertions;
import org.junit.Assume;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Assert;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.Ticker;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.QueryValidationException;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.restrictions.IndexRestrictions;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ColumnFamilyStore.FlushReason;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.internal.CassandraIndex;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_INDEXES_ON_FULL_PRIMARY_KEYS;
import static org.apache.cassandra.cql3.statements.schema.IndexTarget.CUSTOM_INDEX_OPTION_NAME;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class CustomIndexTest extends CQLTester
{
    @Test
    public void testInsertsOnCfsBackedIndex() throws Throwable
    {
        // test to ensure that we don't deadlock when flushing CFS backed custom indexers
        // see CASSANDRA-10181
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'org.apache.cassandra.index.internal.CustomCassandraIndex'");

        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", 0, 0, 0, 2);
        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", 0, 1, 0, 1);
        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", 0, 2, 0, 0);
    }

    @Test
    public void testTruncateWithNonCfsCustomIndex() throws Throwable
    {
        // deadlocks and times out the test in the face of the synchronisation
        // issues described in the comments on CASSANDRA-9669
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a))");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'org.apache.cassandra.index.StubIndex'");
        execute("INSERT INTO %s (a, b, c) VALUES (?, ?, ?)", 0, 1, 2);
        getCurrentColumnFamilyStore().truncateBlocking();
    }

    @Test
    public void indexControlsIfIncludedInBuildOnNewSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, PRIMARY KEY (a))");
        String toInclude = "include";
        String toExclude = "exclude";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(b) USING '%s'",
                                  toInclude, IndexIncludedInBuild.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(b) USING '%s'",
                                  toExclude, IndexExcludedFromBuild.class.getName()));

        execute("INSERT INTO %s (a, b) VALUES (?, ?)", 0, 0);
        execute("INSERT INTO %s (a, b) VALUES (?, ?)", 1, 1);
        execute("INSERT INTO %s (a, b) VALUES (?, ?)", 2, 2);
        flush();

        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;
        IndexIncludedInBuild included = (IndexIncludedInBuild) indexManager.getIndexByName(toInclude);
        included.reset();
        assertTrue(included.rowsInserted.isEmpty());

        IndexExcludedFromBuild excluded = (IndexExcludedFromBuild) indexManager.getIndexByName(toExclude);
        excluded.reset();
        assertTrue(excluded.rowsInserted.isEmpty());

        indexManager.rebuildIndexesBlocking(Sets.newHashSet(toInclude, toExclude));

        assertEquals(3, included.rowsInserted.size());
        assertTrue(excluded.rowsInserted.isEmpty());
    }

    @Test
    public void indexReceivesWriteTimeDeletionsCorrectly() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b, c))");
        String indexName = "test_index";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(d) USING '%s'",
                                  indexName, StubIndex.class.getName()));

        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", 0, 0, 0, 0);
        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", 0, 0, 1, 1);
        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", 0, 0, 2, 2);
        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", 0, 1, 3, 3);

        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;
        StubIndex index = (StubIndex) indexManager.getIndexByName(indexName);
        assertEquals(4, index.rowsInserted.size());
        assertTrue(index.partitionDeletions.isEmpty());
        assertTrue(index.rangeTombstones.isEmpty());

        execute("DELETE FROM %s WHERE a=0 AND b=0");
        assertTrue(index.partitionDeletions.isEmpty());
        assertEquals(1, index.rangeTombstones.size());

        execute("DELETE FROM %s WHERE a=0");
        assertEquals(1, index.partitionDeletions.size());
        assertEquals(1, index.rangeTombstones.size());
    }

    @Test
    public void nonCustomIndexesRequireExactlyOneTargetColumn() throws Throwable
    {
        Util.assumeLegacySecondaryIndex();

        createTable("CREATE TABLE %s(k int, c int, v1 int, v2 int, PRIMARY KEY (k,c))");

        assertInvalidMessage("Only CUSTOM indexes support multiple columns", "CREATE INDEX multi_idx on %s(v1,v2)");
        assertInvalidMessage("Only CUSTOM indexes can be created without specifying a target column",
                             "CREATE INDEX no_targets on %s()");

        createIndex(String.format("CREATE CUSTOM INDEX multi_idx ON %%s(v1, v2) USING '%s'", StubIndex.class.getName()));
        assertIndexCreated("multi_idx", "v1", "v2");
    }

    @Test
    public void rejectDuplicateColumnsInTargetList() throws Throwable
    {
        createTable("CREATE TABLE %s(k int, c int, v1 int, v2 int, PRIMARY KEY (k,c))");

        assertInvalidMessage("Duplicate column 'v1' in index target list",
                             String.format("CREATE CUSTOM INDEX ON %%s(v1, v1) USING '%s'",
                                           StubIndex.class.getName()));

        assertInvalidMessage("Duplicate column 'v1' in index target list",
                             String.format("CREATE CUSTOM INDEX ON %%s(v1, v1, c, c) USING '%s'",
                                           StubIndex.class.getName()));
    }

    @Test
    public void requireFullQualifierForFrozenCollectionTargets() throws Throwable
    {
        // this is really just to prove that we require the full modifier on frozen collection
        // targets whether the index is multicolumn or not
        createTable("CREATE TABLE %s(" +
                    " k int," +
                    " c int," +
                    " fmap frozen<map<int, text>>," +
                    " flist frozen<list<int>>," +
                    " fset frozen<set<int>>," +
                    " PRIMARY KEY(k,c))");

        assertInvalidMessage("Cannot create keys() index on frozen column fmap. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, keys(fmap)) USING'%s'",
                                           StubIndex.class.getName()));
        assertInvalidMessage("Cannot create entries() index on frozen column fmap. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, entries(fmap)) USING'%s'",
                                           StubIndex.class.getName()));
        assertInvalidMessage("Cannot create values() index on frozen column fmap. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, fmap) USING'%s'", StubIndex.class.getName()));

        assertInvalidMessage("Cannot create keys() index on frozen column flist. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, keys(flist)) USING'%s'",
                                           StubIndex.class.getName()));
        assertInvalidMessage("Cannot create entries() index on frozen column flist. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, entries(flist)) USING'%s'",
                                           StubIndex.class.getName()));
        assertInvalidMessage("Cannot create values() index on frozen column flist. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, flist) USING'%s'", StubIndex.class.getName()));

        assertInvalidMessage("Cannot create keys() index on frozen column fset. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, keys(fset)) USING'%s'",
                                           StubIndex.class.getName()));
        assertInvalidMessage("Cannot create entries() index on frozen column fset. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, entries(fset)) USING'%s'",
                                           StubIndex.class.getName()));
        assertInvalidMessage("Cannot create values() index on frozen column fset. " +
                             "Frozen collections are immutable and must be fully indexed",
                             String.format("CREATE CUSTOM INDEX ON %%s(c, fset) USING'%s'", StubIndex.class.getName()));

        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, full(fmap)) USING'%s'", StubIndex.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, full(flist)) USING'%s'", StubIndex.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, full(fset)) USING'%s'", StubIndex.class.getName()));
    }

    @Test
    public void defaultIndexNameContainsTargetColumns()
    {
        createTable("CREATE TABLE %s(k int, c int, v1 int, v2 int, PRIMARY KEY(k,c))");

        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v1, v2) USING '%s'", StubIndex.class.getName()));
        assertEquals(1, getCurrentColumnFamilyStore().metadata().indexes.size());
        assertIndexCreated(currentTable() + "_idx", "v1", "v2");

        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, v1, v2) USING '%s'", StubIndex.class.getName()));
        assertEquals(2, getCurrentColumnFamilyStore().metadata().indexes.size());
        assertIndexCreated(currentTable() + "_idx_1", "c", "v1", "v2");

        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, v2) USING '%s'", StubIndex.class.getName()));
        assertEquals(3, getCurrentColumnFamilyStore().metadata().indexes.size());
        assertIndexCreated(currentTable() + "_idx_2", "c", "v2");

        // duplicate the previous index with some additional options and check the name is generated as expected
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, v2) USING '%s' WITH OPTIONS = {'foo':'bar'}",
                                  StubIndex.class.getName()));
        assertEquals(4, getCurrentColumnFamilyStore().metadata().indexes.size());
        Map<String, String> options = new HashMap<>();
        options.put("foo", "bar");
        assertIndexCreated(currentTable() + "_idx_3", options, "c", "v2");
    }

    @Test
    public void createMultiColumnIndexes()
    {
        // smoke test for various permutations of multicolumn indexes
        createTable("CREATE TABLE %s (" +
                    " pk1 int," +
                    " pk2 int," +
                    " c1 int," +
                    " c2 int," +
                    " v1 int," +
                    " v2 int," +
                    " mval map<text, int>," +
                    " lval list<int>," +
                    " sval set<int>," +
                    " fmap frozen<map<text,int>>," +
                    " flist frozen<list<int>>," +
                    " fset frozen<set<int>>," +
                    " PRIMARY KEY ((pk1, pk2), c1, c2))");

        testCreateIndex("idx_1", "pk1", "pk2");
        testCreateIndex("idx_2", "pk1", "c1");
        testCreateIndex("idx_3", "pk1", "c2");
        testCreateIndex("idx_4", "c1", "c2");
        testCreateIndex("idx_5", "c2", "v1");
        testCreateIndex("idx_6", "v1", "v2");
        testCreateIndex("idx_7", "pk2", "c2", "v2");

        createIndex(String.format("CREATE CUSTOM INDEX idx_8 ON %%s(" +
                                  "  pk1, c1, v1, values(mval), values(sval), values(lval)" +
                                  ") USING '%s'",
                                  StubIndex.class.getName()));
        assertIndexCreated("idx_8",
                           new HashMap<>(),
                           ImmutableList.of(indexTarget("pk1", IndexTarget.Type.SIMPLE),
                                            indexTarget("c1", IndexTarget.Type.SIMPLE),
                                            indexTarget("v1", IndexTarget.Type.SIMPLE),
                                            indexTarget("mval", IndexTarget.Type.VALUES),
                                            indexTarget("sval", IndexTarget.Type.VALUES),
                                            indexTarget("lval", IndexTarget.Type.VALUES)));

        createIndex(String.format("CREATE CUSTOM INDEX inc_frozen ON %%s(" +
                                  "  pk2, c2, v2, full(fmap), full(fset), full(flist)" +
                                  ") USING '%s'",
                                  StubIndex.class.getName()));
        assertIndexCreated("inc_frozen",
                           new HashMap<>(),
                           ImmutableList.of(indexTarget("pk2", IndexTarget.Type.SIMPLE),
                                            indexTarget("c2", IndexTarget.Type.SIMPLE),
                                            indexTarget("v2", IndexTarget.Type.SIMPLE),
                                            indexTarget("fmap", IndexTarget.Type.FULL),
                                            indexTarget("fset", IndexTarget.Type.FULL),
                                            indexTarget("flist", IndexTarget.Type.FULL)));

        createIndex(String.format("CREATE CUSTOM INDEX all_teh_things ON %%s(" +
                                  "  pk1, pk2, c1, c2, v1, v2, keys(mval), lval, sval, full(fmap), full(fset), full(flist)" +
                                  ") USING '%s'",
                                  StubIndex.class.getName()));
        assertIndexCreated("all_teh_things",
                           new HashMap<>(),
                           ImmutableList.of(indexTarget("pk1", IndexTarget.Type.SIMPLE),
                                            indexTarget("pk2", IndexTarget.Type.SIMPLE),
                                            indexTarget("c1", IndexTarget.Type.SIMPLE),
                                            indexTarget("c2", IndexTarget.Type.SIMPLE),
                                            indexTarget("v1", IndexTarget.Type.SIMPLE),
                                            indexTarget("v2", IndexTarget.Type.SIMPLE),
                                            indexTarget("mval", IndexTarget.Type.KEYS),
                                            indexTarget("lval", IndexTarget.Type.VALUES),
                                            indexTarget("sval", IndexTarget.Type.VALUES),
                                            indexTarget("fmap", IndexTarget.Type.FULL),
                                            indexTarget("fset", IndexTarget.Type.FULL),
                                            indexTarget("flist", IndexTarget.Type.FULL)));
    }

    @Test
    public void createMultiColumnIndexIncludingUserTypeColumn()
    {
        String myType = KEYSPACE + '.' + createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v1 int, v2 frozen<" + myType + ">)");
        testCreateIndex("udt_idx", "v1", "v2");
    }

    @Test
    public void createIndexWithoutTargets() throws Throwable
    {
        Assume.assumeTrue("Test does not work with different default secondary index",
                          DatabaseDescriptor.getDefaultSecondaryIndex().equals(CassandraIndex.NAME));
        createTable("CREATE TABLE %s(k int, c int, v1 int, v2 int, PRIMARY KEY(k,c))");
        // only allowed for CUSTOM indexes
        assertInvalidMessage("Only CUSTOM indexes can be created without specifying a target column",
                             "CREATE INDEX ON %s()");

        // parentheses are mandatory
        assertInvalidSyntax("CREATE CUSTOM INDEX ON %%s USING '%s'", StubIndex.class.getName());
        createIndex(String.format("CREATE CUSTOM INDEX no_targets ON %%s() USING '%s'", StubIndex.class.getName()));
        assertIndexCreated("no_targets", new HashMap<>());
    }

    @Test
    public void testCustomIndexExpressionSyntax() throws Throwable
    {
        Object[] row = row(0, 0, 0, 0);
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_custom_index";
        execute("INSERT INTO %s (a, b, c, d) VALUES (?, ?, ?, ?)", row);


        assertInvalidMessage(String.format(IndexRestrictions.INDEX_NOT_FOUND, indexName, currentTableMetadata().toString()),
                             String.format("SELECT * FROM %%s WHERE expr(%s, 'foo bar baz')", indexName));

        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, ColumnTargetedIndex.class.getName()));

        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  String.format(IndexRestrictions.INDEX_NOT_FOUND, "no_such_index", currentTableMetadata().toString()),
                                  QueryValidationException.class,
                                  "SELECT * FROM %s WHERE expr(no_such_index, 'foo bar baz ')");

        // simple case
        assertRows(execute(String.format("SELECT * FROM %%s WHERE expr(%s, 'foo bar baz')", indexName)), row);
        assertRows(execute(String.format("SELECT * FROM %%s WHERE expr(\"%s\", 'foo bar baz')", indexName)), row);
        assertRows(execute(String.format("SELECT * FROM %%s WHERE expr(%s, $$foo \" ~~~ bar Baz$$)", indexName)), row);

        // multiple expressions on the same index
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  IndexRestrictions.MULTIPLE_EXPRESSIONS,
                                  QueryValidationException.class,
                                  String.format("SELECT * FROM %%s WHERE expr(%1$s, 'foo') AND expr(%1$s, 'bar')",
                                                indexName));

        // multiple expressions on different indexes
        createIndex(String.format("CREATE CUSTOM INDEX other_custom_index ON %%s(d) USING '%s'", ColumnTargetedIndex.class.getName()));
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  IndexRestrictions.MULTIPLE_EXPRESSIONS,
                                  QueryValidationException.class,
                                  String.format("SELECT * FROM %%s WHERE expr(%s, 'foo') AND expr(other_custom_index, 'bar')",
                                                indexName));

        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE,
                                  QueryValidationException.class,
                                  String.format("SELECT * FROM %%s WHERE expr(%s, 'foo') AND d=0", indexName));
        assertRows(execute(String.format("SELECT * FROM %%s WHERE expr(%s, 'foo') AND d=0 ALLOW FILTERING", indexName)), row);
    }

    @Test
    public void createViewAsksEveryIndexOfTheTable() throws Throwable
    {
        requireNetwork(); // a view is built only once the storage service is initialized
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        List<StubIndex> indexes = createChangeValidatingIndexes();
        TableMetadata table = currentTableMetadata();
        String query = " %s AS SELECT * FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)";

        for (StubIndex index : indexes)
            index.reset();
        createView("admitted_view", "CREATE MATERIALIZED VIEW" + query);
        for (StubIndex index : indexes)
            assertEquals(ImmutableList.of(ImmutableList.of(table)), index.calls.to("validateCreateView"));

        // nothing is created, so nothing is asked
        for (StubIndex index : indexes)
            index.reset();
        schemaChange(String.format("CREATE MATERIALIZED VIEW IF NOT EXISTS" + query,
                                   KEYSPACE + ".admitted_view", KEYSPACE + '.' + currentTable()));
        for (StubIndex index : indexes)
            assertEquals(ImmutableList.of(), index.calls.to("validateCreateView"));

        String refusedView = String.format("CREATE MATERIALIZED VIEW" + query,
                                           KEYSPACE + ".refused_view", KEYSPACE + '.' + currentTable());
        assertRefusedByIndex(refusedView);
        assertNull(Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable("refused_view"));
    }

    @Test
    public void alterTableOptionsAsksEveryIndexOfTheTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        List<StubIndex> indexes = createChangeValidatingIndexes();
        TableMetadata before = currentTableMetadata();

        for (StubIndex index : indexes)
            index.reset();
        alterTable("ALTER TABLE %s WITH memtable = 'test_fullname'");
        TableMetadata after = currentTableMetadata();
        assertEquals("test_fullname", after.params.memtable.configurationKey());
        for (StubIndex index : indexes)
            assertEquals(ImmutableList.of(ImmutableList.of(before, after)), index.calls.to("validateAlterTable"));

        assertRefusedByIndex(formatQuery("ALTER TABLE %s WITH memtable = 'skiplist'"));
        assertEquals(after, currentTableMetadata());

        // whatever the option
        for (StubIndex index : indexes)
            index.reset();
        alterTable("ALTER TABLE %s WITH comment = 'changed'");
        for (StubIndex index : indexes)
            assertEquals(ImmutableList.of(ImmutableList.of(after, currentTableMetadata())), index.calls.to("validateAlterTable"));

        // only the options of the table are asked for
        for (StubIndex index : indexes)
            index.reset();
        alterTable("ALTER TABLE %s ADD w int");
        alterTable("ALTER TABLE %s RENAME k TO id");
        alterTable("ALTER TABLE %s DROP w");
        boolean masking = DatabaseDescriptor.getDynamicDataMaskingEnabled();
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        try
        {
            alterTable("ALTER TABLE %s ALTER v MASKED WITH DEFAULT");
            alterTable("ALTER TABLE %s ALTER v DROP MASKED");
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(masking);
        }
        for (StubIndex index : indexes)
            assertEquals(ImmutableList.of(), index.calls.to("validateAlterTable"));
    }

    @Test
    public void indexesOfATableThatIsNotOpenAreNotAsked()
    {
        IndexMetadata index = IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM,
                                                               ImmutableMap.of(CUSTOM_INDEX_OPTION_NAME, StubIndex.class.getName(),
                                                                               IndexTarget.TARGET_OPTION_NAME, "v"));
        TableMetadata table = TableMetadata.builder("not_open", "t")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addRegularColumn("v", UTF8Type.instance)
                                           .indexes(Indexes.of(index))
                                           .build();
        Keyspaces schema = Keyspaces.of(KeyspaceMetadata.create("not_open", KeyspaceParams.simple(1), Tables.of(table)));

        Keyspaces altered = apply("ALTER TABLE not_open.t WITH comment = 'changed'", schema);
        assertEquals("changed", altered.getNullable("not_open").tables.getNullable("t").params.comment);

        Keyspaces withView = apply("CREATE MATERIALIZED VIEW not_open.mv AS SELECT * FROM not_open.t " +
                                   "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", schema);
        assertNotNull(withView.getNullable("not_open").views.getNullable("mv"));

        assertNull(Schema.instance.getKeyspaceInstance("not_open"));
    }

    private static Keyspaces apply(String query, Keyspaces schema)
    {
        ClientState state = ClientState.forInternalCalls();
        AlterSchemaStatement statement = (AlterSchemaStatement) QueryProcessor.parseStatement(query, state);
        statement.validate(state);
        return statement.apply(schema);
    }

    private List<StubIndex> createChangeValidatingIndexes()
    {
        List<StubIndex> indexes = new ArrayList<>();
        for (Class<?> indexClass : ImmutableList.of(StubIndex.class, ChangeRefusingIndex.class))
        {
            String name = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", indexClass.getName()));
            indexes.add((StubIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name));
        }
        return indexes;
    }

    private void assertRefusedByIndex(String query)
    {
        try
        {
            ChangeRefusingIndex.failure = new InvalidRequestException("refused by the index");
            Assertions.assertThatThrownBy(() -> executeNet(query))
                      .isInstanceOf(InvalidQueryException.class)
                      .hasMessage("refused by the index");

            // not through the driver, which closes its connection at a server error
            ChangeRefusingIndex.failure = new IllegalStateException("broken index");
            Assertions.assertThatThrownBy(() -> execute(query))
                      .hasMessage("broken index")
                      .satisfies(e -> assertEquals(ExceptionCode.SERVER_ERROR, ErrorMessage.fromException(e).error.code()));
        }
        finally
        {
            ChangeRefusingIndex.failure = null;
        }
    }

    public static final class ChangeRefusingIndex extends StubIndex
    {
        static volatile RuntimeException failure;

        public ChangeRefusingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void validateCreateView(TableMetadata table)
        {
            super.validateCreateView(table);
            if (failure != null)
                throw failure;
        }

        @Override
        public void validateAlterTable(TableMetadata current, TableMetadata updated)
        {
            super.validateAlterTable(current, updated);
            if (failure != null)
                throw failure;
        }
    }

    /**
     * The local replica's expected refusal of a read reaches the coordinator with its reason and is logged at WARN at a
     * limited rate, without a stack trace; any other failure of the local read is still reported as
     * {@link RequestFailureReason#UNKNOWN} and logged with its stack trace.
     */
    @Test
    public void testLocalReadFailureReason() throws Throwable
    {
        requireNetwork(); // the coordinator needs the ring to find the local replica
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_read_refusing";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, ReadRefusingIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (0, 0, 0)");
        String table = KEYSPACE + '.' + currentTable();
        String rangeRead = String.format("SELECT * FROM %s WHERE expr(%s, 'x')", table, indexName);
        String pointRead = String.format("SELECT * FROM %s WHERE a = 0 AND expr(%s, 'x')", table, indexName);

        AtomicLong nowNanos = new AtomicLong(Clock.Global.nanoTime());
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        // the uncaught exception handler that logs a rethrown failure depends on the environment
        ch.qos.logback.classic.Logger rootLogger =
            (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        rootLogger.addAppender(appender);
        NoSpamLogger.unsafeSetClock(nowNanos::get);
        // the rate-limited logger of the refusals is built at the first one, so its statements expire by the same clock
        NoSpamLogger.unsafeSetTicker(nowNanos::get);
        try
        {
            Index index = getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
            RuntimeException[] failures = { new IndexOverloadedException("local refusal: overloaded"),
                                            new IndexResultTooLargeException("local refusal: too large"),
                                            new IndexRangeIncompleteException("local refusal: incomplete"),
                                            new IndexNotAvailableException(index),
                                            new IndexBuildInProgressException(index),
                                            new IllegalStateException("local read failed") };
            RequestFailureReason[] reasons = { RequestFailureReason.INDEX_OVERLOADED,
                                               RequestFailureReason.INDEX_RESULT_TOO_LARGE,
                                               RequestFailureReason.INDEX_RANGE_INCOMPLETE,
                                               RequestFailureReason.INDEX_NOT_AVAILABLE,
                                               RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                                               RequestFailureReason.UNKNOWN };
            for (int i = 0; i < failures.length; i++)
            {
                RuntimeException failure = failures[i];
                ReadRefusingIndex.failure = failure;
                appender.list.clear();
                nowNanos.addAndGet(TimeUnit.SECONDS.toNanos(1) + 1);
                for (String query : new String[]{ rangeRead, pointRead })
                {
                    ReadFailureException e =
                        Assertions.catchThrowableOfType(() -> QueryProcessor.execute(query, ConsistencyLevel.ONE),
                                                        ReadFailureException.class);
                    assertNotNull(query, e);
                    assertEquals(query, ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), reasons[i]),
                                 e.failureReasonByEndpoint);
                }
                if (reasons[i] == RequestFailureReason.UNKNOWN)
                {
                    // rethrown, and logged with its stack trace by the uncaught exception handler
                    Util.spinAssertEquals(2, () -> loggedWithCause(appender, failure), 10);
                }
                else
                {
                    String line = failure.getClass().getSimpleName() + ": " + failure.getMessage();
                    List<String> logged = new ArrayList<>();
                    for (ILoggingEvent event : appender.list)
                    {
                        if (event.getLoggerName().equals(ExpectedReadFailure.class.getName()))
                            logged.add(event.getLevel() + " " + event.getFormattedMessage());
                    }
                    assertEquals(0, loggedWithCause(appender, failure));
                    assertEquals(Collections.singletonList("WARN " + line), logged);
                }
            }
        }
        finally
        {
            ReadRefusingIndex.failure = null;
            NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
            NoSpamLogger.unsafeSetTicker(Ticker.systemTicker());
            rootLogger.detachAppender(appender);
        }
    }

    private static int loggedWithCause(ListAppender<ILoggingEvent> appender, Throwable failure)
    {
        int count = 0;
        for (ILoggingEvent event : appender.list)
        {
            for (IThrowableProxy cause = event.getThrowableProxy(); cause != null; cause = cause.getCause())
            {
                if (failure.getClass().getName().equals(cause.getClassName())
                    && failure.getMessage().equals(cause.getMessage()))
                {
                    count++;
                    break;
                }
            }
        }
        return count;
    }

    /**
     * A plan can answer the failure of a range read with an invalid request, which is not counted as a read failure.
     */
    @Test
    public void testReadFailureThatIsAnInvalidRequest() throws Throwable
    {
        requireNetwork();
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_client_error";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, ClientErrorIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (0, 0, 0)");
        String query = String.format("SELECT * FROM %%s WHERE expr(%s, 'x')", indexName);
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE);
        try
        {
            for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V4, ProtocolVersion.V5 })
            {
                long failures = metrics.rangeMetrics.failures.getCount();
                long invalid = metrics.allRequestsMetrics.invalid.getCount();
                ReadRefusingIndex.failure = new IndexResultTooLargeException("refusal: too large");
                Assertions.assertThatThrownBy(() -> executeNet(version, query))
                          .isInstanceOf(InvalidQueryException.class)
                          .hasMessage("change the query");
                assertEquals(failures, metrics.rangeMetrics.failures.getCount());
                assertEquals(invalid + 1, metrics.allRequestsMetrics.invalid.getCount());

                ReadRefusingIndex.failure = new IndexOverloadedException("refusal: overloaded");
                Assertions.assertThatThrownBy(() -> executeNet(version, query))
                          .isInstanceOf(com.datastax.driver.core.exceptions.ReadFailureException.class);
                assertEquals(failures + 1, metrics.rangeMetrics.failures.getCount());
                assertEquals(invalid + 1, metrics.allRequestsMetrics.invalid.getCount());
            }

            // a plan that throws does not hide the failure
            long failures = metrics.rangeMetrics.failures.getCount();
            ClientErrorIndex.planFailure = new IllegalStateException("broken plan");
            ReadRefusingIndex.failure = new IndexResultTooLargeException("refusal: too large");
            ReadFailureException e =
                Assertions.catchThrowableOfType(() -> QueryProcessor.execute(formatQuery(query), ConsistencyLevel.ONE),
                                                ReadFailureException.class);
            assertNotNull(e);
            Assertions.assertThat(e.getSuppressed()).containsExactly(ClientErrorIndex.planFailure);
            assertEquals(failures + 1, metrics.rangeMetrics.failures.getCount());
        }
        finally
        {
            ReadRefusingIndex.failure = null;
            ClientErrorIndex.planFailure = null;
        }
    }

    /**
     * A SERIAL read whose read on the coordinator's own replica is refused, with Paxos v2: the reason of the refusal
     * reaches the client, and it is logged at WARN without a stack trace.
     */
    @Test
    public void testSerialReadRefusedOnTheCoordinatorReplica() throws Throwable
    {
        requireNetwork();
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_read_refusing";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, ReadRefusingIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (0, 0, 0)");
        String query = String.format("SELECT * FROM %s.%s WHERE a = 0 AND expr(%s, 'x')",
                                     KEYSPACE, currentTable(), indexName);
        Config.PaxosVariant variant = Paxos.getPaxosVariant();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        ch.qos.logback.classic.Logger rootLogger =
            (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        rootLogger.addAppender(appender);
        IndexOverloadedException failure = new IndexOverloadedException("serial refusal: overloaded");
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
        ReadRefusingIndex.failure = failure;
        try
        {
            ReadFailureException e =
                Assertions.catchThrowableOfType(() -> QueryProcessor.execute(query, ConsistencyLevel.SERIAL),
                                                ReadFailureException.class);
            assertNotNull(e);
            assertEquals(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(),
                                         RequestFailureReason.INDEX_OVERLOADED),
                         e.failureReasonByEndpoint);
            assertEquals(0, loggedWithCause(appender, failure));
        }
        finally
        {
            ReadRefusingIndex.failure = null;
            Paxos.setPaxosVariant(variant);
            rootLogger.detachAppender(appender);
        }
    }

    /**
     * The columns that an index says its custom expressions read are queried with a projection that leaves them out;
     * an index that says nothing leaves the queried columns as they are.
     */
    @Test
    public void testCustomExpressionColumnsAreQueried() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        String reading = currentTable() + "_reading";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  reading, ColumnsReadingIndex.class.getName()));
        ColumnMetadata d = getCurrentColumnFamilyStore().metadata().getColumn(ColumnIdentifier.getInterned("d", false));
        ReadCommand command = parseReadCommand(String.format("SELECT c FROM %%s WHERE expr(%s, 'x')", reading));
        assertTrue(command.columnFilter().queriedColumns().contains(d));
        command = parseReadCommand(String.format("SELECT c FROM %%s WHERE a = 0 AND expr(%s, 'x')", reading));
        assertTrue(command.columnFilter().queriedColumns().contains(d));

        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        String stub = currentTable() + "_stub";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", stub, StubIndex.class.getName()));
        d = getCurrentColumnFamilyStore().metadata().getColumn(ColumnIdentifier.getInterned("d", false));
        command = parseReadCommand(String.format("SELECT c FROM %%s WHERE expr(%s, 'x')", stub));
        assertFalse(command.columnFilter().queriedColumns().contains(d));
    }

    /**
     * A custom expression read from a message is built by its index, through the entry point of replicas, when it is
     * first evaluated and not while the message is read; the entry point of statements is not used.
     */
    @Test
    public void testReceivedExpressionIsBuiltByItsIndexWhenEvaluated() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_evaluating";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, EvaluatingIndex.class.getName()));
        for (int i = 0; i < 3; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (?, 0, ?)", i, i);
        EvaluatingIndex.statementBuilds.set(0);
        EvaluatingIndex.replicaBuilds.set(0);

        ReadCommand command = parseReadCommand(String.format("SELECT * FROM %%s WHERE expr(%s, '1')", indexName));
        assertEquals(1, EvaluatingIndex.statementBuilds.get());
        ReadCommand received = roundTrip(serialize(command));
        assertNotNull(received.indexQueryPlan());
        assertEquals(1, EvaluatingIndex.statementBuilds.get());
        assertEquals(0, EvaluatingIndex.replicaBuilds.get());

        assertEquals(1, rowCount(Util.getAll(received)));
        assertEquals(1, EvaluatingIndex.replicaBuilds.get());
        assertEquals(1, EvaluatingIndex.statementBuilds.get());
        // built once for the command
        assertEquals(1, rowCount(Util.getAll(received)));
        assertEquals(1, EvaluatingIndex.replicaBuilds.get());
    }

    /**
     * A custom expression of an index that does not evaluate its expressions accepts every row once read from a
     * message, as before, without asking its index to build it.
     */
    @Test
    public void testReceivedExpressionOfANonEvaluatingIndexAcceptsEveryRow() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_stub";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, StubIndex.class.getName()));
        for (int i = 0; i < 3; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (?, 0, ?)", i, i);
        StubIndex index = (StubIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);

        String query = String.format("SELECT * FROM %%s WHERE expr(%s, '1')", indexName);
        ReadCommand received = roundTrip(serialize(parseReadCommand(query)));
        assertEquals(3, rowCount(Util.getAll(received)));
        assertEquals(0, index.calls.to("customExpressionForReplica").size());
        assertEquals(String.format("expr(%s, %s)", indexName, UTF8Type.instance),
                     received.rowFilter().expressions().get(0).toCQLString(Redaction.NONE));
    }

    /**
     * The text of a command, which the slow query log prints, does not have the value of a custom expression.
     */
    @Test
    public void testTextOfACommandWithoutTheValueOfItsExpression() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        for (Class<?> indexClass : Arrays.asList(StubIndex.class, EvaluatingIndex.class))
        {
            String indexName = currentTable() + '_' + indexClass.getSimpleName().toLowerCase();
            createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, indexClass.getName()));
            for (String restriction : Arrays.asList("", "a = 0 AND "))
            {
                String query = String.format("SELECT * FROM %%s WHERE %sexpr(%s, '4815162342')",
                                             restriction, indexName);
                ReadCommand sent = parseReadCommand(query);
                for (ReadCommand command : Arrays.asList(sent, roundTrip(serialize(sent))))
                {
                    String cql = command.toCQLString(Redaction.NONE);
                    assertTrue(cql, cql.contains(String.format("expr(%s, %s)", indexName, UTF8Type.instance)));
                    assertFalse(cql, cql.contains("4815162342"));
                }
            }
        }
    }

    /**
     * A message whose custom expression names an index this node does not know is read; the read fails when it is
     * executed, with {@link RequestFailureReason#INDEX_NOT_AVAILABLE}, a range read before it scans.
     */
    @Test
    public void testUnknownIndexFailsTheReadWhenExecuted() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_dropped";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, StubIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (0, 0, 0)");
        String rangeQuery = String.format("SELECT * FROM %%s WHERE expr(%s, 'x')", indexName);
        String pointQuery = String.format("SELECT * FROM %%s WHERE a = 0 AND expr(%s, 'x')", indexName);
        List<ReadCommand> sent = Arrays.asList(parseReadCommand(rangeQuery), parseReadCommand(pointQuery));
        List<byte[]> messages = Arrays.asList(serialize(sent.get(0)), serialize(sent.get(1)));
        UUID indexId = getCurrentColumnFamilyStore().metadata().indexes.get(indexName).get().id;
        dropIndex(String.format("DROP INDEX %s.%s", KEYSPACE, indexName));

        for (int i = 0; i < sent.size(); i++)
        {
            ReadCommand received = roundTrip(messages.get(i));
            RowFilter.Expression expression = received.rowFilter().expressions().get(0);
            assertNull(((RowFilter.CustomExpression) expression).getTargetIndex());
            String cql = received.toCQLString(Redaction.NONE);
            String quotedId = ColumnIdentifier.maybeQuote(indexId.toString());
            assertTrue(cql, cql.contains(String.format("expr(%s, ?)", quotedId)));
            // the expression is written again as it was read
            assertArrayEquals(serialize(sent.get(i).rowFilter()), serialize(received.rowFilter()));
            Assertions.assertThatThrownBy(() -> Util.getAll(received))
                      .isInstanceOf(IndexExpressionUnavailableException.class)
                      .satisfies(e -> assertEquals(RequestFailureReason.INDEX_NOT_AVAILABLE,
                                                   ((IndexExpressionUnavailableException) e).getReason()));
        }
    }

    /**
     * A range read without a query plan fails before it scans when its custom expression is of an index that evaluates
     * its expressions, and scans as before for any other index.
     */
    @Test
    public void testRangeReadWithoutAPlan() throws Throwable
    {
        requireNetwork(); // the coordinator needs the ring to find the local replica
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String evaluating = currentTable() + "_planless_evaluating";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  evaluating, PlanlessEvaluatingIndex.class.getName()));
        String other = currentTable() + "_planless";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(b) USING '%s'", other, PlanlessIndex.class.getName()));
        for (int i = 0; i < 3; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (?, 0, ?)", i, i);
        String table = KEYSPACE + '.' + currentTable();

        String query = "SELECT * FROM %s WHERE expr(%s, '1')";
        assertNull(parseReadCommand(String.format(query, "%s", evaluating)).indexQueryPlan());
        ReadFailureException e =
            Assertions.catchThrowableOfType(() -> QueryProcessor.execute(String.format(query, table, evaluating),
                                                                         ConsistencyLevel.ONE),
                                            ReadFailureException.class);
        assertNotNull(e);
        assertEquals(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(),
                                     RequestFailureReason.INDEX_NOT_AVAILABLE),
                     e.failureReasonByEndpoint);

        assertNull(parseReadCommand(String.format(query, "%s", other)).indexQueryPlan());
        assertEquals(3, QueryProcessor.execute(String.format(query, table, other), ConsistencyLevel.ONE).size());
    }

    /**
     * A range read sent as one command for several ranges fails without a query plan, before it scans, as a range read
     * of one range does.
     */
    @Test
    public void testMultiRangeReadWithoutAPlan() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_planless_evaluating";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, PlanlessEvaluatingIndex.class.getName()));
        for (int i = 0; i < 3; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (?, 0, ?)", i, i);
        String query = String.format("SELECT * FROM %%s WHERE expr(%s, '1')", indexName);
        PartitionRangeReadCommand range = (PartitionRangeReadCommand) parseReadCommand(query);
        MultiRangeReadCommand command =
            MultiRangeReadCommand.create(range, Collections.singletonList(range.dataRange().keyRange()), false);
        ReadCommand received = roundTrip(serialize(command));
        assertTrue(received instanceof MultiRangeReadCommand);
        assertNull(received.indexQueryPlan());
        EvaluatingIndex.replicaBuilds.set(0);

        Assertions.assertThatThrownBy(() -> Util.getAll(received))
                  .isInstanceOf(IndexExpressionUnavailableException.class)
                  .hasMessageContaining("has no query plan here for a range read");
        assertEquals(0, EvaluatingIndex.replicaBuilds.get());
    }

    /**
     * A read whose message was read while the index of its custom expression existed is not failed by a drop of the
     * index: it evaluates the expression with the instance it took.
     */
    @Test
    public void testDropOfTheIndexDuringAReadDoesNotFailIt() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_planless_evaluating";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, PlanlessEvaluatingIndex.class.getName()));
        for (int i = 0; i < 3; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (0, ?, ?)", i, i);
        String query = String.format("SELECT * FROM %%s WHERE a = 0 AND expr(%s, '1')", indexName);
        ReadCommand received = roundTrip(serialize(parseReadCommand(query)));
        dropIndex(String.format("DROP INDEX %s.%s", KEYSPACE, indexName));
        assertNull(getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName));

        assertEquals(1, rowCount(Util.getAll(received)));
    }

    /**
     * A read whose custom expression names an index of the schema that has no instance on this node fails when it is
     * executed, for an index that does not evaluate its expressions too; before, it accepted every row. It is looked up
     * again when the command is executed again.
     */
    @Test
    public void testIndexWithoutAnInstanceFailsTheRead() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_stub";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, StubIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (0, 0, 0)");
        String query = String.format("SELECT * FROM %%s WHERE a = 0 AND expr(%s, 'x')", indexName);
        byte[] message = serialize(parseReadCommand(query));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.removeIndex(indexName);
        assertTrue(cfs.metadata().indexes.has(indexName));

        ReadCommand received = roundTrip(message);
        assertNotNull(((RowFilter.CustomExpression) received.rowFilter().expressions().get(0)).getTargetIndex());
        Assertions.assertThatThrownBy(() -> Util.getAll(received))
                  .isInstanceOf(IndexExpressionUnavailableException.class)
                  .hasMessageContaining("has no instance on this node");

        // once the instance is registered, the same command finds it
        cfs.indexManager.reload();
        assertNotNull(cfs.indexManager.getIndexByName(indexName));
        assertEquals(1, rowCount(Util.getAll(received)));
    }

    /**
     * The table is in the schema before the instances of its new indexes.
     */
    @Test
    public void testPrepareWithoutAnInstanceOfTheIndex()
    {
        createTable("CREATE TABLE %s (a int PRIMARY KEY, b int)");
        String indexName = currentTable() + "_stub";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(b) USING '%s'", indexName, StubIndex.class.getName()));
        String query = String.format("SELECT * FROM %s.%s WHERE expr(%s, 'x')", KEYSPACE, currentTable(), indexName);
        ClientState state = ClientState.forInternalCalls();
        SelectStatement prepared = (SelectStatement) QueryProcessor.parseStatement(query, state);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.removeIndex(indexName);

        Assertions.assertThatThrownBy(() -> QueryProcessor.parseStatement(query, state))
                  .isInstanceOf(InvalidRequestException.class)
                  .hasMessage(String.format(IndexRestrictions.INDEX_NOT_FOUND, indexName, cfs.metadata()));
        Assertions.assertThatThrownBy(() -> prepared.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds()))
                  .isInstanceOf(InvalidRequestException.class)
                  .hasMessage(String.format("The index %s was dropped", indexName));
    }

    /**
     * On a table with an SAI index, a filter with a custom expression read from a message keeps the query plan of the
     * custom index, and SAI still plans the rest of the filter; when the custom index is unknown on the replica, the
     * range read fails.
     */
    @Test
    public void testCustomExpressionNextToSAI() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        String sai = currentTable() + "_sai";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(d) USING 'StorageAttachedIndex'", sai));
        String custom = currentTable() + "_evaluating";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  custom, EvaluatingIndex.class.getName()));
        String query = String.format("SELECT * FROM %%s WHERE d = 1 AND expr(%s, '1') ALLOW FILTERING", custom);
        ReadCommand sent = parseReadCommand(query);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Index customIndex = cfs.indexManager.getIndexByName(custom);
        assertEquals(Collections.singleton(customIndex), sent.indexQueryPlan().getIndexes());
        byte[] message = serialize(sent);

        ReadCommand received = roundTrip(message);
        assertEquals(Collections.singleton(customIndex), received.indexQueryPlan().getIndexes());
        Index.Group saiGroup = cfs.indexManager.getIndexGroup(cfs.metadata().indexes.get(sai).get());
        Index.QueryPlan saiPlan = saiGroup.queryPlanFor(received.rowFilter());
        assertNotNull(saiPlan);
        assertEquals(Collections.singleton(cfs.indexManager.getIndexByName(sai)), saiPlan.getIndexes());

        dropIndex(String.format("DROP INDEX %s.%s", KEYSPACE, custom));
        ReadCommand unknown = roundTrip(message);
        assertNull(unknown.indexQueryPlan());
        Assertions.assertThatThrownBy(() -> Util.getAll(unknown))
                  .isInstanceOf(IndexExpressionUnavailableException.class)
                  .hasMessageContaining("is not in the schema of this node");
    }

    /**
     * A group can refuse to plan single-partition reads, whether reads of full primary keys skip the indexes or not;
     * such a read filters the rows of its partition, and index hints that include the index are refused. Range reads
     * keep their plan, with or without hints.
     */
    @Test
    public void testGroupWithoutPlanForSinglePartitionReads() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_ranges_only";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, RangesOnlyIndex.class.getName()));
        for (int i = 0; i < 3; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (0, ?, ?)", i, i);

        String hints = " WITH included_indexes = {" + indexName + '}';
        for (boolean skip : new boolean[]{ false, true })
        {
            try (WithProperties properties = new WithProperties().set(SKIP_INDEXES_ON_FULL_PRIMARY_KEYS, skip))
            {
                for (String query : Arrays.asList("SELECT * FROM %s WHERE a = 0 AND c = 1",
                                                  "SELECT * FROM %s WHERE a = 0 AND b = 1 AND c = 1",
                                                  String.format("SELECT * FROM %%s WHERE a = 0 AND expr(%s, '1')",
                                                                indexName)))
                {
                    assertNull(query, parseReadCommand(query).indexQueryPlan());
                }
                // hints cannot force a plan: a hint that includes the index is refused, as for any unusable index
                for (String query : Arrays.asList("SELECT * FROM %s WHERE a = 0 AND c = 1" + hints,
                                                  "SELECT * FROM %s WHERE a = 0 AND b = 1 AND c = 1" + hints))
                {
                    assertInvalidThrowMessage(IndexHints.NON_INCLUDABLE_INDEXES_ERROR,
                                              InvalidRequestException.class,
                                              query);
                }
                assertRows(execute(String.format("SELECT b FROM %%s WHERE a = 0 AND expr(%s, '1')", indexName)),
                           row(1));

                assertNotNull(parseReadCommand("SELECT * FROM %s WHERE c = 1").indexQueryPlan());
                assertNotNull(parseReadCommand("SELECT * FROM %s WHERE c = 1" + hints).indexQueryPlan());
            }
        }
    }

    /**
     * A replica asks the group again when it deserializes a command: a single-partition read planned by a coordinator
     * that plans it runs without a plan, and a range or multi-range read keeps its plan.
     */
    @Test
    public void testGroupWithoutPlanForSinglePartitionReadsOnTheReplica() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_ranges_only";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, RangesOnlyIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (0, 1, 1)");

        PartitionRangeReadCommand range = (PartitionRangeReadCommand) parseReadCommand("SELECT * FROM %s WHERE c = 1");
        Index.QueryPlan plan = range.indexQueryPlan();
        assertNotNull(plan);
        assertNotNull(roundTrip(serialize(range)).indexQueryPlan());
        MultiRangeReadCommand multiRange = MultiRangeReadCommand.create(range,
                                                                        Collections.singletonList(range.dataRange()
                                                                                                       .keyRange()),
                                                                        false);
        assertNotNull(multiRange.indexQueryPlan());
        assertNotNull(roundTrip(serialize(multiRange)).indexQueryPlan());

        String pointQuery = "SELECT * FROM %s WHERE a = 0 AND c = 1";
        SinglePartitionReadCommand point = (SinglePartitionReadCommand) parseReadCommand(pointQuery);
        SinglePartitionReadCommand planned = SinglePartitionReadCommand.create(point.metadata(),
                                                                               point.nowInSec(),
                                                                               point.columnFilter(),
                                                                               point.rowFilter(),
                                                                               point.limits(),
                                                                               point.partitionKey(),
                                                                               point.clusteringIndexFilter(),
                                                                               plan);
        ReadCommand received = roundTrip(serialize(planned));
        assertNull(received.indexQueryPlan());
        assertEquals(1, rowCount(Util.getAll(received)));
    }

    /**
     * A single-partition read without a plan builds its expression from the message after the index was dropped, and
     * filters the rows with it.
     */
    @Test
    public void testExpressionOfAPointReadBuiltAfterTheDropOfItsIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_ranges_only";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, RangesOnlyIndex.class.getName()));
        for (int i = 0; i < 3; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (0, ?, ?)", i, i);
        String query = String.format("SELECT * FROM %%s WHERE a = 0 AND expr(%s, '1')", indexName);
        ReadCommand received = roundTrip(serialize(parseReadCommand(query)));
        assertNull(received.indexQueryPlan());
        int builds = EvaluatingIndex.replicaBuilds.get();
        dropIndex(String.format("DROP INDEX %s.%s", KEYSPACE, indexName));
        assertNull(getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName));

        assertEquals(1, rowCount(Util.getAll(received)));
        assertEquals(builds + 1, EvaluatingIndex.replicaBuilds.get());
    }

    private static byte[] serialize(ReadCommand command) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, MessagingService.current_version);
            return out.toByteArray();
        }
    }

    private static byte[] serialize(RowFilter filter) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RowFilter.serializer.serialize(filter, out, MessagingService.current_version);
            return out.toByteArray();
        }
    }

    private static ReadCommand roundTrip(byte[] bytes) throws IOException
    {
        return ReadCommand.serializer.deserialize(new DataInputBuffer(bytes), MessagingService.current_version);
    }

    private static int rowCount(List<FilteredPartition> partitions)
    {
        int rows = 0;
        for (FilteredPartition partition : partitions)
            rows += partition.rowCount();
        return rows;
    }

    /**
     * A {@link StubIndex} whose custom expressions read the column {@code d}.
     */
    public static final class ColumnsReadingIndex extends StubIndex
    {
        private final ColumnMetadata read;

        public ColumnsReadingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            read = baseCfs.metadata().getColumn(ColumnIdentifier.getInterned("d", false));
        }

        @Override
        public Set<ColumnMetadata> customExpressionColumns()
        {
            return Collections.singleton(read);
        }
    }

    /**
     * A {@link StubIndex} that evaluates its custom expressions: {@code n} matches the rows whose column {@code c} is
     * {@code n}. It counts the expressions built by each entry point.
     */
    public static class EvaluatingIndex extends StubIndex
    {
        static final AtomicInteger statementBuilds = new AtomicInteger();
        static final AtomicInteger replicaBuilds = new AtomicInteger();

        public EvaluatingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean evaluatesCustomExpressions()
        {
            return true;
        }

        @Override
        public RowFilter.CustomExpression customExpressionFor(TableMetadata metadata, ByteBuffer value)
        {
            statementBuilds.incrementAndGet();
            return new ColumnEquals(metadata, getIndexMetadata(), value);
        }

        @Override
        public RowFilter.CustomExpression customExpressionForReplica(TableMetadata metadata, ByteBuffer value)
        {
            replicaBuilds.incrementAndGet();
            return new ColumnEquals(metadata, getIndexMetadata(), value);
        }
    }

    /**
     * An {@link EvaluatingIndex} that gives no query plan.
     */
    public static final class PlanlessEvaluatingIndex extends EvaluatingIndex
    {
        public PlanlessEvaluatingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean supportsExpression(ColumnMetadata column, Operator operator)
        {
            return false;
        }
    }

    /**
     * An {@link EvaluatingIndex} whose group plans range reads and no single-partition read.
     */
    public static final class RangesOnlyIndex extends EvaluatingIndex
    {
        public RangesOnlyIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), RangesOnlyGroup::new);
        }
    }

    private static final class RangesOnlyGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (expression.isCustom() || index.supportsExpression(expression))
                    return new StubQueryPlan(index, index.getPostIndexQueryFilter(rowFilter));
            }
            return null;
        }

        @Override
        public Index.QueryPlan queryPlanFor(RowFilter filter, boolean singlePartition)
        {
            return singlePartition ? null : queryPlanFor(filter);
        }
    }

    /**
     * A {@link StubIndex} that gives no query plan.
     */
    public static final class PlanlessIndex extends StubIndex
    {
        public PlanlessIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean supportsExpression(ColumnMetadata column, Operator operator)
        {
            return false;
        }
    }

    private static final class ColumnEquals extends RowFilter.CustomExpression
    {
        ColumnEquals(TableMetadata table, IndexMetadata index, ByteBuffer value)
        {
            super(table, index, value);
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            Cell<?> cell = row.getCell(metadata.getColumn(ColumnIdentifier.getInterned("c", false)));
            int wanted = Integer.parseInt(UTF8Type.instance.compose(getValue()));
            return cell != null && Int32Type.instance.compose(cell.buffer()) == wanted;
        }
    }

    /**
     * A {@link StubIndex} whose searches fail with {@link #failure} when it is set.
     */
    public static class ReadRefusingIndex extends StubIndex
    {
        static volatile RuntimeException failure;

        public ReadRefusingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public Searcher searcherFor(ReadCommand command)
        {
            return new Searcher(command)
            {
                @Override
                public UnfilteredPartitionIterator search(ReadExecutionController executionController)
                {
                    if (failure != null)
                        throw failure;
                    return super.search(executionController);
                }
            };
        }
    }

    /**
     * A {@link ReadRefusingIndex} whose plan takes a result that is too large for an error of the client.
     */
    public static final class ClientErrorIndex extends ReadRefusingIndex
    {
        /** Thrown by the plan when it is set. */
        static volatile RuntimeException planFailure;

        public ClientErrorIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), ClientErrorGroup::new);
        }
    }

    private static final class ClientErrorGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            return new StubQueryPlan(index, index.getPostIndexQueryFilter(rowFilter))
            {
                @Override
                public InvalidRequestException invalidRequest(ReadFailureException failure)
                {
                    if (ClientErrorIndex.planFailure != null)
                        throw ClientErrorIndex.planFailure;
                    return failure.failureReasonByEndpoint.containsValue(RequestFailureReason.INDEX_RESULT_TOO_LARGE)
                           ? new InvalidRequestException("change the query")
                           : null;
                }
            };
        }
    }

    /**
     * A {@link StubIndex} that only supports expressions on its target column.
     */
    public static final class ColumnTargetedIndex extends StubIndex
    {
        private final ColumnMetadata indexedColumn;

        public ColumnTargetedIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            indexedColumn = TargetParser.parse(baseCfs.metadata(), metadata).left;
        }

        @Override
        public boolean supportsExpression(ColumnMetadata column, Operator operator)
        {
            return column.equals(indexedColumn) && super.supportsExpression(column, operator);
        }
    }

    @Test
    public void customIndexDoesntSupportCustomExpressions() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_custom_index";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName,
                                  NoCustomExpressionsIndex.class.getName()));
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  String.format(IndexRestrictions.CUSTOM_EXPRESSION_NOT_SUPPORTED, indexName),
                                  QueryValidationException.class,
                                  String.format("SELECT * FROM %%s WHERE expr(%s, 'foo bar baz')", indexName));
    }

    @Test
    public void customIndexRejectsExpressionSyntax() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_custom_index";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName,
                                  AlwaysRejectIndex.class.getName()));
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  "None shall pass",
                                  QueryValidationException.class,
                                  String.format("SELECT * FROM %%s WHERE expr(%s, 'foo bar baz')", indexName));
    }

    @Test
    public void customExpressionsMustTargetCustomIndex() throws Throwable
    {
        Assume.assumeTrue("Test does not work with different default secondary index",
                          DatabaseDescriptor.getDefaultSecondaryIndex().equals(CassandraIndex.NAME));
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        createIndex("CREATE INDEX non_custom_index ON %s(c)");
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  String.format(IndexRestrictions.NON_CUSTOM_INDEX_IN_EXPRESSION, "non_custom_index"),
                                  QueryValidationException.class,
                                  "SELECT * FROM %s WHERE expr(non_custom_index, 'c=0')");
    }

    @Test
    public void customExpressionsDisallowedInModifications() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, d int, PRIMARY KEY (a, b))");
        String indexName = currentTable() + "_custom_index";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'",
                                  indexName, StubIndex.class.getName()));

        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  ModificationStatement.CUSTOM_EXPRESSIONS_NOT_ALLOWED,
                                  QueryValidationException.class,
                                  String.format("DELETE FROM %%s WHERE expr(%s, 'foo bar baz ')", indexName));
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  ModificationStatement.CUSTOM_EXPRESSIONS_NOT_ALLOWED,
                                  QueryValidationException.class,
                                  String.format("UPDATE %%s SET d=0 WHERE expr(%s, 'foo bar baz ')", indexName));
    }

    @Test
    public void indexSelectionPrefersMostSelectiveIndex() throws Throwable
    {
        createTable("CREATE TABLE %s(a int, b int, c int, PRIMARY KEY (a))");
        createIndex(String.format("CREATE CUSTOM INDEX %s_more_selective ON %%s(b) USING '%s'",
                                  currentTable(),
                                  SettableSelectivityIndex.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX %s_less_selective ON %%s(c) USING '%s'",
                                  currentTable(),
                                  SettableSelectivityIndex.class.getName()));
        SettableSelectivityIndex moreSelective =
        (SettableSelectivityIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(currentTable() + "_more_selective");
        SettableSelectivityIndex lessSelective =
        (SettableSelectivityIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(currentTable() + "_less_selective");
        assertEquals(0, moreSelective.searchersProvided);
        assertEquals(0, lessSelective.searchersProvided);

        // the more selective index should be chosen
        moreSelective.setEstimatedResultRows(1);
        lessSelective.setEstimatedResultRows(1000);
        execute("SELECT * FROM %s WHERE b=0 AND c=0 ALLOW FILTERING");
        assertEquals(1, moreSelective.searchersProvided);
        assertEquals(0, lessSelective.searchersProvided);

        // and adjusting the selectivity should have an observable effect
        moreSelective.setEstimatedResultRows(10000);
        execute("SELECT * FROM %s WHERE b=0 AND c=0 ALLOW FILTERING");
        assertEquals(1, moreSelective.searchersProvided);
        assertEquals(1, lessSelective.searchersProvided);
    }

    @Test
    public void customExpressionForcesIndexSelection() throws Throwable
    {
        createTable("CREATE TABLE %s(a int, b int, c int, PRIMARY KEY (a))");
        createIndex(String.format("CREATE CUSTOM INDEX %s_more_selective ON %%s(b) USING '%s'",
                                  currentTable(),
                                  SettableSelectivityIndex.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX %s_less_selective ON %%s(c) USING '%s'",
                                  currentTable(),
                                  SettableSelectivityIndex.class.getName()));
        SettableSelectivityIndex moreSelective =
        (SettableSelectivityIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(currentTable() + "_more_selective");
        SettableSelectivityIndex lessSelective =
        (SettableSelectivityIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(currentTable() + "_less_selective");
        assertEquals(0, moreSelective.searchersProvided);
        assertEquals(0, lessSelective.searchersProvided);

        // without a custom expression, the more selective index should be chosen
        moreSelective.setEstimatedResultRows(1);
        lessSelective.setEstimatedResultRows(1000);
        execute("SELECT * FROM %s WHERE b=0 AND c=0 ALLOW FILTERING");
        assertEquals(1, moreSelective.searchersProvided);
        assertEquals(0, lessSelective.searchersProvided);

        // when a custom expression is present, its target index should be preferred
        execute(String.format("SELECT * FROM %%s WHERE b=0 AND expr(%s_less_selective, 'expression') ALLOW FILTERING", currentTable()));
        assertEquals(1, moreSelective.searchersProvided);
        assertEquals(1, lessSelective.searchersProvided);
    }

    @Test
    public void testCustomExpressionValueType() throws Throwable
    {
        // verify that the type of the expression value is determined by Index::customExpressionValueType
        createTable("CREATE TABLE %s (k int, v1 uuid, v2 blob, PRIMARY KEY(k))");
        createIndex(String.format("CREATE CUSTOM INDEX int_index ON %%s() USING '%s'",
                                  Int32ExpressionIndex.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX text_index ON %%s() USING '%s'",
                                  UTF8ExpressionIndex.class.getName()));

        execute("SELECT * FROM %s WHERE expr(text_index, 'foo')");
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  "Invalid INTEGER constant (99) for \"custom index expression\" of type text",
                                  QueryValidationException.class,
                                  "SELECT * FROM %s WHERE expr(text_index, 99)");

        execute("SELECT * FROM %s WHERE expr(int_index, 99)");
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT),
                                  "Invalid STRING constant (foo) for \"custom index expression\" of type int",
                                  QueryValidationException.class,
                                  "SELECT * FROM %s WHERE expr(int_index, 'foo')");
    }

    @Test
    public void reloadIndexMetadataOnBaseCfsReload()
    {
        // verify that whenever the base table TableMetadata is reloaded, a reload of the index
        // metadata is performed
        createTable("CREATE TABLE %s (k int, v1 int, PRIMARY KEY(k))");
        createIndex(String.format("CREATE CUSTOM INDEX reload_counter ON %%s() USING '%s'",
                                  CountMetadataReloadsIndex.class.getName()));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        CountMetadataReloadsIndex index = (CountMetadataReloadsIndex) cfs.indexManager.getIndexByName("reload_counter");
        assertEquals(0, index.reloads.get());

        // reloading the CFS, even without any metadata changes invokes the index's metadata reload task
        cfs.reload();
        assertEquals(1, index.reloads.get());
    }

    @Test
    public void notifyIndexersOfPartitionAndRowRemovalDuringCleanup() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k,c))");
        createIndex(String.format("CREATE CUSTOM INDEX cleanup_index ON %%s() USING '%s'", StubIndex.class.getName()));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StubIndex index = (StubIndex) cfs.indexManager.getIndexByName("cleanup_index");

        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, 0, 0);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, 1, 1);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, 2, 2);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 3, 3, 3);
        assertEquals(4, index.rowsInserted.size());
        assertEquals(0, index.partitionDeletions.size());

        ReadCommand cmd = Util.cmd(cfs, 0).build();
        try (ReadExecutionController executionController = cmd.executionController();
             UnfilteredPartitionIterator iterator = cmd.executeLocally(executionController))
        {
            assertTrue(iterator.hasNext());
            cfs.indexManager.deletePartition(iterator.next(), FBUtilities.nowInSeconds());
        }

        assertEquals(1, index.partitionDeletions.size());
        assertEquals(3, index.rowsDeleted.size());
        for (int i = 0; i < 3; i++)
            assertEquals(index.rowsDeleted.get(i).clustering(), index.rowsInserted.get(i).clustering());
    }

    @Test
    public void notifyIndexersOfExpiredRowsDuringCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, PRIMARY KEY (k,c))");
        createIndex(String.format("CREATE CUSTOM INDEX row_ttl_test_index ON %%s() USING '%s'", StubIndex.class.getName()));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StubIndex index = (StubIndex) cfs.indexManager.getIndexByName("row_ttl_test_index");

        execute("INSERT INTO %s (k, c) VALUES (?, ?) USING TTL 1", 0, 0);
        execute("INSERT INTO %s (k, c) VALUES (?, ?)", 0, 1);
        execute("INSERT INTO %s (k, c) VALUES (?, ?)", 0, 2);
        execute("INSERT INTO %s (k, c) VALUES (?, ?)", 3, 3);
        assertEquals(4, index.rowsInserted.size());
        // flush so that we end up with an expiring row in the first sstable
        flush();

        // let the row with the ttl expire, then force a compaction
        TimeUnit.SECONDS.sleep(2);
        compact();

        // the index should have been notified of the expired row
        assertEquals(1, index.rowsDeleted.size());
        Integer deletedClustering = Int32Type.instance.compose(index.rowsDeleted.get(0).clustering().bufferAt(0));
        assertEquals(0, deletedClustering.intValue());
    }


    // two stub indexes just to track number of row deletions
    // when we have fully-expired tables and indexes on different columns
    public static class StubIndex1 extends StubIndex
    {
        public StubIndex1(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }
    }

    public static class StubIndex2 extends StubIndex
    {

        public StubIndex2(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }
    }

    @Test
    public void notifyIndexesOfFullyExpiredSSTablesDuringCompaction()
    {
        createTable("CREATE TABLE %s (id int primary key, col1 int, col2 int) " +
                    "WITH compaction = {'class': 'TimeWindowCompactionStrategy', " +
                    "                   'compaction_window_size': 1," +
                    "                   'compaction_window_unit': 'MINUTES'," +
                    "                   'expired_sstable_check_frequency_seconds': 10} " +
                    "AND gc_grace_seconds = 0");

        createIndex(String.format("CREATE CUSTOM INDEX row_ttl_test_index_1 ON %%s(col1) USING '%s'", StubIndex1.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX row_ttl_test_index_2 ON %%s(col2) USING '%s'", StubIndex2.class.getName()));

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StubIndex index1  = (StubIndex1)cfs.indexManager.getIndexByName("row_ttl_test_index_1");
        StubIndex index2  = (StubIndex2)cfs.indexManager.getIndexByName("row_ttl_test_index_2");

        execute("INSERT INTO %s (id, col1) VALUES (?, ?) USING TTL 20", 0, 0);
        execute("INSERT INTO %s (id, col1) VALUES (?, ?) USING TTL 20", 1, 1);
        execute("INSERT INTO %s (id, col1) VALUES (?, ?) USING TTL 20", 2, 2);

        execute("INSERT INTO %s (id, col2) VALUES (?, ?) USING TTL 20", 0, 0);
        execute("INSERT INTO %s (id, col2) VALUES (?, ?) USING TTL 20", 1, 1);
        execute("INSERT INTO %s (id, col2) VALUES (?, ?) USING TTL 20", 2, 2);

        flush();

        Uninterruptibles.sleepUninterruptibly(60, TimeUnit.SECONDS);

        compact();

        Assert.assertFalse(index1.rowsDeleted.isEmpty());
        Assert.assertEquals(3, index1.rowsDeleted.size());

        Assert.assertFalse(index2.rowsDeleted.isEmpty());
        Assert.assertEquals(3, index2.rowsDeleted.size());
    }

    @Test
    public void validateOptions()
    {
        createTable("CREATE TABLE %s(k int, c int, v1 int, v2 int, PRIMARY KEY(k,c))");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, v2) USING '%s' WITH OPTIONS = {'foo':'bar'}",
                                  IndexWithValidateOptions.class.getName()));
        assertNotNull(IndexWithValidateOptions.options);
        assertEquals("bar", IndexWithValidateOptions.options.get("foo"));
    }

    @Test
    public void validateOptionsWithTableMetadata()
    {
        createTable("CREATE TABLE %s(k int, c int, v1 int, v2 int, PRIMARY KEY(k,c))");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c, v2) USING '%s' WITH OPTIONS = {'foo':'bar'}",
                                  IndexWithOverloadedValidateOptions.class.getName()));
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        assertEquals(table, IndexWithOverloadedValidateOptions.table);
        assertNotNull(IndexWithOverloadedValidateOptions.options);
        assertEquals("bar", IndexWithOverloadedValidateOptions.options.get("foo"));
    }

    @Test
    public void testFailing2iFlush() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, value int)");
        createIndex("CREATE CUSTOM INDEX IF NOT EXISTS ON %s(value) USING 'org.apache.cassandra.index.CustomIndexTest$BrokenCustom2I'");

        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, value) VALUES (?, ?)", i, i);

        try
        {
            flush();
            fail("Exception should have been propagated");
        }
        catch (Throwable t)
        {
            assertTrue(t.getMessage().contains("Broken2I"));
        }

        // SSTables remain uncommitted.
        assertEquals(0, getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables().tryList().length);
    }

    @Test
    public void indexBuildingPagesLargePartitions() throws Throwable
    {
        createTable("CREATE TABLE %s(k int, c int, v int, PRIMARY KEY(k,c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SecondaryIndexManager indexManager = cfs.indexManager;
        int totalRows = SimulateConcurrentFlushingIndex.ROWS_IN_PARTITION;
        // Insert a single wide partition to be indexed
        for (int i = 0; i < totalRows; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", i, i);
        Util.flush(cfs);

        // Create the index, which won't automatically start building
        String indexName = "build_single_partition_idx";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'",
                                  indexName, SimulateConcurrentFlushingIndex.class.getName()));
        SimulateConcurrentFlushingIndex index = (SimulateConcurrentFlushingIndex) indexManager.getIndexByName(indexName);

        // Index the partition with an Indexer which artificially simulates additional concurrent
        // flush activity by periodically issuing barriers on the read & write op groupings
        DecoratedKey targetKey = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(0));
        indexManager.indexPartition(targetKey, Collections.singleton(index), PageSize.inRows(totalRows / 10));

        // When indexing is done check that:
        // * The base table's read ordering at finish was > the one at the start (i.e. that
        //   we didn't hold a single read OpOrder.Group for the whole operation.
        // * That multiple write OpOrder.Groups were used to perform the writes to the index
        // * That all operations are complete, that none of the relevant OpOrder.Groups are
        //   marked as blocking progress and that all the barriers' ops are considered done.
        assertTrue(index.readOrderingAtFinish.compareTo(index.readOrderingAtStart) > 0);
        assertTrue(index.writeGroups.size() > 1);
        assertFalse(index.readOrderingAtFinish.isBlocking());
        index.writeGroups.forEach(group -> assertFalse(group.isBlocking()));
        index.readBarriers.forEach(b -> assertTrue(b.getSyncPoint().isFinished()));
        index.writeBarriers.forEach(b -> {
            b.await(); // Keyspace.writeOrder is global, so this might be temporally blocked by other tests
            assertTrue(b.getSyncPoint().isFinished());
        });
    }

    @Test
    public void partitionIndexTest() throws Throwable
    {
        createTable("CREATE TABLE %s(k int, c int, v int, s int static, PRIMARY KEY(k,c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 1, 1, 1);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 1, 2, 2);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 1, 3, 3);

        execute("INSERT INTO %s (k, c) VALUES (?, ?)", 2, 2);

        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 3, 1, 1);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 3, 2, 2);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 3, 3, 3);
        execute("DELETE FROM %s WHERE k = ? AND c >= ?", 3, 3);
        execute("DELETE FROM %s WHERE k = ? AND c <= ?", 3, 1);

        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 4, 1, 1);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 4, 2, 2);
        execute("DELETE FROM %s WHERE k = ? AND c = ?", 4, 1);

        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 5, 1, 1);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 5, 2, 2);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 5, 3, 3);
        execute("DELETE FROM %s WHERE k = ?", 5);

        Util.flush(cfs);

        String indexName = "partition_index_test_idx";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'",
                                  indexName, StubIndex.class.getName()));

        SecondaryIndexManager indexManager = cfs.indexManager;
        StubIndex index = (StubIndex) indexManager.getIndexByName(indexName);

        DecoratedKey targetKey;
        for (int pageSize = 1; pageSize <= 5; pageSize++)
        {
            targetKey = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(1));
            indexManager.indexPartition(targetKey, Collections.singleton(index), PageSize.inRows(pageSize));
            assertEquals(3, index.rowsInserted.size());
            assertEquals(0, index.rangeTombstones.size());
            assertTrue(index.partitionDeletions.get(0).isLive());
            index.reset();
        }

        for (int pageSize = 1; pageSize <= 5; pageSize++)
        {
            targetKey = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(2));
            indexManager.indexPartition(targetKey, Collections.singleton(index), PageSize.inRows(pageSize));
            assertEquals(1, index.rowsInserted.size());
            assertEquals(0, index.rangeTombstones.size());
            assertTrue(index.partitionDeletions.get(0).isLive());
            index.reset();
        }

        for (int pageSize = 1; pageSize <= 5; pageSize++)
        {
            targetKey = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(3));
            indexManager.indexPartition(targetKey, Collections.singleton(index), PageSize.inRows(pageSize));
            assertEquals(1, index.rowsInserted.size());
            assertEquals(2, index.rangeTombstones.size());
            assertTrue(index.partitionDeletions.get(0).isLive());
            index.reset();
        }

        for (int pageSize = 1; pageSize <= 5; pageSize++)
        {
            targetKey = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(5));
            indexManager.indexPartition(targetKey, Collections.singleton(index), PageSize.inRows(pageSize));
            assertEquals(1, index.partitionDeletions.size());
            assertFalse(index.partitionDeletions.get(0).isLive());
            index.reset();
        }
    }

    @Test
    public void partitionIsNotOverIndexed() throws Throwable
    {
        createTable("CREATE TABLE %s(k int, c int, v int, PRIMARY KEY(k,c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SecondaryIndexManager indexManager = cfs.indexManager;

        int totalRows = 1;

        // Insert a single row partition to be indexed
        for (int i = 0; i < totalRows; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", i, i);
        Util.flush(cfs);

        // Create the index, which won't automatically start building
        String indexName = "partition_overindex_test_idx";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'",
                                  indexName, StubIndex.class.getName()));
        StubIndex index = (StubIndex) indexManager.getIndexByName(indexName);

        // Index the partition
        DecoratedKey targetKey = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(0));
        indexManager.indexPartition(targetKey, Collections.singleton(index), PageSize.inRows(totalRows));

        // Assert only one partition is counted
        assertEquals(1, index.beginCalls);
        assertEquals(1, index.finishCalls);
    }

    @Test
    public void rangeTombstoneTest() throws Throwable
    {
        createTable("CREATE TABLE %s(k int, c int, v int, v2 int, PRIMARY KEY(k,c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SecondaryIndexManager indexManager = cfs.indexManager;

        // Insert a single range tombstone
        execute("DELETE FROM %s WHERE k=1 and c > 2");
        Util.flush(cfs);

        // Create the index, which won't automatically start building
        String indexName = "range_tombstone_idx";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'",
                                  indexName, StubIndex.class.getName()));
        String indexName2 = "range_tombstone_idx2";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v2) USING '%s'",
                                  indexName2, StubIndex.class.getName()));

        StubIndex index = (StubIndex) indexManager.getIndexByName(indexName);
        StubIndex index2 = (StubIndex) indexManager.getIndexByName(indexName2);

        // Index the partition
        DecoratedKey targetKey = getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(1));
        indexManager.indexPartition(targetKey, Sets.newHashSet(index, index2), PageSize.inRows(1));

        // and both indexes should have the same range tombstone
        assertEquals(index.rangeTombstones, index2.rangeTombstones);
    }


    // Used for index creation above
    @SuppressWarnings("unused")
    public static class BrokenCustom2I extends StubIndex
    {
        public BrokenCustom2I(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public Callable<?> getBlockingFlushTask()
        {
            throw new RuntimeException("Broken2I");
        }
    }

    private void testCreateIndex(String indexName, String... targetColumnNames)
    {
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(%s) USING '%s'",
                                  indexName, String.join(",", targetColumnNames), StubIndex.class.getName()));
        assertIndexCreated(indexName, targetColumnNames);
    }

    private void assertIndexCreated(String name, String... targetColumnNames)
    {
        assertIndexCreated(name, new HashMap<>(), targetColumnNames);
    }

    private void assertIndexCreated(String name, Map<String, String> options, String... targetColumnNames)
    {
        List<IndexTarget> targets = Arrays.stream(targetColumnNames)
                                          .map(s -> new IndexTarget(ColumnIdentifier.getInterned(s, true), IndexTarget.Type.SIMPLE))
                                          .collect(Collectors.toList());
        assertIndexCreated(name, options, targets);
    }

    private void assertIndexCreated(String name, Map<String, String> options, List<IndexTarget> targets)
    {
        // all tests here use StubIndex as the custom index class,
        // so add that to the map of options
        options.put(CUSTOM_INDEX_OPTION_NAME, StubIndex.class.getName());
        IndexMetadata expected = IndexMetadata.fromIndexTargets(targets, name, IndexMetadata.Kind.CUSTOM, options);
        Indexes indexes = getCurrentColumnFamilyStore().metadata().indexes;
        for (IndexMetadata actual : indexes)
            if (actual.equals(expected))
                return;

        fail(String.format("Index %s not found", expected));
    }

    private static IndexTarget indexTarget(String name, IndexTarget.Type type)
    {
        return new IndexTarget(ColumnIdentifier.getInterned(name, true), type);
    }

    public static final class CountMetadataReloadsIndex extends StubIndex
    {
        private final AtomicInteger reloads = new AtomicInteger(0);

        public CountMetadataReloadsIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public void reset()
        {
            super.reset();
            reloads.set(0);
        }

        public Callable<?> getMetadataReloadTask(IndexMetadata indexMetadata)
        {
            return reloads::incrementAndGet;
        }
    }

    public static final class IndexIncludedInBuild extends StubIndex
    {
        public IndexIncludedInBuild(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public boolean shouldBuildBlocking()
        {
            return true;
        }
    }

    public static final class UTF8ExpressionIndex extends StubIndex
    {
        public UTF8ExpressionIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public AbstractType<?> customExpressionValueType()
        {
            return UTF8Type.instance;
        }
    }

    public static final class Int32ExpressionIndex extends StubIndex
    {
        public Int32ExpressionIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public AbstractType<?> customExpressionValueType()
        {
            return Int32Type.instance;
        }
    }

    public static final class SettableSelectivityIndex extends StubIndex
    {
        private int searchersProvided = 0;
        private long estimatedResultRows = 0;

        public SettableSelectivityIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public void setEstimatedResultRows(long estimate)
        {
            estimatedResultRows = estimate;
        }

        public long getEstimatedResultRows()
        {
            return estimatedResultRows;
        }

        public Searcher searcherFor(ReadCommand command)
        {
            searchersProvided++;
            return super.searcherFor(command);
        }
    }

    public static final class IndexExcludedFromBuild extends StubIndex
    {
        public IndexExcludedFromBuild(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public boolean shouldBuildBlocking()
        {
            return false;
        }
    }

    public static final class NoCustomExpressionsIndex extends StubIndex
    {
        public NoCustomExpressionsIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public AbstractType<?> customExpressionValueType()
        {
            return null;
        }
    }

    public static final class AlwaysRejectIndex extends StubIndex
    {
        public AlwaysRejectIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public void validate(ReadCommand command) throws InvalidRequestException
        {
            throw new InvalidRequestException("None shall pass");
        }

        public Searcher searcherFor(ReadCommand command)
        {
            throw new InvalidRequestException("None shall pass (though I'd have expected to fail faster)");
        }
    }

    public static final class IndexWithValidateOptions extends StubIndex
    {
        public static Map<String, String> options;

        public IndexWithValidateOptions(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @SuppressWarnings("unused")
        public static Map<String, String> validateOptions(Map<String, String> options)
        {
            IndexWithValidateOptions.options = options;
            return new HashMap<>();
        }
    }

    public static final class IndexWithOverloadedValidateOptions extends StubIndex
    {
        public static TableMetadata table;
        public static Map<String, String> options;

        public IndexWithOverloadedValidateOptions(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @SuppressWarnings("unused")
        public static Map<String, String> validateOptions(Map<String, String> options, TableMetadata table)
        {
            IndexWithOverloadedValidateOptions.options = options;
            IndexWithOverloadedValidateOptions.table = table;
            return new HashMap<>();
        }
    }

    public static final class SimulateConcurrentFlushingIndex extends StubIndex
    {
        ColumnFamilyStore baseCfs;
        AtomicInteger indexedRowCount = new AtomicInteger(0);

        OpOrder.Group readOrderingAtStart = null;
        OpOrder.Group readOrderingAtFinish = null;
        Set<OpOrder.Group> writeGroups = new HashSet<>();
        List<OpOrder.Barrier> readBarriers = new ArrayList<>();
        List<OpOrder.Barrier> writeBarriers = new ArrayList<>();

        static final int ROWS_IN_PARTITION = 1000;

        public SimulateConcurrentFlushingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            this.baseCfs = baseCfs;
        }

        // When indexing an entire partition 2 potential problems can be caused by
        // whilst holding a single read & a single write OpOrder.Group.
        // * By holding a write group too long, flushes are blocked
        // * Holding a read group for too long prevents the memory from flushed memtables
        //   from being reclaimed.
        // See CASSANDRA-12796 for details.
        // To test that the index builder pages through a large partition, using
        // finer grained OpOrder.Groups we write a "large" partition to disk, then
        // kick off an index build on it, using this indexer.
        // To simulate concurrent flush activity, we periodically issue barriers on
        // the current read and write groups.
        // When we're done indexing the partition, the test checks the states of the
        // various OpOrder.Groups, which it can obtain from this index.

        @Override
        public Indexer indexerFor(final DecoratedKey key,
                                  RegularAndStaticColumns columns,
                                  long nowInSec,
                                  WriteContext ctx,
                                  IndexTransaction.Type transactionType,
                                  Memtable memtable)
        {
            CassandraWriteContext cassandraWriteContext = (CassandraWriteContext) ctx;
            if (readOrderingAtStart == null)
                readOrderingAtStart = baseCfs.readOrdering.getCurrent();

            writeGroups.add(cassandraWriteContext.getGroup());

            return new Indexer()
            {
                public void begin()
                {
                    // to simulate other activity on base table during indexing, issue
                    // barriers on the read and write orderings. This is analogous to
                    // what happens when other flushes are being processed during the
                    // indexing of a partition
                    OpOrder.Barrier readBarrier = baseCfs.readOrdering.newBarrier();
                    readBarrier.issue();
                    readBarriers.add(readBarrier);
                    OpOrder.Barrier writeBarrier = Keyspace.writeOrder.newBarrier();
                    writeBarrier.issue();
                    writeBarriers.add(writeBarrier);
                }

                public void insertRow(Row row)
                {
                    indexedRowCount.incrementAndGet();
                }

                public void finish()
                {
                    // we've indexed all rows in the target partition,
                    // grab the read OpOrder.Group for the base CFS so
                    // we can compare it with the starting group
                    if (indexedRowCount.get() < ROWS_IN_PARTITION)
                        readOrderingAtFinish = baseCfs.readOrdering.getCurrent();
                }

                public void partitionDelete(DeletionTime deletionTime)
                {
                }

                public void rangeTombstone(RangeTombstone tombstone)
                {
                }

                public void updateRow(Row oldRowData, Row newRowData)
                {
                }

                public void removeRow(Row row)
                {
                }
            };
        }
    }


    @Test
    public void testFlushObserver() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        String indexName = "test_index_with_flush_observer";
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v) USING '%s'",
                                  indexName, IndexWithFlushObserver.class.getName()));

        execute("INSERT INTO %s (k, c, s, v) VALUES (?, ?, ?, ?)", 0, 0, 0, 0);
        execute("INSERT INTO %s (k, c, s, v) VALUES (?, ?, ?, ?)", 0, 1, 1, 1);
        execute("INSERT INTO %s (k, c, s, v) VALUES (?, ?, ?, ?)", 1, 0, 2, 2);
        execute("INSERT INTO %s (k, c, s, v) VALUES (?, ?, ?, ?)", 1, 1, 3, 3);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SecondaryIndexManager indexManager = cfs.indexManager;
        IndexWithFlushObserver index = (IndexWithFlushObserver) indexManager.getIndexByName(indexName);

        assertEquals(0, index.beginFlushCalls.get());
        assertEquals(0, index.flushedPartitions.get());
        assertEquals(0, index.flushedStaticRows.get());
        assertEquals(0, index.flushedUnfiltereds.get());
        assertEquals(0, index.completeFlushCalls.get());

        cfs.forceBlockingFlush(FlushReason.UNIT_TESTS);

        assertEquals(1, index.beginFlushCalls.get());
        assertEquals(2, index.flushedPartitions.get());
        assertEquals(2, index.flushedStaticRows.get());
        assertEquals(4, index.flushedUnfiltereds.get());
        assertEquals(1, index.completeFlushCalls.get());

        execute("DELETE FROM %s WHERE k=?", 0);
        execute("DELETE FROM %s WHERE k=? AND c>=?", 1, 1);
        index.reset();
        cfs.forceBlockingFlush(FlushReason.UNIT_TESTS);

        assertEquals(1, index.beginFlushCalls.get());
        assertEquals(2, index.flushedPartitions.get());
        assertEquals(0, index.flushedStaticRows.get()); // flushed data has no static values..
        assertEquals(2, index.flushedUnfiltereds.get());
        assertEquals(1, index.completeFlushCalls.get());
    }

    /**
     * A {@link StubIndex} using a {@link SSTableFlushObserver} that just keeps count of operations.
     */
    public static final class IndexWithFlushObserver extends StubIndex
    {

        AtomicInteger beginFlushCalls = new AtomicInteger();
        AtomicInteger flushedPartitions = new AtomicInteger();
        AtomicInteger flushedStaticRows = new AtomicInteger();
        AtomicInteger flushedUnfiltereds = new AtomicInteger();
        AtomicInteger completeFlushCalls = new AtomicInteger();

        public IndexWithFlushObserver(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void reset()
        {
            super.reset();
            beginFlushCalls.set(0);
            flushedPartitions.set(0);
            flushedStaticRows.set(0);
            flushedUnfiltereds.set(0);
            completeFlushCalls.set(0);
        }

        @Override
        public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker)
        {
            return new SSTableFlushObserver()
            {

                @Override
                public void begin()
                {
                    beginFlushCalls.incrementAndGet();
                }

                @Override
                public void startPartition(DecoratedKey key, long keyPosition, long keyPositionForSASI)
                {
                    flushedPartitions.incrementAndGet();
                }

                @Override
                public void staticRow(Row staticRow)
                {
                    flushedStaticRows.incrementAndGet();
                }

                @Override
                public void nextUnfilteredCluster(Unfiltered unfiltered)
                {
                    flushedUnfiltereds.incrementAndGet();
                }

                @Override
                public void complete(SSTable sstable)
                {
                    completeFlushCalls.incrementAndGet();
                }
            };
        }
    }

    /**
     * Verify that writes for indexes in the same {@link Index.Group} are grouped.
     */
    @Test
    public void testGroupedWrites() throws Throwable
    {
        // create the schema with two indexes in the same group
        String indexClassName = IndexWithSharedGroup.class.getName();
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k,c))");
        createIndex(String.format("CREATE CUSTOM INDEX grouped_index_c ON %%s(c) USING '%s'", indexClassName));
        createIndex(String.format("CREATE CUSTOM INDEX grouped_index_v ON %%s(v) USING '%s'", indexClassName));

        // retrieve the indexes and their shared group
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SecondaryIndexManager indexManager = cfs.indexManager;
        StubIndex index1 = (IndexWithSharedGroup) indexManager.getIndexByName("grouped_index_c");
        StubIndex index2 = (IndexWithSharedGroup) indexManager.getIndexByName("grouped_index_v");
        IndexWithSharedGroup.Group group = indexManager.listIndexGroups()
                                                       .stream()
                                                       .filter(g -> g instanceof IndexWithSharedGroup.Group)
                                                       .map(g -> (IndexWithSharedGroup.Group) g)
                                                       .findAny()
                                                       .orElseThrow(AssertionError::new);

        // verify that row insertions get to the index group and they are propagated to their members
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, 0, 0);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 0, 1, 1);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 1, 0, 3);
        assertEquals(3, group.rowsInserted.get());
        assertEquals(3, index1.rowsInserted.size());
        assertEquals(3, index2.rowsInserted.size());

        // verify that row updates get to the index group and they are propagated to their members
        execute("UPDATE %s SET v=? WHERE k=? AND c=?", 10, 0, 0);
        execute("UPDATE %s SET v=? WHERE k=? AND c=?", 10, 1, 0);
        assertEquals(2, group.rowsUpdated.get());
        assertEquals(2, index1.rowsUpdated.size());
        assertEquals(2, index2.rowsUpdated.size());

        // verify that partition deletions get to the index group and its members
        ReadCommand cmd = Util.cmd(cfs, 0).build();
        try (ReadExecutionController executionController = cmd.executionController();
             UnfilteredPartitionIterator iterator = cmd.executeLocally(executionController))
        {
            assertTrue(iterator.hasNext());
            cfs.indexManager.deletePartition(iterator.next(), FBUtilities.nowInSeconds());
        }
        assertEquals(1, group.partitionDeletions.get());
        assertEquals(1, index1.partitionDeletions.size());
        assertEquals(1, index2.partitionDeletions.size());

        // verify that the row deletions produced by the previous partition deletion get to the group and its members
        assertEquals(2, group.rowsDeleted.get());
        assertEquals(2, index1.rowsDeleted.size());
        assertEquals(2, index2.rowsDeleted.size());

        // verify that range tombstones get to the index group and its members
        execute("DELETE FROM %s WHERE k=? AND c>?", 0, 0);
        execute("DELETE FROM %s WHERE k=? AND c>?", 1, 1);
        assertEquals(2, group.rangeTombstones.get());
        assertEquals(2, index1.rangeTombstones.size());
        assertEquals(2, index2.rangeTombstones.size());

        // verify the total number of begin calls
        assertEquals(10, group.beginCalls.get());
        assertEquals(10, index1.beginCalls);
        assertEquals(10, index2.beginCalls);

        // verify the total number of finish calls
        assertEquals(10, group.finishCalls.get());
        assertEquals(10, index1.finishCalls);
        assertEquals(10, index2.finishCalls);

        // flush the previous data to get rid of it, reset the group counters and flush a new memtable
        cfs.forceBlockingFlush(FlushReason.UNIT_TESTS);
        group.reset();
        execute("INSERT INTO %s (k, s) VALUES (?, ?)", 1, 0);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 1, 0, 0);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 1, 1, 0);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 2, 0, 0);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 2, 1, 0);
        execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", 2, 2, 0);
        execute("DELETE FROM %s WHERE k=? AND c=?", 2, 3);
        execute("DELETE FROM %s WHERE k=?", 3);
        cfs.forceBlockingFlush(FlushReason.UNIT_TESTS);

        // verify that the flush observer calls get only once to the group
        assertEquals(1, group.beginFlushCalls.get());
        assertEquals(3, group.flushedPartitions.get());
        assertEquals(3, group.flushedStaticRows.get());
        assertEquals(6, group.flushedUnfiltereds.get());
        assertEquals(1, group.completeFlushCalls.get());

        // verify that the index rebuilds can be directed only to the first index
        group.reset();
        indexManager.rebuildIndexesBlocking(Collections.singleton(index1.getIndexMetadata().name));
        assertEquals(8, group.rowsInserted.get());
        assertEquals(8, index1.rowsInserted.size());
        assertEquals(0, index2.rowsInserted.size());

        // verify that the index rebuilds can be directed only to the second index
        group.reset();
        indexManager.rebuildIndexesBlocking(Collections.singleton(index2.getIndexMetadata().name));
        assertEquals(8, group.rowsInserted.get());
        assertEquals(0, index1.rowsInserted.size());
        assertEquals(8, index2.rowsInserted.size());
    }

    @Test
    public void testIndexGroupsInstancesManagement() throws Throwable
    {
        Assume.assumeTrue("Test does not work with different default secondary index",
                          DatabaseDescriptor.getDefaultSecondaryIndex().equals(CassandraIndex.NAME));
        String indexClassName = IndexWithSharedGroup.class.getName();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v1 int, v2 int, v3 int, v4 int, v5 int)");
        SecondaryIndexManager indexManager = getCurrentColumnFamilyStore().indexManager;

        // create two indexes belonging to the same group and verify that only one group is added to the manager
        String idx1 = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v1) USING '%s'", indexClassName));
        String idx2 = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v2) USING '%s'", indexClassName));
        Supplier<IndexWithSharedGroup.Group> groupSupplier = () -> indexManager.listIndexGroups()
                                                                               .stream()
                                                                               .filter(g -> g instanceof IndexWithSharedGroup.Group)
                                                                               .map(g -> (IndexWithSharedGroup.Group) g)
                                                                               .findAny().orElse(null);

        IndexWithSharedGroup.Group group = groupSupplier.get();
        // verify that only one group has been added to the manager
        assertEquals(2, indexManager.listIndexes().size());
        assertEquals(1, indexManager.listIndexGroups().size());
        assertEquals(2, group.indexes.size());

        // create two indexes belonging to their own singleton group and verify that two groups are added to the manager
        String idx3 = createIndex("CREATE INDEX ON %s(v3)");
        String idx4 = createIndex("CREATE INDEX ON %s(v4)");
        assertEquals(4, indexManager.listIndexes().size());
        assertEquals(3, indexManager.listIndexGroups().size());

        // create another index to the shared group and verify that they are added to the existing group instance
        String idx5 = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v5) USING '%s'", indexClassName));
        assertEquals(5, indexManager.listIndexes().size());
        assertEquals(3, indexManager.listIndexGroups().size());
        assertEquals(3, group.indexes.size());

        // drop one of the shared group members and verify that the manager still has the same group count
        dropIndex("DROP INDEX %s." + idx1);
        assertEquals(4, indexManager.listIndexes().size());
        assertEquals(3, indexManager.listIndexGroups().size());
        assertEquals(2, group.indexes.size());

        // drop the standalone indexes and verify that their singleton groups are removed from the manager
        dropIndex("DROP INDEX %s." + idx3);
        dropIndex("DROP INDEX %s." + idx4);
        assertEquals(2, indexManager.listIndexes().size());
        assertEquals(1, indexManager.listIndexGroups().size());

        // drop the remaining members of the shared group and verify that it is removed manager
        dropIndex("DROP INDEX %s." + idx2);
        dropIndex("DROP INDEX %s." + idx5);
        assertEquals(0, indexManager.listIndexes().size());
        assertEquals(0, indexManager.listIndexGroups().size());
        assertNull(groupSupplier.get());

        // create the sharing group members again and verify that they are added to the new group instance
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v1) USING '%s'", idx1, indexClassName));
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v2) USING '%s'", idx2, indexClassName));
        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(v3) USING '%s'", idx3, indexClassName));
        assertEquals(3, indexManager.listIndexes().size());
        assertEquals(1, indexManager.listIndexGroups().size());

        IndexWithSharedGroup.Group newGroup = groupSupplier.get();
        assertNotSame(group, newGroup);
        assertEquals(3, newGroup.indexes.size());
    }

    /**
     * {@link StubIndex} implementation that uses the same {@link Index.Group} for all its instances.
     * That group keeps count of the calls and passes them to its members.
     */
    public static class IndexWithSharedGroup extends StubIndex
    {
        public IndexWithSharedGroup(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean shouldBuildBlocking()
        {
            return true;
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Group.Key(Group.class), Group::new);
        }

        @Override
        public void unregister(IndexRegistry registry)
        {
            registry.unregisterIndex(this, new Group.Key(Group.class));
        }

        private static class Group implements Index.Group
        {
            Map<String, IndexWithSharedGroup> indexes = Maps.newConcurrentMap();

            AtomicInteger beginCalls = new AtomicInteger();
            AtomicInteger finishCalls = new AtomicInteger();
            AtomicInteger partitionDeletions = new AtomicInteger();
            AtomicInteger rangeTombstones = new AtomicInteger();
            AtomicInteger rowsInserted = new AtomicInteger();
            AtomicInteger rowsDeleted = new AtomicInteger();
            AtomicInteger rowsUpdated = new AtomicInteger();

            AtomicInteger beginFlushCalls = new AtomicInteger();
            AtomicInteger flushedPartitions = new AtomicInteger();
            AtomicInteger flushedStaticRows = new AtomicInteger();
            AtomicInteger flushedUnfiltereds = new AtomicInteger();
            AtomicInteger completeFlushCalls = new AtomicInteger();

            public void reset()
            {
                beginCalls.set(0);
                finishCalls.set(0);
                partitionDeletions.set(0);
                rangeTombstones.set(0);
                rowsInserted.set(0);
                rowsDeleted.set(0);
                rowsUpdated.set(0);
                beginFlushCalls.set(0);
                flushedPartitions.set(0);
                flushedStaticRows.set(0);
                flushedUnfiltereds.set(0);
                completeFlushCalls.set(0);
                indexes.values().forEach(IndexWithSharedGroup::reset);
            }

            @Override
            public Set<Index> getIndexes()
            {
                return ImmutableSet.copyOf(indexes.values());
            }

            @Override
            public void addIndex(Index index)
            {
                indexes.put(index.getIndexMetadata().name, (IndexWithSharedGroup) index);
            }

            @Override
            public void removeIndex(Index index)
            {
                indexes.remove(index.getIndexMetadata().name);
            }

            @Override
            public boolean containsIndex(Index index)
            {
                return indexes.containsKey(index.getIndexMetadata().name);
            }

            @Override
            public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                            DecoratedKey key,
                                            RegularAndStaticColumns columns,
                                            long nowInSec,
                                            WriteContext context,
                                            IndexTransaction.Type transactionType,
                                            Memtable memtable)
            {
                Set<Index.Indexer> indexers = indexes.values()
                                                     .stream()
                                                     .filter(indexSelector)
                                                     .map(i -> i.indexerFor(key, columns, nowInSec, context, transactionType, memtable))
                                                     .filter(Objects::nonNull)
                                                     .collect(Collectors.toSet());

                return indexers.isEmpty() ? null : new Index.Indexer()
                {

                    @Override
                    public void begin()
                    {
                        beginCalls.incrementAndGet();
                        indexers.forEach(Indexer::begin);
                    }

                    @Override
                    public void partitionDelete(DeletionTime deletionTime)
                    {
                        partitionDeletions.incrementAndGet();
                        indexers.forEach(indexer -> indexer.partitionDelete(deletionTime));
                    }

                    @Override
                    public void rangeTombstone(RangeTombstone tombstone)
                    {
                        rangeTombstones.incrementAndGet();
                        indexers.forEach(indexer -> indexer.rangeTombstone(tombstone));
                    }

                    @Override
                    public void insertRow(Row row)
                    {
                        rowsInserted.incrementAndGet();
                        indexers.forEach(indexer -> indexer.insertRow(row));
                    }

                    @Override
                    public void removeRow(Row row)
                    {
                        rowsDeleted.incrementAndGet();
                        indexers.forEach(indexer -> indexer.removeRow(row));
                    }

                    @Override
                    public void updateRow(Row oldRow, Row newRow)
                    {
                        rowsUpdated.incrementAndGet();
                        indexers.forEach(indexer -> indexer.updateRow(oldRow, newRow));
                    }

                    @Override
                    public void finish()
                    {
                        finishCalls.incrementAndGet();
                        indexers.forEach(Indexer::finish);
                    }
                };
            }

            @Override
            public IndexWithSharedGroupQueryPlan queryPlanFor(RowFilter rowFilter)
            {
                for (RowFilter.Expression e : rowFilter.withoutDisjunctions().expressions())
                {
                    for (Index index : indexes.values())
                    {
                        if (index.supportsExpression(e))
                            return new IndexWithSharedGroupQueryPlan(index, index.getPostIndexQueryFilter(rowFilter), indexes.values());
                    }
                }

                return null;
            }

            @Override
            public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker, TableMetadata tableMetadata, long keyCount)
            {
                Set<SSTableFlushObserver> observers = indexes.values()
                                                             .stream()
                                                             .map(i -> i.getFlushObserver(descriptor, tracker))
                                                             .filter(Objects::nonNull)
                                                             .collect(Collectors.toSet());

                return new SSTableFlushObserver()
                {

                    @Override
                    public void begin()
                    {
                        beginFlushCalls.incrementAndGet();
                        observers.forEach(SSTableFlushObserver::begin);
                    }

                    @Override
                    public void startPartition(DecoratedKey key, long position, long keyPositionForSASI)
                    {
                        flushedPartitions.incrementAndGet();
                        observers.forEach(o -> o.startPartition(key, position, keyPositionForSASI));
                    }

                    @Override
                    public void staticRow(Row staticRow)
                    {
                        flushedStaticRows.incrementAndGet();
                        observers.forEach(o -> o.staticRow(staticRow));
                    }

                    @Override
                    public void nextUnfilteredCluster(Unfiltered unfiltered)
                    {
                        flushedUnfiltereds.incrementAndGet();
                        observers.forEach(o -> o.nextUnfilteredCluster(unfiltered));
                    }

                    @Override
                    public void complete(SSTable sstable)
                    {
                        completeFlushCalls.incrementAndGet();
                        observers.forEach(obs -> obs.complete(sstable));
                    }
                };
            }

            @Override
            public Set<Component> componentsForNewSSTable()
            {
                return Collections.emptySet();
            }

            @Override
            public Set<Component> activeComponents(SSTableReader sstable)
            {
                return Collections.emptySet();
            }
        }

        private static class IndexWithSharedGroupQueryPlan extends SingletonIndexQueryPlan
        {
            private final Set<Index> indexes;

            public <T extends Index> IndexWithSharedGroupQueryPlan(Index index, RowFilter postIndexFilter, Collection<T> indexes)
            {
                super(index, postIndexFilter);
                this.indexes = ImmutableSet.copyOf(indexes);
            }

            @Override
            public Set<Index> getIndexes()
            {
                return indexes;
            }
        }
    }
}
