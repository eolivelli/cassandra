/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.cql3.statements;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;
import javax.annotation.Nullable;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.InvalidConfigurationInQueryException;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.CreateIndexStatement;
import org.apache.cassandra.cql3.statements.schema.DropIndexStatement;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.internal.CustomCassandraIndex;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.transport.messages.ErrorMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;


public class CreateIndexStatementTest extends CQLTester
{
    private static final String USING_DEFINITION_INDEX = " USING '" + DefinitionIndex.class.getName() + "'";

    @BeforeClass
    public static void setup() throws Exception
    {
        SchemaLoader.createKeyspace("ks", KeyspaceParams.simple(1));
        QueryProcessor.executeOnceInternal("CREATE TABLE ks.tbl (k int, c int, v int, primary key (k, c))");
    }

    private void assertNoIndex(String indexName, String indexClass) throws Throwable
    {
        try
        {
            executeNet("DESCRIBE INDEX ks." + indexName);
            fail(String.format("Expected InvalidQueryException caused by a missing index [%s]", indexClass));
        }
        catch (InvalidQueryException e)
        {
            assertTrue(String.format("Index '%s' found", indexClass),
                       e.getMessage().contains(indexName + "' not found"));
        }
    }

    @Test
    public void dseIndexCreationShouldBeIgonerWithWarning() throws Throwable
    {
        for (String indexClass : CreateIndexStatement.DSE_INDEXES)
        {
            // should not throw
            ResultSet rows = executeNet(String.format("CREATE CUSTOM INDEX index_name ON ks.tbl (v) USING '%s'", indexClass));

            assertTrue(String.format("Custom DSE index '%s' creation not applied", indexClass),
                       rows.wasApplied()); // the command is ignored

            String warning = rows.getAllExecutionInfo().get(0).getWarnings().get(0);
            assertTrue(String.format("Custom DSE index '%s' creation should cause a warning", indexClass),
                       warning.contains("DSE custom index"));

            assertNoIndex("index_name", indexClass);
        }
    }

    @Test(expected=InvalidConfigurationInQueryException.class)
    public void unknownCustomIndexCreationFails() throws Throwable
    {
        String indexClass = "org.apache.cassandra.index.sasi.SASIIndex";
        executeNet(String.format("CREATE CUSTOM INDEX index_name ON ks.tbl (v) USING '%s'", indexClass));
    }

    @Test
    public void unknownCustomIndexCreationIgnored() throws Throwable
    {
        Boolean previous = CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.setBoolean(true);
        try
        {
            String indexClass = "org.apache.cassandra.index.sasi.SASIIndex";
            // should not throw
            ResultSet rows = executeNet(String.format("CREATE CUSTOM INDEX index_name ON ks.tbl (v) USING '%s'", indexClass));

            assertTrue(rows.wasApplied());

            String warning = rows.getAllExecutionInfo().get(0).getWarnings().get(0);
            assertTrue(String.format("Custom index '%s' creation shoud cause warning", indexClass),
                       warning.contains(String.format("Index index_name was not created. Unknown custom index (%s)", indexClass)));

            assertNoIndex("index_name", indexClass);
        }
        finally
        {
            if (null != previous)
                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.setBoolean((boolean)previous);
            else
                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.reset();
        }
    }

    @Before
    public void resetDefinitionIndex()
    {
        DefinitionIndex.staticCalls.clear();
        DefinitionIndex.refuse = false;
    }

    @Test
    public void completedOptionsAreStoredInTheSchema() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX +
                    " WITH OPTIONS = { 'paths': 'b, a', 'nonce': 'mine' }");

        Map<String, String> options = index("idx").options;
        assertThat(withoutNonce(options)).containsOnly(Map.entry("class_name", DefinitionIndex.class.getName()),
                                                       Map.entry("target", "v"),
                                                       Map.entry("paths", "a,b"),
                                                       Map.entry("limit", "5"));
        assertThat(options.get("nonce")).isNotNull().isNotEqualTo("mine");
        assertThat(DefinitionIndex.staticCalls).containsExactly("completeOptions", "validateStatement");

        // the content of this table is what the other nodes receive
        assertRows(execute("SELECT options FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ? AND index_name = ?",
                           KEYSPACE, currentTable(), "idx"),
                   row(options));
    }

    @Test
    public void equalDefinitionIsFoundBeforeTheStatementRules() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, w text)");
        createIndex("CREATE CUSTOM INDEX first ON %s (v)" + USING_DEFINITION_INDEX + " WITH OPTIONS = { 'paths': 'a,b' }");
        IndexMetadata first = index("first");
        String equal = " ON %s (v)" + USING_DEFINITION_INDEX + " WITH OPTIONS = { 'limit': '5', 'paths': 'b, a' }";

        for (boolean refuse : new boolean[]{ false, true })
        {
            DefinitionIndex.refuse = refuse;
            DefinitionIndex.staticCalls.clear();

            execute("CREATE CUSTOM INDEX IF NOT EXISTS second" + equal);
            assertInvalidThrowMessage("Index second is a duplicate of existing index first",
                                      InvalidRequestException.class,
                                      "CREATE CUSTOM INDEX second" + equal);

            assertThat(currentTableMetadata().indexes).containsExactly(first);
            assertThat(DefinitionIndex.staticCalls).containsExactly("completeOptions", "sameDefinition",
                                                              "completeOptions", "sameDefinition");
        }

        // another target or another option is another definition, to which the rules apply
        for (String other : Arrays.asList(" ON %s (w)" + USING_DEFINITION_INDEX + " WITH OPTIONS = { 'paths': 'a,b' }",
                                          " ON %s (v)" + USING_DEFINITION_INDEX + " WITH OPTIONS = { 'paths': 'a' }"))
        {
            DefinitionIndex.refuse = true;
            assertInvalidThrowMessage("refused by the index class",
                                      InvalidRequestException.class,
                                      "CREATE CUSTOM INDEX IF NOT EXISTS second" + other);
            assertThat(currentTableMetadata().indexes).containsExactly(first);

            DefinitionIndex.refuse = false;
            createIndex("CREATE CUSTOM INDEX IF NOT EXISTS second" + other);
            assertThat(currentTableMetadata().indexes).hasSize(2);
            dropIndex("DROP INDEX %s.second");
        }
    }

    @Test
    public void equalDefinitionIsFoundUnderAnAliasOfTheClass() throws Throwable
    {
        String className = DefinitionIndex.class.getName();
        IndexMetadata.loadTrustedIndexImplementations(className);
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX other ON %s (v) USING '" + StubIndex.class.getName() + '\'');
            createIndex("CREATE CUSTOM INDEX first ON %s (v)" + USING_DEFINITION_INDEX);

            // the index of the other class was not compared
            assertThat(DefinitionIndex.staticCalls).containsExactly("completeOptions", "validateStatement");

            String alias = className.substring(className.lastIndexOf('.') + 1);
            assertInvalidThrowMessage("Index second is a duplicate of existing index first",
                                      InvalidRequestException.class,
                                      "CREATE CUSTOM INDEX second ON %s (v) USING '" + alias + '\'');
        }
        finally
        {
            IndexMetadata.loadTrustedIndexImplementations(CassandraRelevantProperties.TRUSTED_INDEX_IMPLEMENTATIONS.getString());
        }
    }

    @Test
    public void indexClassCanRefuseTheDrop() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX);
        DefinitionIndex.staticCalls.clear();

        DefinitionIndex.refuse = true;
        assertInvalidThrowMessage("drop refused by the index class",
                                  InvalidRequestException.class,
                                  "DROP INDEX " + KEYSPACE + ".idx");
        assertThat(currentTableMetadata().indexes.get("idx")).isPresent();

        DefinitionIndex.refuse = false;
        execute("DROP INDEX " + KEYSPACE + ".idx");
        execute("DROP INDEX IF EXISTS " + KEYSPACE + ".idx");
        assertThat(currentTableMetadata().indexes.get("idx")).isEmpty();
        assertThat(DefinitionIndex.staticCalls).containsExactly("validateDrop", "validateDrop");

        // the drop of the table does not ask
        createIndex("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX);
        DefinitionIndex.refuse = true;
        execute("DROP TABLE %s");
        assertThat(DefinitionIndex.staticCalls).containsExactly("validateDrop", "validateDrop", "completeOptions", "validateStatement");
    }

    @Test
    public void indexWhoseClassCannotBeLoadedCanBeDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        // not in the schema of the node, which would create the index
        Map<String, String> options = Map.of("class_name", UnloadableIndex.class.getName(), "target", "v");
        TableMetadata table = currentTableMetadata();
        table = table.withSwapped(table.indexes.with(IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM, options)));
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE);
        Keyspaces schema = Keyspaces.of(keyspace.withSwapped(keyspace.tables.withSwapped(table)));

        // the first use of the class fails with another error than the next ones
        for (int i = 0; i < 2; i++)
        {
            Keyspaces dropped = new DropIndexStatement("", KEYSPACE, "idx", false).apply(schema);
            assertThat(dropped.getNullable(KEYSPACE).getTableOrViewNullable(table.name).indexes).isEmpty();
        }
    }

    @Test
    public void describedIndexCanBeCreatedAgain() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX + " WITH OPTIONS = { 'paths': 'it''s, a' }");
        Map<String, String> options = index("idx").options;
        String described = executeNet("DESCRIBE INDEX " + KEYSPACE + ".idx").one().getString("create_statement");
        assertThat(described).contains(options.get("nonce"));

        assertInvalidThrowMessage("Index copy is a duplicate of existing index idx",
                                  InvalidRequestException.class,
                                  described.replace("INDEX idx", "INDEX copy"));

        dropIndex("DROP INDEX %s.idx");
        createIndex(described);

        Map<String, String> replayed = index("idx").options;
        assertThat(withoutNonce(replayed)).isEqualTo(withoutNonce(options));
        assertThat(replayed.get("nonce")).isNotNull().isNotEqualTo(options.get("nonce"));
    }

    @Test
    public void preparedStatementCompletesTheOptionsAtEachExecution() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        PreparedStatement prepared = sessionNet().prepare(formatQuery("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX +
                                                                      " WITH OPTIONS = { 'paths': 'b, a' }"));
        assertThat(DefinitionIndex.staticCalls).isEmpty();

        sessionNet().execute(prepared.bind());
        Map<String, String> first = index("idx").options;
        dropIndex("DROP INDEX %s.idx");
        sessionNet().execute(prepared.bind());
        Map<String, String> second = index("idx").options;

        assertThat(first).containsEntry("paths", "a,b");
        assertThat(withoutNonce(second)).isEqualTo(withoutNonce(first));
        assertThat(second.get("nonce")).isNotEqualTo(first.get("nonce"));
    }

    @Test
    public void warningsOfTheIndexClassReachTheClient() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ResultSet rows = executeNet("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX);
        assertThat(rows.getExecutionInfo().getWarnings()).containsExactly("warning about idx");
    }

    @Test
    public void warningAboveTheSizeOfTheStatusesThatAnotherIndexAccepts() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a text, b text, c text, d text)");
        SizedStatusIndex.maxBytes = 0;
        assertThat(executeNet("CREATE INDEX i1 ON %s (a)").getExecutionInfo().getWarnings()).isEmpty();
        String createSized = "CREATE CUSTOM INDEX %s ON %%s (%s) USING '" + SizedStatusIndex.class.getName() + '\'';
        assertThat(executeNet(String.format(createSized, "sized1", "b")).getExecutionInfo().getWarnings()).isEmpty();

        // an index of the same class checks the size itself
        assertThat(executeNet(String.format(createSized, "sized2", "c")).getExecutionInfo().getWarnings()).isEmpty();

        String createOther = "CREATE INDEX IF NOT EXISTS i2 ON %s (d)";
        int withoutIt = IndexStatusManager.maxStatusBytes();
        int size = IndexStatusManager.maxStatusBytes(KEYSPACE, "i2");
        assertThat(size).isGreaterThan(withoutIt);
        SizedStatusIndex.maxBytes = size;
        assertThat(executeNet(createOther).getExecutionInfo().getWarnings()).isEmpty();
        assertThat(IndexStatusManager.maxStatusBytes()).isEqualTo(size);
        dropIndex("DROP INDEX %s.i2");

        SizedStatusIndex.maxBytes = size - 1;
        assertThat(executeNet(createOther).getExecutionInfo().getWarnings())
            .singleElement().asString().contains("With the new index i2 on " + KEYSPACE + '.' + currentTable())
                                          .contains(size + " bytes, more than the " + (size - 1) +
                                                    " that the index sized");
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("i2")).isNotNull();

        // nothing is created
        assertThat(executeNet(createOther).getExecutionInfo().getWarnings()).isEmpty();
    }

    @Test
    public void warningAboveTheSizeOfTheStatusesWithTwoClasses() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a text, b text, c text, d text)");
        SizedStatusIndex.maxBytes = 0;
        String create = "CREATE CUSTOM INDEX ON %%s (%s) USING '%s'";
        String sized = SizedStatusIndex.class.getName();
        String other = OtherSizedStatusIndex.class.getName();
        assertThat(executeNet(String.format(create, "a", sized)).getExecutionInfo().getWarnings()).isEmpty();
        assertThat(executeNet(String.format(create, "b", other)).getExecutionInfo().getWarnings()).hasSize(1);
        assertThat(executeNet(String.format(create, "c", other)).getExecutionInfo().getWarnings()).hasSize(1);
        assertThat(executeNet(String.format(create, "d", sized)).getExecutionInfo().getWarnings())
            .singleElement().asString().contains("With the new index on " + KEYSPACE + '.' + currentTable());
    }

    @Test
    public void errorsOfTheIndexClassReachTheClient() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        assertCreationFails("'limit': '11'", InvalidQueryException.class, "limit must be between 1 and 10");
        assertCreationFails("'fail': 'configuration'", InvalidConfigurationInQueryException.class, "bad configuration");
        assertServerError("'fail': 'unchecked'", "unchecked failure");
        assertServerError("'fail': 'null'", "must return the option class_name unchanged");
        assertServerError("'fail': 'no class_name'", "must return the option class_name unchanged");
        assertServerError("'fail': 'other class_name'", "must return the option class_name unchanged");
        DefinitionIndex.refuse = true;
        assertCreationFails("'limit': '1'", InvalidQueryException.class, "refused by the index class");
    }

    @Test
    public void checkedExceptionOfTheIndexClassIsAServerError() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        assertServerError(CheckedFailureIndex.class, "'a': 'b'", "completeOptions");
    }

    @Test
    public void classWithoutTheMethodsIsComparedByItsOptions() throws Throwable
    {
        assertComparedByItsOptions(CustomCassandraIndex.class);
    }

    @Test
    public void methodsThatAreNotStaticAreNotCalled() throws Throwable
    {
        assertComparedByItsOptions(InstanceMethodsIndex.class);
    }

    private void assertComparedByItsOptions(Class<?> indexClass) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String definition = " ON %s (v) USING '" + indexClass.getName() + '\'';
        createIndex("CREATE CUSTOM INDEX first" + definition);
        IndexMetadata first = index("first");
        assertThat(first.options).containsOnly(Map.entry("class_name", indexClass.getName()), Map.entry("target", "v"));

        execute("CREATE CUSTOM INDEX IF NOT EXISTS second" + definition);
        assertInvalidThrowMessage("Index second is a duplicate of existing index first",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX second" + definition);
        assertThat(currentTableMetadata().indexes).containsExactly(first);
        execute("DROP INDEX " + KEYSPACE + ".first");
    }

    @Test
    public void classThatIsNotAnIndexIsNotCalled() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        assertInvalidThrowMessage("does not implement the Indexer interface",
                                  ConfigurationException.class,
                                  "CREATE CUSTOM INDEX idx ON %s (v) USING '" + NotAnIndex.class.getName() + '\'');
    }

    @Test
    public void otherStatementsDoNotCallTheIndexClass() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX);
        IndexMetadata index = index("idx");
        DefinitionIndex.staticCalls.clear();
        DefinitionIndex.refuse = true;

        execute("CREATE CUSTOM INDEX IF NOT EXISTS idx ON %s (v)" + USING_DEFINITION_INDEX);
        alterTable("ALTER TABLE %s ADD w int");
        alterTable("ALTER TABLE %s WITH comment = 'changed'");
        assertThat(index("idx")).isEqualTo(index);
        assertThat(DefinitionIndex.staticCalls).isEmpty();

        DefinitionIndex.refuse = false;
        dropIndex("DROP INDEX %s.idx");
        assertThat(currentTableMetadata().indexes).isEmpty();
        assertThat(DefinitionIndex.staticCalls).containsExactly("validateDrop");
    }

    private void assertCreationFails(String option, Class<? extends Exception> expected, String message)
    {
        assertThatThrownBy(() -> executeNet("CREATE CUSTOM INDEX idx ON %s (v)" + USING_DEFINITION_INDEX +
                                            " WITH OPTIONS = { " + option + " }"))
            .isInstanceOf(expected)
            .hasMessageContaining(message);
        assertThat(currentTableMetadata().indexes).isEmpty();
    }

    /** Not through the driver, which closes its connection at a server error. */
    private void assertServerError(String option, String message)
    {
        assertServerError(DefinitionIndex.class, option, message);
    }

    private void assertServerError(Class<?> indexClass, String option, String message)
    {
        assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX idx ON %s (v) USING '" + indexClass.getName() + '\'' +
                                         " WITH OPTIONS = { " + option + " }"))
            .hasMessageContaining(message)
            .satisfies(e -> assertThat(ErrorMessage.fromException(e).error.code()).isEqualTo(ExceptionCode.SERVER_ERROR));
        assertThat(currentTableMetadata().indexes).isEmpty();
    }

    private IndexMetadata index(String name)
    {
        return currentTableMetadata().indexes.get(name).get();
    }

    private static Map<String, String> withoutNonce(Map<String, String> options)
    {
        Map<String, String> copy = new HashMap<>(options);
        copy.remove("nonce");
        return copy;
    }

    /**
     * An index that manages its build status and accepts a limited size of the gossiped statuses.
     */
    public static class SizedStatusIndex extends StubIndex
    {
        static volatile int maxBytes;

        public SizedStatusIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean managesOwnBuildStatus()
        {
            return true;
        }

        @Override
        public int gossipStatusMaxBytes()
        {
            return maxBytes;
        }
    }

    public static class OtherSizedStatusIndex extends SizedStatusIndex
    {
        public OtherSizedStatusIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }
    }

    /**
     * An index with a default option, a list whose order does not matter and a nonce.
     */
    public static class DefinitionIndex extends StubIndex
    {
        /** The names of the static methods called, in order. */
        static final List<String> staticCalls = new ArrayList<>();
        static volatile boolean refuse;

        public DefinitionIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public static Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table) throws InvalidRequestException
        {
            staticCalls.add("completeOptions");
            Map<String, String> completed = new HashMap<>(options);
            String failure = completed.getOrDefault("fail", "");
            if (failure.equals("configuration"))
                throw new ConfigurationException("bad configuration");
            if (failure.equals("unchecked"))
                throw new IllegalArgumentException("unchecked failure");
            if (failure.equals("null"))
                return null;
            if (failure.equals("no class_name"))
                completed.remove("class_name");
            if (failure.equals("other class_name"))
                completed.put("class_name", StubIndex.class.getName());

            int limit = Integer.parseInt(completed.computeIfAbsent("limit", k -> "5"));
            if (limit < 1 || limit > 10)
                throw new InvalidRequestException("limit must be between 1 and 10");
            completed.computeIfPresent("paths", (k, paths) -> String.join(",", new TreeSet<>(Arrays.asList(paths.split(", *")))));
            completed.put("nonce", UUID.randomUUID().toString());
            return Collections.unmodifiableMap(completed);
        }

        public static boolean sameDefinition(Map<String, String> existing, Map<String, String> created)
        {
            staticCalls.add("sameDefinition");
            return comparable(existing).equals(comparable(created));
        }

        private static Map<String, String> comparable(Map<String, String> options)
        {
            Map<String, String> copy = withoutNonce(options);
            copy.remove("class_name");
            return copy;
        }

        public static void validateStatement(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index, @Nullable ClientState state) throws InvalidRequestException
        {
            staticCalls.add("validateStatement");
            if (refuse)
                throw new InvalidRequestException("refused by the index class");
            assertThat(state).isNotNull();
            assertThat(keyspace.getTableOrViewNullable(table.name)).isSameAs(table);
            assertThat(table.indexes.get(index.name)).isEmpty();
            ClientWarn.instance.warn("warning about " + index.name);
        }

        public static void validateDrop(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index) throws InvalidRequestException
        {
            staticCalls.add("validateDrop");
            if (refuse)
                throw new InvalidRequestException("drop refused by the index class");
            assertThat(keyspace.getTableOrViewNullable(table.name)).isSameAs(table);
            assertThat(table.indexes.get(index.name)).contains(index);
        }
    }

    public static class UnloadableIndex extends StubIndex
    {
        static
        {
            if (true)
                throw new IllegalStateException("not loadable");
        }

        public UnloadableIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }
    }

    public static class CheckedFailureIndex extends CustomCassandraIndex
    {
        public CheckedFailureIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public static Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table) throws IOException
        {
            throw new IOException("checked failure");
        }
    }

    /**
     * An index whose methods have the names and parameters of the optional ones, but are not static.
     */
    public static class InstanceMethodsIndex extends CustomCassandraIndex
    {
        public InstanceMethodsIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table)
        {
            throw new AssertionError("not static");
        }

        public boolean sameDefinition(Map<String, String> existing, Map<String, String> created)
        {
            throw new AssertionError("not static");
        }

        public void validateStatement(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index, @Nullable ClientState state)
        {
            throw new AssertionError("not static");
        }

        public void validateDrop(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index)
        {
            throw new AssertionError("not static");
        }
    }

    public static class NotAnIndex
    {
        public static Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table)
        {
            throw new AssertionError("not an index");
        }
    }
}
