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
package org.apache.cassandra.io.sstable;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.lifecycle.IndexLifecycle;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;

import static org.assertj.core.api.Assertions.assertThat;

public class CQLSSTableWriterClientTest extends CQLSSTableWriterTest
{
    private IPartitioner oldPartitioner;

    @Before
    public void setUp()
    {
        DatabaseDescriptor.clientInitialization(true,
                                                () -> {
                                                    Config config = new Config();
                                                    config.data_file_directories = new String[]{ dataDir.absolutePath() };
                                                    config.default_compaction = new ParameterizedClass("LeveledCompactionStrategy");
                                                    config.num_tokens = 1;
                                                    return config;
                                                });
        DatabaseDescriptor.setDataDirectories(new File[] { dataDir});
        CassandraRelevantProperties.FORCE_LOAD_LOCAL_KEYSPACES.setBoolean(true);
        oldPartitioner = DatabaseDescriptor.setPartitionerUnsafe(ByteOrderedPartitioner.instance);
        Keyspace.setInitialized();
    }

    @After
    public void tearDown()
    {
        if (oldPartitioner != null)
            DatabaseDescriptor.setPartitionerUnsafe(oldPartitioner);
    }

    @Test
    public void testIndexStatementRulesAreSkipped() throws Exception
    {
        String indexedTable = "client_index_ks." + table;
        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(dataDir)
                                                       .forTable("CREATE TABLE " + indexedTable + " (k int PRIMARY KEY, v text)")
                                                       .using("INSERT INTO " + indexedTable + " (k, v) VALUES (?, ?)")
                                                       .withIndexes("CREATE CUSTOM INDEX idx ON " + indexedTable + " (v) USING '" +
                                                                    RefusedIndex.class.getName() + '\'')
                                                       .withBuildIndexes(true)
                                                       .build())
        {
            writer.addRow(1, "a");
        }

        TableMetadata metadata = Schema.instance.getTableMetadata("client_index_ks", table);
        assertThat(metadata.indexes.get("idx").get().options).containsEntry("completed", "true");
        assertThat(dataDir.tryList(f -> f.name().endsWith("-Data.db"))).hasSize(1);
    }

    @Test
    public void testJsonIndexIsInert() throws Exception
    {
        String indexedTable = "client_json_ks." + table;
        String schema = "CREATE TABLE " + indexedTable + " (k int PRIMARY KEY, doc text)";
        String insert = "INSERT INTO " + indexedTable + " (k, doc) VALUES (?, ?)";
        String createIndex = "CREATE CUSTOM INDEX idx ON " + indexedTable + " (doc) USING 'JsonIndex'";
        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(dataDir)
                                                       .forTable(schema)
                                                       .using(insert)
                                                       .withIndexes(createIndex)
                                                       .withBuildIndexes(true)
                                                       .withPartitioner(Murmur3Partitioner.instance)
                                                       .build())
        {
            writer.addRow(1, "{\"a\": 1}");
            writer.addRow(2, "not json");
        }

        TableMetadata metadata = Schema.instance.getTableMetadata("client_json_ks", table);
        ColumnFamilyStore store = Schema.instance.getColumnFamilyStoreInstance(metadata.id);
        JsonIndex index = (JsonIndex) store.indexManager.getIndexByName("idx");
        assertThat(index.lifecycle().isInert()).isTrue();
        assertThat(dataDir.tryList(f -> f.name().endsWith("-Data.db"))).hasSize(1);
        try (Stream<Path> files = Files.walk(dataDir.toPath()))
        {
            assertThat(files.filter(f -> f.getFileName().toString().equals(IndexLifecycle.DIRECTORY))).isEmpty();
        }
    }

    /**
     * An index whose creation is always refused by its statement rules.
     */
    public static class RefusedIndex extends StubIndex
    {
        public RefusedIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        public static Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table) throws InvalidRequestException
        {
            Map<String, String> completed = new HashMap<>(options);
            completed.put("completed", "true");
            return completed;
        }

        public static void validateStatement(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index, @Nullable ClientState state) throws InvalidRequestException
        {
            throw new InvalidRequestException("refused by the index class");
        }
    }
}
