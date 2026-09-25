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

package org.apache.cassandra.index;

import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.schema.IndexMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Index classes in a schema that came from DataStax Enterprise: the 6.8 name of the storage-attached index
 * resolves to ours, and an index type this software does not have loads as a no-op index while the DSE 6
 * compatibility mode is on (instead of preventing the node from starting).
 */
public class Dse6IndexClassesTest extends CQLTester
{
    private InternodeCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
    }

    @Test
    public void dse68ClassNameIsAnAliasOfTheStorageAttachedIndex() throws Throwable
    {
        assertThat(IndexMetadata.expandAliases("com.datastax.bdp.index.StorageAttachedIndex")).isEqualTo(StorageAttachedIndex.class.getCanonicalName());
        assertThat(IndexMetadata.expandAliases("COM.datastax.BDP.index.StorageAttachedIndex")).isEqualTo(StorageAttachedIndex.class.getCanonicalName());

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'com.datastax.bdp.index.StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'two')");
        assertRows(execute("SELECT k FROM %s WHERE v = 'two'"), row(2));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.indexManager.listIndexes()).anyMatch(index -> index instanceof StorageAttachedIndex);
    }

    @Test
    public void unknownIndexClassLoadsAsNoopOnlyInDse6Mode() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        IndexMetadata solrLike = IndexMetadata.fromSchemaMetadata("dse_solr_index",
                                                                  IndexMetadata.Kind.CUSTOM,
                                                                  Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex",
                                                                         IndexTarget.TARGET_OPTION_NAME, "c"));

        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        assertThatThrownBy(() -> cfs.indexManager.addIndex(solrLike, true))
        .hasMessageContaining("Unable to find Index class");

        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        cfs.indexManager.addIndex(solrLike, true);
        assertThat(cfs.indexManager.getIndexByName("dse_solr_index")).isInstanceOf(NoopIndex.class);
    }
}
