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

package org.apache.cassandra.index.json.lifecycle;

import java.util.EnumSet;
import java.util.function.UnaryOperator;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.MemtableParams;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rules on the metadata of the table, also those that {@code CREATE INDEX} cannot reach because the statement
 * refuses the table before.
 */
public class TableRulesTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static TableMetadata table(UnaryOperator<TableMetadata.Builder> change)
    {
        TableMetadata.Builder builder = TableMetadata.builder("ks", "t")
                                                     .partitioner(Murmur3Partitioner.instance)
                                                     .addPartitionKeyColumn("k", Int32Type.instance)
                                                     .addRegularColumn("doc", UTF8Type.instance);
        return change.apply(builder).build();
    }

    @Test
    public void testAcceptedTable()
    {
        TableMetadata table = table(b -> b);
        assertThat(TableRules.checkMetadata(table, "doc").name.toString()).isEqualTo("doc");
        assertThat(TableRules.checkMetadata(table, "values(doc)").name.toString()).isEqualTo("doc");
        assertThat(TableRules.brokenRule(table, table.regularColumns().iterator().next())).isNull();
    }

    @Test
    public void testRefusedTables()
    {
        assertRefused(table(b -> b.isCounter(true).addRegularColumn("c", CounterColumnType.instance)), "doc",
                      "A JSON index needs a table without counters");
        assertRefused(table(b -> b.addClusteringColumn("c", Int32Type.instance)
                                  .addStaticColumn("s", Int32Type.instance)), "doc",
                      "A JSON index needs a table without static columns");
        assertRefused(table(b -> b.addClusteringColumn("c", Int32Type.instance)), "doc",
                      "A JSON index needs a table without clustering columns");
        assertRefused(table(b -> b.flags(EnumSet.noneOf(TableMetadata.Flag.class))), "doc",
                      "A JSON index needs a table without compact storage");
        assertRefused(table(b -> b.partitioner(ByteOrderedPartitioner.instance)), "doc",
                      "A JSON index needs the partitioner Murmur3Partitioner, but the table has " +
                      "ByteOrderedPartitioner");
    }

    @Test
    public void testRefusedColumns()
    {
        TableMetadata table = table(b -> b.addRegularColumn("n", Int32Type.instance)
                                          .addRegularColumn("l", ListType.getInstance(UTF8Type.instance, true)));
        assertRefused(table, null, "A JSON index needs one column");
        assertRefused(table, "missing", "A JSON index needs one column, but has the target missing");
        assertRefused(table, "k", "A JSON index needs a regular column, but k is not");
        assertRefused(table, "n", "A JSON index needs a column of type text, but n is int");
        assertRefused(table, "values(l)", "A JSON index needs a column of type text, but l is list<text>");
        assertRefused(table, "full(l)", "A JSON index indexes the values of its column, but has the target full(l)");
    }

    @Test
    public void testRefusedMemtable()
    {
        TableMetadata persistent = table(b -> b.memtable(MemtableParams.get("persistent_memory")));
        assertThat(TableRules.refusedMemtable(persistent))
        .isEqualTo("A JSON index needs a memtable type that flushes and replays the commit log, but the memtable " +
                   "configuration persistent_memory does not");
        assertThat(TableRules.brokenRule(persistent, persistent.regularColumns().iterator().next()))
        .isEqualTo(TableRules.refusedMemtable(persistent));
        assertThat(TableRules.refusedMemtable(table(b -> b.memtable(MemtableParams.get("skiplist"))))).isNull();
        assertThat(TableRules.refusedMemtable(table(b -> b.memtable(MemtableParams.get("trie"))))).isNull();
    }

    private static void assertRefused(TableMetadata table, String target, String message)
    {
        assertThatThrownBy(() -> TableRules.checkMetadata(table, target))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(message);
    }
}
