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

package org.apache.cassandra.net;

import java.nio.ByteBuffer;
import java.util.Collections;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

/**
 * The never-send guard of the DSE 6 compatibility mode (plan stage 7, decision 2 of the review): a read that only
 * this software can serve is refused at the coordinator while the mode is on, and untouched when it is off.
 */
public class Dse6ReadGuardTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @After
    public void resetMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
    }

    @Test
    public void classifiesReadFeatures() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, vec vector<float, 2>, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        ColumnMetadata v = metadata.getColumn(UTF8Type.instance.decompose("v"));
        ColumnMetadata vec = metadata.getColumn(UTF8Type.instance.decompose("vec"));
        ByteBuffer text = UTF8Type.instance.decompose("x");

        assertNull(DseCompat.unsupportedReadFeature(read(metadata, RowFilter.none())));
        assertNull(DseCompat.unsupportedReadFeature(read(metadata, filter(v, Operator.EQ, text))));
        assertNull(DseCompat.unsupportedReadFeature(read(metadata, filter(v, Operator.LIKE, text))));

        assertEquals("the " + Operator.NOT_IN + " operator", DseCompat.unsupportedReadFeature(read(metadata, filter(v, Operator.NOT_IN, text))));
        assertEquals("the " + Operator.ANN + " operator", DseCompat.unsupportedReadFeature(read(metadata, filter(vec, Operator.ANN, text))));
        assertEquals("the " + Operator.ANALYZER_MATCHES + " operator", DseCompat.unsupportedReadFeature(read(metadata, filter(v, Operator.ANALYZER_MATCHES, text))));

        RowFilter.Builder ann = RowFilter.builder(false);
        ann.addANNExpression(vec, text, ANNOptions.NONE);
        assertEquals("the " + Operator.ANN + " operator", DseCompat.unsupportedReadFeature(read(metadata, ann.build())));

        // every filtered read above CL ONE needs reconciliation: accepted, the flag is left out at the dialect
        RowFilter.Builder reconciled = RowFilter.builder(true);
        reconciled.add(v, Operator.EQ, text);
        assertNull(DseCompat.unsupportedReadFeature(read(metadata, reconciled.build())));

        RowFilter disjunction = new RowFilter(new RowFilter.FilterElement(true, Collections.emptyList(), Collections.emptyList()), false, IndexHints.NONE) {};
        assertEquals("a disjunction (OR) in the WHERE clause", DseCompat.unsupportedReadFeature(read(metadata, disjunction)));
    }

    @Test
    public void refusesOnlyInDse6Mode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        ColumnMetadata v = metadata.getColumn(UTF8Type.instance.decompose("v"));
        ReadCommand notIn = read(metadata, filter(v, Operator.NOT_IN, UTF8Type.instance.decompose("x")));

        DseCompat.checkReadCommand(notIn); // NONE: nothing happens

        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        InvalidRequestException refused = assertThrows(InvalidRequestException.class, () -> DseCompat.checkReadCommand(notIn));
        assertEquals("DSE 6 compatibility mode: the " + Operator.NOT_IN + " operator is not available while the upgrade from DSE 6 is in progress; "
                     + "run the query once internode_compatibility_mode is NONE on every node", refused.getMessage());
        DseCompat.checkReadCommand(read(metadata, RowFilter.none())); // a plain read is fine
    }

    @Test
    public void refusesAtTheCoordinator() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        // with the mode off the DS-only disjunction is served
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one' OR v = 'two' ALLOW FILTERING"), row(1));

        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        // a client read goes through the coordinator (StorageProxy), where the guard sits
        assertInvalidMessageNet("DSE 6 compatibility mode: a disjunction (OR) in the WHERE clause is not available",
                                "SELECT k FROM %s WHERE v = 'one' OR v = 'two' ALLOW FILTERING");
        // NOT IN is sent as NEQ expressions, which Cassandra 3.0 knows: it is not refused
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v NOT IN ('two') ALLOW FILTERING"), row(1));
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one' ALLOW FILTERING"), row(1));
        assertRowsNet(executeNet("SELECT v FROM %s WHERE k = 1"), row("one"));
    }

    private static RowFilter filter(ColumnMetadata column, Operator operator, ByteBuffer value)
    {
        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(new RowFilter.SimpleExpression(column, operator, value, null, null));
        return builder.build();
    }

    private static ReadCommand read(TableMetadata metadata, RowFilter rowFilter)
    {
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        return SinglePartitionReadCommand.create(metadata, FBUtilities.nowInSeconds(), ColumnFilter.all(metadata), rowFilter, DataLimits.NONE, key,
                                                 new ClusteringIndexSliceFilter(Slices.ALL, false), null);
    }
}
