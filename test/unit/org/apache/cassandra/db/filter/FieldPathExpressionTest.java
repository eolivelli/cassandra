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

package org.apache.cassandra.db.filter;

import java.nio.ByteBuffer;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * Direct unit tests for {@link RowFilter.FieldPathExpression} (opensearch-catchup W2-T2), the post-filtering
 * evaluation point for predicates on fields nested inside UDT columns. There is no CQL consumer of this
 * expression yet (relation grammar and restrictions land in a later task), so the expression is exercised
 * directly against rows read from real tables.
 */
public class FieldPathExpressionTest extends CQLTester
{
    private static final int[] CITY = { 0 };
    private static final int[] ZIP = { 1 };
    private static final int[] GEO_LAT = { 2, 0 };
    private static final int[] GEO_LON = { 2, 1 };

    private String createAddressType()
    {
        String geoType = createType("CREATE TYPE %s (lat double, lon double)");
        return createType("CREATE TYPE %s (city text, zip text, geo frozen<" + geoType + ">)");
    }

    private RowFilter.FieldPathExpression expression(int[] path, Operator op, ByteBuffer value)
    {
        ColumnMetadata column = currentTableMetadata().getColumn(new ColumnIdentifier("address", true));
        return new RowFilter.FieldPathExpression(column, path, op, value);
    }

    private boolean isSatisfied(int key, int[] path, Operator op, ByteBuffer value)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        DecoratedKey dk = metadata.partitioner.decorateKey(Int32Type.instance.decompose(key));
        Row row = Util.getOnlyRow(Util.cmd(cfs, key).build());
        return expression(path, op, value).isSatisfiedBy(metadata, dk, row, FBUtilities.nowInSeconds());
    }

    private static ByteBuffer utf8(String s)
    {
        return UTF8Type.instance.decompose(s);
    }

    private static ByteBuffer d(double v)
    {
        return DoubleType.instance.decompose(v);
    }

    @Test
    public void testFrozenUdtAllOperators()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");
        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'Paris', zip: '75001', geo: {lat: 48.85, lon: 2.35}})");

        // EQ / NEQ on a text field
        assertTrue(isSatisfied(1, CITY, Operator.EQ, utf8("Paris")));
        assertFalse(isSatisfied(1, CITY, Operator.EQ, utf8("London")));
        assertTrue(isSatisfied(1, CITY, Operator.NEQ, utf8("London")));
        assertFalse(isSatisfied(1, CITY, Operator.NEQ, utf8("Paris")));

        // slice operators on a text field
        assertTrue(isSatisfied(1, ZIP, Operator.GT, utf8("70000")));
        assertFalse(isSatisfied(1, ZIP, Operator.GT, utf8("80000")));
        assertTrue(isSatisfied(1, ZIP, Operator.GTE, utf8("75001")));
        assertTrue(isSatisfied(1, ZIP, Operator.LTE, utf8("75001")));
        assertTrue(isSatisfied(1, ZIP, Operator.LT, utf8("80000")));
        assertFalse(isSatisfied(1, ZIP, Operator.LT, utf8("70000")));
    }

    @Test
    public void testFrozenNestedUdtDepthTwo()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");
        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'Paris', zip: '75001', geo: {lat: 48.85, lon: 2.35}})");

        assertTrue(isSatisfied(1, GEO_LAT, Operator.EQ, d(48.85)));
        assertTrue(isSatisfied(1, GEO_LAT, Operator.GTE, d(48.0)));
        assertFalse(isSatisfied(1, GEO_LAT, Operator.GT, d(50.0)));
        assertTrue(isSatisfied(1, GEO_LON, Operator.LT, d(3.0)));
    }

    @Test
    public void testFrozenUdtNullCases()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");
        // missing zip and geo fields
        execute("INSERT INTO %s (k, address) VALUES (2, {city: 'London'})");
        // missing column entirely
        execute("INSERT INTO %s (k) VALUES (3)");

        // a null/missing field never satisfies, whatever the operator (including NEQ)
        assertFalse(isSatisfied(2, ZIP, Operator.EQ, utf8("75001")));
        assertFalse(isSatisfied(2, ZIP, Operator.NEQ, utf8("75001")));
        assertFalse(isSatisfied(2, ZIP, Operator.LT, utf8("99999")));

        // ... and a path through a null intermediate UDT doesn't either
        assertFalse(isSatisfied(2, GEO_LAT, Operator.EQ, d(48.85)));
        assertFalse(isSatisfied(2, GEO_LAT, Operator.NEQ, d(48.85)));

        // a null column never satisfies
        assertFalse(isSatisfied(3, CITY, Operator.EQ, utf8("Paris")));
        assertFalse(isSatisfied(3, CITY, Operator.NEQ, utf8("Paris")));

        // present fields still evaluate normally
        assertTrue(isSatisfied(2, CITY, Operator.EQ, utf8("London")));
    }

    @Test
    public void testNonFrozenUdt()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address " + type + ')');
        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'Paris', zip: '75001', geo: {lat: 48.85, lon: 2.35}})");
        // row with only one field cell set
        execute("UPDATE %s SET address.city = 'London' WHERE k = 2");

        // first hop resolved through the field cell path
        assertTrue(isSatisfied(1, CITY, Operator.EQ, utf8("Paris")));
        assertFalse(isSatisfied(1, CITY, Operator.EQ, utf8("London")));
        assertTrue(isSatisfied(1, ZIP, Operator.GTE, utf8("75001")));

        // deeper hops through the frozen inner UDT cell
        assertTrue(isSatisfied(1, GEO_LAT, Operator.EQ, d(48.85)));
        assertTrue(isSatisfied(1, GEO_LON, Operator.LTE, d(2.35)));

        // missing field cells never satisfy
        assertTrue(isSatisfied(2, CITY, Operator.EQ, utf8("London")));
        assertFalse(isSatisfied(2, ZIP, Operator.EQ, utf8("75001")));
        assertFalse(isSatisfied(2, ZIP, Operator.NEQ, utf8("75001")));
        assertFalse(isSatisfied(2, GEO_LAT, Operator.EQ, d(48.85)));

        // deleting a field cell makes the path evaluate to null again
        execute("DELETE address.city FROM %s WHERE k = 1");
        assertFalse(isSatisfied(1, CITY, Operator.EQ, utf8("Paris")));
        assertFalse(isSatisfied(1, CITY, Operator.NEQ, utf8("Paris")));
    }

    @Test
    public void testSerializerRoundTrip() throws Exception
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");
        TableMetadata metadata = currentTableMetadata();

        for (int[] path : new int[][]{ CITY, ZIP, GEO_LAT })
        {
            for (Operator op : new Operator[]{ Operator.EQ, Operator.NEQ, Operator.LT, Operator.LTE, Operator.GT, Operator.GTE })
            {
                ByteBuffer value = path == GEO_LAT ? d(42.0) : utf8("Paris");
                RowFilter.FieldPathExpression expression = expression(path, op, value);

                int version = MessagingService.current_version;
                long expectedSize = RowFilter.Expression.serializer.serializedSize(expression, version);
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    RowFilter.Expression.serializer.serialize(expression, out, version);
                    assertEquals(expectedSize, out.getLength());

                    try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                    {
                        RowFilter.Expression deserialized = RowFilter.Expression.serializer.deserialize(in, version, metadata, IndexHints.NONE);
                        assertEquals(expression, deserialized);
                        assertEquals(expression.hashCode(), deserialized.hashCode());
                    }
                }
            }
        }
    }

    /**
     * Regression test (review round 2, M1): serializing a field-path expression to a peer below
     * VERSION_DS_20 must fail with a clear error instead of shipping a kind byte the peer cannot
     * deserialize (which surfaced as an opaque replica-side read failure in mixed-version clusters).
     */
    @Test
    public void testSerializerRejectsOldMessagingVersions() throws Exception
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        RowFilter.FieldPathExpression expression = expression(CITY, Operator.EQ, utf8("Paris"));
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_12 })
        {
            assertThatThrownBy(() -> RowFilter.Expression.serializer.serializedSize(expression, version))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("fully upgraded");
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                assertThatThrownBy(() -> RowFilter.Expression.serializer.serialize(expression, out, version))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("fully upgraded");
            }
        }
    }

    @Test
    public void testDeserializationDerivesIndexAnalyzer() throws Exception
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");
        createIndex("CREATE CUSTOM INDEX fpe_ci_idx ON %s(address.city) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false'}");
        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'PARIS', zip: '75001'})");

        TableMetadata metadata = currentTableMetadata();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        DecoratedKey dk = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        Row row = Util.getOnlyRow(Util.cmd(cfs, 1).build());
        long nowInSec = FBUtilities.nowInSeconds();

        // sanity check: an analyzer-less expression compares raw bytes, so 'paris' doesn't match 'PARIS'
        assertFalse(isSatisfied(1, CITY, Operator.EQ, utf8("paris")));

        // The analyzer is not serialized (like SimpleExpression's), so the deserializing replica must re-derive
        // it from its local index registry, otherwise it filters with different semantics than the coordinator.
        RowFilter.Expression paris = roundTrip(expression(CITY, Operator.EQ, utf8("paris")), metadata);
        assertTrue(paris.isSatisfiedBy(metadata, dk, row, nowInSec));

        // ... while a genuinely different value still doesn't match
        RowFilter.Expression london = roundTrip(expression(CITY, Operator.EQ, utf8("london")), metadata);
        assertFalse(london.isSatisfiedBy(metadata, dk, row, nowInSec));

        // slice expressions re-derive the analyzer too: raw comparison would reject 'PARIS' > 'paris'-ish bounds
        // differently than the normalized one ('PARIS' < 'berlin' raw, but 'paris' > 'berlin' analyzed)
        RowFilter.Expression slice = roundTrip(expression(CITY, Operator.GT, utf8("berlin")), metadata);
        assertTrue(slice.isSatisfiedBy(metadata, dk, row, nowInSec));
    }

    private static RowFilter.Expression roundTrip(RowFilter.Expression expression, TableMetadata metadata) throws Exception
    {
        int version = MessagingService.current_version;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RowFilter.Expression.serializer.serialize(expression, out, version);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                RowFilter.Expression deserialized = RowFilter.Expression.serializer.deserialize(in, version, metadata, IndexHints.NONE);
                assertEquals(expression, deserialized);
                return deserialized;
            }
        }
    }

    @Test
    public void testEqualsHashCodeAndToString()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        RowFilter.FieldPathExpression city = expression(CITY, Operator.EQ, utf8("Paris"));
        RowFilter.FieldPathExpression citySame = expression(new int[]{ 0 }, Operator.EQ, utf8("Paris"));
        RowFilter.FieldPathExpression zip = expression(ZIP, Operator.EQ, utf8("Paris"));
        RowFilter.FieldPathExpression cityNeq = expression(CITY, Operator.NEQ, utf8("Paris"));

        assertEquals(city, citySame);
        assertEquals(city.hashCode(), citySame.hashCode());
        assertNotEquals(city, zip);
        assertNotEquals(city, cityNeq);

        assertEquals("address.city = 'Paris'", city.toString());
        assertEquals("address.geo.lat >= 48.0", expression(GEO_LAT, Operator.GTE, d(48.0)).toString());

        // the terminal type drives value rendering and comparisons
        assertEquals(DoubleType.instance, expression(GEO_LAT, Operator.EQ, d(1.0)).terminalType());
        assertEquals(UTF8Type.instance, city.terminalType());
    }

    @Test
    public void testInvalidPathsRejected()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">, v int)");

        // path through a non-UDT field
        assertThrowsIllegalArgument(() -> expression(new int[]{ 0, 0 }, Operator.EQ, utf8("x")));
        // out-of-range field position
        assertThrowsIllegalArgument(() -> expression(new int[]{ 9 }, Operator.EQ, utf8("x")));
        // path on a non-UDT column
        assertThrowsIllegalArgument(() -> {
            ColumnMetadata v = currentTableMetadata().getColumn(new ColumnIdentifier("v", true));
            new RowFilter.FieldPathExpression(v, new int[]{ 0 }, Operator.EQ, utf8("x"));
        });
    }

    private static void assertThrowsIllegalArgument(Runnable runnable)
    {
        try
        {
            runnable.run();
        }
        catch (IllegalArgumentException e)
        {
            return;
        }
        throw new AssertionError("Expected IllegalArgumentException");
    }
}
