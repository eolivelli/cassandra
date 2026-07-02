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

package org.apache.cassandra.index;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for {@link TargetParser}, covering the backward-compatible parsing of stored index target strings
 * including the UDT field path extension (opensearch-catchup W2-T1).
 */
public class TargetParserTest
{
    private static TableMetadata TABLE;
    private static UserType GEO;
    private static UserType ADDRESS;

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();

        GEO = new UserType("ks",
                           ByteBufferUtil.bytes("geo"),
                           Arrays.asList(field("lat"), field("lon")),
                           Arrays.asList(DoubleType.instance, DoubleType.instance),
                           false);

        ADDRESS = new UserType("ks",
                               ByteBufferUtil.bytes("address_type"),
                               Arrays.asList(field("city"), field("Ci.ty"), field("ci\"ty"), field("geo")),
                               Arrays.asList(UTF8Type.instance, UTF8Type.instance, UTF8Type.instance, GEO),
                               false);

        TABLE = TableMetadata.builder("ks", "tab")
                             .addPartitionKeyColumn("k", Int32Type.instance)
                             .addRegularColumn("address", ADDRESS)
                             .addRegularColumn(quoted("add.ress"), ADDRESS)
                             .addRegularColumn("m", MapType.getInstance(UTF8Type.instance, Int32Type.instance, true))
                             .addRegularColumn("l", ListType.getInstance(UTF8Type.instance, false))
                             .addRegularColumn("val", UTF8Type.instance)
                             .build();
    }

    private static FieldIdentifier field(String name)
    {
        return FieldIdentifier.forQuoted(name);
    }

    private static ColumnIdentifier quoted(String name)
    {
        return new ColumnIdentifier(name, true);
    }

    private static void assertTarget(String target, String column, IndexTarget.Type type, String... path)
    {
        TargetParser.ParsedTarget parsed = TargetParser.parse(TABLE, target);
        assertEquals("column for target " + target, column, parsed.column.name.toString());
        assertEquals("type for target " + target, type, parsed.type);
        List<FieldIdentifier> expectedPath = Arrays.stream(path).map(TargetParserTest::field).collect(java.util.stream.Collectors.toList());
        assertEquals("path for target " + target, expectedPath, parsed.path);
    }

    @Test
    public void testPlainColumnTargetsUnchanged()
    {
        assertTarget("val", "val", IndexTarget.Type.VALUES);
        assertTarget("address", "address", IndexTarget.Type.VALUES);
        assertTarget("l", "l", IndexTarget.Type.VALUES);
    }

    @Test
    public void testCollectionTargetsUnchanged()
    {
        assertTarget("keys(m)", "m", IndexTarget.Type.KEYS);
        assertTarget("values(m)", "m", IndexTarget.Type.VALUES);
        assertTarget("entries(m)", "m", IndexTarget.Type.KEYS_AND_VALUES);
        assertTarget("full(l)", "l", IndexTarget.Type.FULL);
    }

    @Test
    public void testQuotedColumnNameContainingDots()
    {
        assertTarget("\"add.ress\"", "add.ress", IndexTarget.Type.VALUES);
    }

    @Test
    public void testWholeColumnLookupTakesPrecedenceOverPaths()
    {
        // backwards compatibility: if a column literally named "address.city" exists, the target string
        // 'address.city' must keep resolving to that column, not to field 'city' of column 'address'
        TableMetadata table = TableMetadata.builder("ks", "tab2")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addRegularColumn("address", ADDRESS)
                                           .addRegularColumn(quoted("address.city"), UTF8Type.instance)
                                           .build();

        TargetParser.ParsedTarget parsed = TargetParser.parse(table, "address.city");
        assertEquals("address.city", parsed.column.name.toString());
        assertTrue(parsed.path.isEmpty());

        parsed = TargetParser.parse(table, "\"address.city\"");
        assertEquals("address.city", parsed.column.name.toString());
        assertTrue(parsed.path.isEmpty());

        // paths into the UDT column remain addressable as long as they don't collide
        parsed = TargetParser.parse(table, "address.geo.lat");
        assertEquals("address", parsed.column.name.toString());
        assertEquals(Arrays.asList(field("geo"), field("lat")), parsed.path);
    }

    @Test
    public void testFieldPathTargets()
    {
        assertTarget("address.city", "address", IndexTarget.Type.VALUES, "city");
        assertTarget("address.geo.lat", "address", IndexTarget.Type.VALUES, "geo", "lat");
        assertTarget("address.geo.lon", "address", IndexTarget.Type.VALUES, "geo", "lon");
    }

    @Test
    public void testFieldPathOnQuotedColumn()
    {
        assertTarget("\"add.ress\".city", "add.ress", IndexTarget.Type.VALUES, "city");
        assertTarget("\"add.ress\".geo.lat", "add.ress", IndexTarget.Type.VALUES, "geo", "lat");
    }

    @Test
    public void testQuotedFieldNames()
    {
        // field name containing a dot
        assertTarget("address.\"Ci.ty\"", "address", IndexTarget.Type.VALUES, "Ci.ty");
        // field name containing a quote character, escaped in the stored form
        assertTarget("address.\"ci\"\"ty\"", "address", IndexTarget.Type.VALUES, "ci\"ty");
        // both column and field quoted with dots
        assertTarget("\"add.ress\".\"Ci.ty\"", "add.ress", IndexTarget.Type.VALUES, "Ci.ty");
    }

    @Test
    public void testUnparseableTargets()
    {
        assertNull(TargetParser.parse(TABLE, "unknown"));
        assertNull(TargetParser.parse(TABLE, "address.unknown_field"));
        assertNull(TargetParser.parse(TABLE, "unknown.city"));
        assertNull(TargetParser.parse(TABLE, "address.city.deeper"));   // city is text, not a UDT
        assertNull(TargetParser.parse(TABLE, "val.city"));              // val is text, not a UDT
        assertNull(TargetParser.parse(TABLE, "address.\"unbalanced")); // unbalanced quotes
    }

    @Test
    public void testAsCqlStringRoundTrip()
    {
        // IndexTarget.asCqlString is what gets stored in IndexMetadata.options["target"]; parsing it back
        // must yield the original components, including for identifiers needing quoting
        assertRoundTrip("address", IndexTarget.Type.SIMPLE, "city");
        assertRoundTrip("address", IndexTarget.Type.SIMPLE, "geo", "lat");
        assertRoundTrip("address", IndexTarget.Type.SIMPLE, "Ci.ty");
        assertRoundTrip("address", IndexTarget.Type.SIMPLE, "ci\"ty");
        assertRoundTrip("add.ress", IndexTarget.Type.SIMPLE, "city");
        assertRoundTrip("add.ress", IndexTarget.Type.SIMPLE, "Ci.ty");
    }

    private static void assertRoundTrip(String column, IndexTarget.Type type, String... path)
    {
        List<FieldIdentifier> fieldPath = Arrays.stream(path).map(TargetParserTest::field).collect(java.util.stream.Collectors.toList());
        IndexTarget target = new IndexTarget(quoted(column), type, fieldPath);
        String cql = target.asCqlString();

        TargetParser.ParsedTarget parsed = TargetParser.parse(TABLE, cql);
        assertEquals("column after round trip of " + cql, column, parsed.column.name.toString());
        assertEquals("path after round trip of " + cql, fieldPath, parsed.path);
    }

    @Test
    public void testResolvePathType()
    {
        ColumnIdentifier column = quoted("address");
        assertEquals(UTF8Type.instance, IndexTarget.resolvePathType(ADDRESS, Collections.singletonList(field("city")), column));
        assertEquals(GEO, IndexTarget.resolvePathType(ADDRESS, Collections.singletonList(field("geo")), column));
        AbstractType<?> lat = IndexTarget.resolvePathType(ADDRESS, Arrays.asList(field("geo"), field("lat")), column);
        assertEquals(DoubleType.instance, lat);
    }

    @Test
    public void testParsedTargetEquality()
    {
        TargetParser.ParsedTarget a = TargetParser.parse(TABLE, "address.city");
        TargetParser.ParsedTarget b = TargetParser.parse(TABLE, "address.city");
        TargetParser.ParsedTarget c = TargetParser.parse(TABLE, "address.geo.lat");
        TargetParser.ParsedTarget d = TargetParser.parse(TABLE, "address");

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertTrue(!a.equals(c));
        assertTrue(!a.equals(d));
        assertTrue(a.hasPath());
        assertTrue(!d.hasPath());
    }
}
