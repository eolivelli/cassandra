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

package org.apache.cassandra.index.sai.cql;

import org.junit.Test;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * DDL-level tests for SAI index targets addressing a field nested inside a UDT column, e.g.
 * {@code CREATE CUSTOM INDEX ON tab(address.city) USING 'StorageAttachedIndex'}.
 *
 * Part of the nested-data workstream (opensearch-catchup W2-T1). Note that at this stage only the schema/DDL
 * layer understands field paths; SAI does not yet extract per-field values (that lands in a follow-up task),
 * and the relation grammar ({@code WHERE address.city = ...}) is also a later task.
 */
public class UdtPathIndexDdlTest extends SAITester
{
    private String createAddressType()
    {
        String geoType = createType("CREATE TYPE %s (lat double, lon double)");
        return createType("CREATE TYPE %s (city text, zip text, geo frozen<" + geoType + ">)");
    }

    @Test
    public void testCreateIndexOnFrozenUdtPath()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        String index = createIndex("CREATE CUSTOM INDEX idx_city ON %s(address.city) USING 'StorageAttachedIndex'");

        IndexMetadata metadata = indexMetadata(index);
        assertEquals("address.city", metadata.options.get(IndexTarget.TARGET_OPTION_NAME));

        // the index builds without errors on insert/flush/compact even though per-field extraction isn't wired yet
        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'Paris', zip: '75001', geo: {lat: 48.85, lon: 2.35}})");
        execute("INSERT INTO %s (k, address) VALUES (2, {city: 'London', zip: 'SW1A'})");
        flush();
        compact();

        // DROP INDEX works
        dropIndex("DROP INDEX %s." + index);
        assertFalse(currentTableMetadata().indexes.has(index));
    }

    @Test
    public void testCreateIndexOnNestedFrozenUdtPath()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        String index = createIndex("CREATE CUSTOM INDEX idx_lat ON %s(address.geo.lat) USING 'StorageAttachedIndex'");
        assertEquals("address.geo.lat", indexMetadata(index).options.get(IndexTarget.TARGET_OPTION_NAME));

        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'Paris', zip: '75001', geo: {lat: 48.85, lon: 2.35}})");
        flush();
    }

    @Test
    public void testNonFrozenUdtPathSupported()
    {
        // Field-path indexes on non-frozen UDT columns are supported (opensearch-catchup W2-T4): the index
        // extracts the addressed field cell. Whole-column indexes on non-frozen UDTs remain rejected.
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address " + type + ')');

        String index = createIndex("CREATE CUSTOM INDEX idx_nf_city ON %s(address.city) USING 'StorageAttachedIndex'");
        assertEquals("address.city", indexMetadata(index).options.get(IndexTarget.TARGET_OPTION_NAME));

        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'Paris', zip: '75001', geo: {lat: 48.85, lon: 2.35}})");
        execute("UPDATE %s SET address.city = 'Lyon' WHERE k = 1");
        flush();
        compact();

        // whole-column indexes on non-frozen UDTs remain rejected with the historical message
        assertInvalidThrowMessage("Cannot create index on non-frozen UDT column",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address) USING 'StorageAttachedIndex'");
    }

    /**
     * Pins the vector-terminal rejection (review round 2, M13): CreateIndexStatement rejects vector terminals
     * for field-path targets ("deferred" until ANN-on-path syntax exists), and both
     * StorageAttachedIndex.validateOptions and IndexContext#supports (which now tests the path-resolved
     * validator instead of the UDT column type for the vector-operator rules) back it up, so no ANN graph can
     * ever be built for a field-path target nor an EQ query planned against one.
     */
    @Test
    public void testVectorFieldRejected()
    {
        String type = createType("CREATE TYPE %s (name text, v vector<float, 3>)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, e frozen<" + type + ">)");
        assertInvalidMessage("is not supported by SAI for field path indexes",
                             "CREATE CUSTOM INDEX ON %s(e.v) USING 'StorageAttachedIndex'");
        // ... while a non-vector field of the same UDT is indexable (explicit name: CQLTester's generated-name
        // prediction doesn't understand path targets)
        createIndex("CREATE CUSTOM INDEX idx_vec_ddl_name ON %s(e.name) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testUnknownFieldRejected()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        assertInvalidThrowMessage("Unknown field 'country'",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address.country) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testNonUdtIntermediateRejected()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        // 'city' is text, so 'city.x' cannot resolve
        assertInvalidThrowMessage("only UDT fields support field paths",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address.city.x) USING 'StorageAttachedIndex'");

        // a field path on a non-UDT column doesn't resolve either
        assertInvalidThrowMessage("only UDT fields support field paths",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(k.city) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testPathTargetsOnCollections()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, tags list<frozen<" + type + ">>, attrs map<text, frozen<" + type + ">>, " +
                    "ftags frozen<list<frozen<" + type + ">>>, nums list<int>)");

        // Stage N2 (opensearch-catchup W2-T7): values() paths over non-frozen collections of frozen UDTs are
        // supported, both explicitly and via the implicit VALUES correction.
        String explicitValues = createIndex("CREATE CUSTOM INDEX tags_city_n2_idx ON %s(values(tags).city) USING 'StorageAttachedIndex'");
        assertEquals("values(tags).city", indexMetadata(explicitValues).options.get(IndexTarget.TARGET_OPTION_NAME));

        String implicitValues = createIndex("CREATE CUSTOM INDEX attrs_city_n2_idx ON %s(attrs.city) USING 'StorageAttachedIndex'");
        assertEquals("values(attrs).city", indexMetadata(implicitValues).options.get(IndexTarget.TARGET_OPTION_NAME));

        // keys()/entries() paths remain unsupported
        assertInvalidThrowMessage("only values() targets support field paths",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(keys(attrs).city) USING 'StorageAttachedIndex'");

        assertInvalidThrowMessage("only values() targets support field paths",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(entries(attrs).city) USING 'StorageAttachedIndex'");

        // ... as are paths into frozen outer collections
        assertInvalidThrowMessage("only supported for non-frozen collections",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(values(ftags).city) USING 'StorageAttachedIndex'");

        // ... and paths into collections of non-UDT elements
        assertInvalidThrowMessage("only user type elements support field paths",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(values(nums).city) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testDurationInUdtRejected()
    {
        String type = createType("CREATE TYPE %s (city text, elapsed duration)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        // the existing whole-UDT duration rule applies to path targets too
        assertInvalidThrowMessage("Secondary indexes are not supported on UDTs containing durations",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address.elapsed) USING 'StorageAttachedIndex'");

        assertInvalidThrowMessage("Secondary indexes are not supported on UDTs containing durations",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address.city) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testUnsupportedTerminalTypeRejected()
    {
        String inner = createType("CREATE TYPE %s (lat double, lon double)");
        String type = createType("CREATE TYPE %s (city text, geo frozen<" + inner + ">, points frozen<list<int>>)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        // terminal must be a type directly supported by SAI: a nested UDT terminal is rejected...
        assertInvalidThrowMessage("is not supported by SAI for field path indexes",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address.geo) USING 'StorageAttachedIndex'");

        // ... and so is a frozen collection terminal
        assertInvalidThrowMessage("is not supported by SAI for field path indexes",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address.points) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testCountersNotIndexable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c counter)");
        assertInvalidThrowMessage("Secondary indexes on counter tables aren't supported",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(c.field) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testLegacyIndexRejectsPath()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        // explicit legacy 2i
        assertInvalidThrowMessage("only supported by StorageAttachedIndex",
                                  InvalidRequestException.class,
                                  "CREATE INDEX ON %s(address.city) USING 'legacy_local_table'");

        // default 2i (no USING clause; the configured default is the legacy implementation)
        assertInvalidThrowMessage("only supported by StorageAttachedIndex",
                                  InvalidRequestException.class,
                                  "CREATE INDEX ON %s(address.city)");
    }

    @Test
    public void testDuplicateAndDistinctPaths()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        createIndex("CREATE CUSTOM INDEX idx_city ON %s(address.city) USING 'StorageAttachedIndex'");

        // same path twice is a duplicate...
        assertInvalidThrowMessage("is a duplicate of existing index",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX idx_city2 ON %s(address.city) USING 'StorageAttachedIndex'");

        // ... but different paths on the same column are distinct, and a whole-column index is also distinct
        createIndex("CREATE CUSTOM INDEX idx_zip ON %s(address.zip) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX idx_addr ON %s(address) USING 'StorageAttachedIndex'");

        TableMetadata table = currentTableMetadata();
        assertTrue(table.indexes.has("idx_city"));
        assertTrue(table.indexes.has("idx_zip"));
        assertTrue(table.indexes.has("idx_addr"));
    }

    @Test
    public void testGeneratedIndexNameIncludesPath()
    {
        String type = createAddressType();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        // don't use createIndex() here: CQLTester's index-name prediction doesn't know about paths
        schemaChange(formatQuery("CREATE CUSTOM INDEX ON %s(address.city) USING 'StorageAttachedIndex'"));
        String expected = table + "_address_city_idx";
        assertTrue("expected generated index name " + expected + " but indexes are " + currentTableMetadata().indexes,
                   currentTableMetadata().indexes.has(expected));

        schemaChange(formatQuery("CREATE CUSTOM INDEX ON %s(address.geo.lat) USING 'StorageAttachedIndex'"));
        expected = table + "_address_geo_lat_idx";
        assertTrue("expected generated index name " + expected + " but indexes are " + currentTableMetadata().indexes,
                   currentTableMetadata().indexes.has(expected));
    }

    @Test
    public void testQuotedIdentifiers()
    {
        String type = createType("CREATE TYPE %s (\"Ci.ty\" text, zip text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, \"Add.ress\" frozen<" + type + ">)");

        String index = createIndex("CREATE CUSTOM INDEX idx_quoted ON %s(\"Add.ress\".\"Ci.ty\") USING 'StorageAttachedIndex'");
        assertEquals("\"Add.ress\".\"Ci.ty\"", indexMetadata(index).options.get(IndexTarget.TARGET_OPTION_NAME));

        execute("INSERT INTO %s (k, \"Add.ress\") VALUES (1, {\"Ci.ty\": 'Paris', zip: '75001'})");
        flush();
    }

    @Test
    public void testPrimaryKeyColumnPathTargetsRejected()
    {
        String type = createAddressType();
        // composite partition key: indexing a single partition-key component is otherwise allowed, so the
        // field-path target reaches SAI validation rather than the generic single-pk-column rejection
        createTable("CREATE TABLE %s (pk frozen<" + type + ">, pk2 int, c frozen<" + type + ">, v int, PRIMARY KEY ((pk, pk2), c))");

        // field-path targets on partition-key and clustering columns are rejected: the corresponding
        // field-path relations are not supported on primary-key columns, so such an index could never be queried
        assertInvalidThrowMessage("partition key or clustering columns",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(pk.city) USING 'StorageAttachedIndex'");
        assertInvalidThrowMessage("partition key or clustering columns",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(c.city) USING 'StorageAttachedIndex'");

        // indexes on regular columns of the same table are unaffected
        createIndex("CREATE CUSTOM INDEX idx_v_whole ON %s(v) USING 'StorageAttachedIndex'");
        assertTrue(currentTableMetadata().indexes.has("idx_v_whole"));
    }

    @Test
    public void testAmbiguousPathTargetRejected()
    {
        String type = createAddressType();
        // the table has a column literally named "address.city" next to the UDT column "address"
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">, \"address.city\" text)");

        // The index target is persisted as the string "address.city", which TargetParser would resolve to the
        // whole column of that literal name on reload (whole-string lookup takes precedence for backwards
        // compatibility), silently rebinding the index. Creation must be rejected.
        assertInvalidThrowMessage("ambiguous",
                                  InvalidRequestException.class,
                                  "CREATE CUSTOM INDEX ON %s(address.city) USING 'StorageAttachedIndex'");

        // non-colliding paths on the same column are still accepted
        createIndex("CREATE CUSTOM INDEX idx_zip_unambiguous ON %s(address.zip) USING 'StorageAttachedIndex'");
        assertTrue(currentTableMetadata().indexes.has("idx_zip_unambiguous"));
    }

    @Test
    public void testAlterAddShadowingColumnRejected()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");
        createIndex("CREATE CUSTOM INDEX idx_city_shadow ON %s(address.city) USING 'StorageAttachedIndex'");

        // Adding a column literally named "address.city" would make the stored target string of the existing
        // path index resolve to the new whole column on the next index reload, silently invalidating the index.
        assertInvalidThrowMessage("ambiguous",
                                  InvalidRequestException.class,
                                  "ALTER TABLE %s ADD \"address.city\" text");

        // ... including a column shadowing a strict prefix of a resolvable path
        String inner = createType("CREATE TYPE %s (lat double, lon double)");
        createIndex("CREATE CUSTOM INDEX idx_lat_shadow ON %s(address.geo.lat) USING 'StorageAttachedIndex'");
        assertInvalidThrowMessage("ambiguous",
                                  InvalidRequestException.class,
                                  "ALTER TABLE %s ADD \"address.geo\" frozen<" + inner + '>');

        // non-colliding additions still work (schemaChange throws on failure)
        schemaChange(formatQuery("ALTER TABLE %s ADD unrelated_column text"));
    }

    /**
     * Regression test (review round 2, M2): the ambiguity guard covered ALTER ... ADD but not
     * ALTER ... RENAME — renaming a primary-key column to a name colliding with a stored field-path index
     * target would silently rebind that index to the renamed whole column on the next index (re)load.
     */
    @Test
    public void testAlterRenameShadowingColumnRejected()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int, ck text, address frozen<" + type + ">, PRIMARY KEY (k, ck))");
        createIndex("CREATE CUSTOM INDEX idx_city_rename ON %s(address.city) USING 'StorageAttachedIndex'");

        assertInvalidThrowMessage("ambiguous",
                                  InvalidRequestException.class,
                                  "ALTER TABLE %s RENAME ck TO \"address.city\"");

        // non-colliding renames still work (schemaChange throws on failure)
        schemaChange(formatQuery("ALTER TABLE %s RENAME ck TO ck2"));
    }

    /**
     * Regression test (docs review follow-up): ALTER TYPE ... RENAME of a UDT field referenced by a stored
     * field-path index target used to be unguarded — the stored target string ("address.city") no longer
     * resolved after the rename, silently breaking the index on the next (re)load. The type alteration is now
     * rejected while such an index exists, mirroring the ALTER TABLE ADD/RENAME ambiguity guard.
     */
    @Test
    public void testAlterTypeFieldRenameRejectedWhileTargetedByIndex()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");
        createIndex("CREATE CUSTOM INDEX idx_city_typerename ON %s(address.city) USING 'StorageAttachedIndex'");

        // renaming the targeted field breaks the stored target path: rejected
        assertInvalidThrowMessage("would no longer resolve",
                                  InvalidRequestException.class,
                                  "ALTER TYPE " + KEYSPACE + '.' + type + " RENAME city TO town");
        // ... including a field on the path of a NESTED target
        createIndex("CREATE CUSTOM INDEX idx_lat_typerename ON %s(address.geo.lat) USING 'StorageAttachedIndex'");
        assertInvalidThrowMessage("would no longer resolve",
                                  InvalidRequestException.class,
                                  "ALTER TYPE " + KEYSPACE + '.' + type + " RENAME geo TO position");

        // a rename SET that swaps the targeted name onto a different field keeps the path name-resolvable
        // but remaps its physical field — must be rejected (n-review finding: position identity)
        assertInvalidThrowMessage("would no longer resolve",
                                  InvalidRequestException.class,
                                  "ALTER TYPE " + KEYSPACE + '.' + type + " RENAME city TO zip AND zip TO city");

        // renaming an untargeted field leaves every stored path resolving identically: allowed
        schemaChange("ALTER TYPE " + KEYSPACE + '.' + type + " RENAME zip TO postcode");
        // and adding a field never changes existing paths
        schemaChange("ALTER TYPE " + KEYSPACE + '.' + type + " ADD country text");

        // the guarded indexes still work
        execute("INSERT INTO %s (k, address) VALUES (1, {city: 'Paris', postcode: '75001', geo: {lat: 48.85, lon: 2.35}})");
        flush();
        assertRows(execute("SELECT k FROM %s WHERE address.city = 'Paris'"), row(1));
    }

    @Test
    public void testDescribeRoundTrip()
    {
        String type = createAddressType();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, address frozen<" + type + ">)");

        String index = createIndex("CREATE CUSTOM INDEX idx_rt ON %s(address.geo.lat) USING 'StorageAttachedIndex'");
        TableMetadata table = currentTableMetadata();
        // this is exactly what DESCRIBE INDEX returns for the schema element
        String describeOutput = indexMetadata(index).toCqlString(table, false);
        assertTrue(describeOutput, describeOutput.contains("(address.geo.lat)"));

        // the DESCRIBE output re-parses and re-creates an equivalent index
        dropIndex("DROP INDEX %s." + index);
        schemaChange(describeOutput);
        assertEquals("address.geo.lat", indexMetadata(index).options.get(IndexTarget.TARGET_OPTION_NAME));
    }

    private IndexMetadata indexMetadata(String indexName)
    {
        return currentTableMetadata().indexes
                                     .get(indexName)
                                     .orElseThrow(() -> new AssertionError("Index " + indexName + " not found"));
    }
}
