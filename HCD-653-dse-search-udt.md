# HCD-653: how DSE Search indexes and queries UDT and tuple fields

| Item | Value |
|---|---|
| DSE version / tag | 6.9.26 (tag `6.9.26`, tag object 6323584776) |
| DSE commit | fc0a495d659 (`git rev-parse --short 6.9.26`) |
| Comparison tree | 6.8.65 (tag `6.8.65`, commit 4a7b9ebba46) |
| Date | 2026-11-02 |
| Author | Bob |
| Mode | source reading only, no lab, no code changes |

Conventions: all paths are relative to the bdp tree. Where a path starts with `S/` read
`dse-search/src/main/java/com/datastax/bdp/search/solr/`, and where it starts with `T/` read
`dse-search/src/test/java/com/datastax/bdp/search/solr/`. Test resources are written `test/conf/solr/<file>`.
Confidence is HIGH when the line was read and the behaviour is explicit, MEDIUM when it is
concluded from several lines or from a test, LOW when inferred. Lines marked with `~` are approximate.

## File lists requested by the issue (output of the three commands, 6.9.26)

First command (main code, 23 files):

```
6.9.26:dse-graph-server/src/main/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatement.java
6.9.26:dse-graph-server/src/main/java/com/datastax/bdp/graphv2/dsedb/schema/SearchIndex.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/cassandra/cql3/SolrQueryOperationFactory.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/AbstractSolrSecondaryIndex.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/CassandraIndexSchema.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/Cql3CassandraRowReader.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/Cql3SolrSecondaryIndex.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/Cql3Utils.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/ThriftSolrSecondaryIndex.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/CassandraSolrConfig.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/schema/FieldMatchingTools.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/schema/FieldSpecification.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/schema/SchemaBuilder.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/schema/SchemaGenerationOptions.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/schema/SchemaGenerator.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/types/CassandraSolrTypeMapper.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/types/TupleField.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/core/types/V2TypeMapper.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/cql/NativeCQLSolrSelectStatement.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/cql/SinglePassRowResponseHandler.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/cql/SolrSelectStatement.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/dht/ShardRouter.java
6.9.26:dse-search/src/main/java/com/datastax/bdp/search/solr/search/TupleQParserPlugin.java
```

Second command (test code, 31 files):

```
6.9.26:dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatementTest.java
6.9.26:dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/query/SearchQueryAssert.java
6.9.26:dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/schema/SearchIndexTest.java
6.9.26:dse-graph-server/src/test/java/com/datastax/bdp/graphv2/engine/SearchIntegrationTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/SchemaValidationTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/core/ResourceUpdateTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/core/schema/AutoGenerationDocValuesTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/core/schema/FieldMatchingToolsTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/core/schema/SchemaGeneratorTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/core/types/V1TypeMapperTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/core/types/V2TypeMapperTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/cql/functional/AlterSearchIndexTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/cql/functional/CreateSearchIndexTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/cql/unit/CreateSearchIndexGrammarTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/AutoCoreTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/Cql3SolrSchemaTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/Cql3SolrSchemaUnsupportedTypesTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/Cql3SolrTTLTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/Cql3SolrTypeMappingTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/Cql3TupleTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/FrozenCollectionsTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/LowerCaseStrFieldTestBase.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/MultiRowDocumentTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/NativeCQLSolrQueryTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/SinglePassDistributedQueryTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/functional/SolrCsvWriterTest.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/ng/SolrTestRunner.java
6.9.26:dse-search/src/test/java/com/datastax/bdp/search/solr/unit/TupleFieldTest.java
6.9.26:dse-search/src/test/java/com/datastax/driver/core/DateRangeCodecTest.java
6.9.26:dse-search/src/test/java/org/apache/cassandra/db/marshal/DateRangeIntegrationTest.java
6.9.26:dse-search/src/test/java/org/apache/cassandra/serializers/DateRangeSerializerTest.java
```

Third command (xml, md, txt, cql files with "search" in the path): the output is empty (0 lines).
The test schema files live under `test/conf/solr/` and have no "search" in their path; they are listed in C6.

## C1 — Map the code

Answer: the real names differ from the guesses in the issue. There is no "document builder" class with that name: the row to document conversion is spread over `AbstractSolrSecondaryIndex` and `Cql3SolrSecondaryIndex`. Confidence HIGH for every row (each line was opened).

Package prefixes: `S/` = `dse-search/src/main/java/com/datastax/bdp/search/solr/`. In the first column the full class name is `com.datastax.bdp.search.solr.` plus the shown suffix, unless another package is written out.

| Full class name | File | Role in one line |
|---|---|---|
| `...core.types.TupleField` (extends Solr `StrField`) | `S/core/types/TupleField.java` | The Solr field type for tuples and UDTs. Restricts the `tokenized` property (:152); converts JSON to bytes (`fromJsonToBytes` :51), bytes to JSON (`fromBytesToJson` :57), map to bytes (`fromMapToBytes` :62); inner class `TupleTypeSerializer` (:173). |
| `...search.TupleQParserPlugin` | `S/search/TupleQParserPlugin.java` | Query parser named `tuple` (:26), a subclass of the Solr `BlockJoinParentQParserPlugin`; fills the block-join "which" parameter with `_parent_:T` automatically (:45). |
| `...core.CassandraSolrConfig` | `S/core/CassandraSolrConfig.java` | Registers `TupleQParserPlugin` (:208-210). Puts the stock Solr `{!parent}` and `{!child}` parsers into the list `unsupportedQParsers` (:99-103), so they are rejected. |
| `...core.types.V2TypeMapper` | `S/core/types/V2TypeMapper.java` | Maps Cassandra `TupleType` and `UserType` to `TupleField` (:98-99) and `TupleField` back to `TupleType` (:71). Lists Duration and Vector as unsupported (:106). `checkIfCassandraTypeContainsUnsupportedTypes` at :194-212. |
| `...core.types.CassandraSolrTypeMapper` | `S/core/types/CassandraSolrTypeMapper.java` | Interface of the type mapper; default `checkIfCassandraTypeContainsUnsupportedTypes` at :35. |
| `...core.schema.SchemaGenerator` | `S/core/schema/SchemaGenerator.java` | Generates the Solr schema from the CQL table (`CREATE SEARCH INDEX`, `dsetool create_core`). `addField` :127-139 starts the recursion for tuple types; `explodeTupleTypeFields` :220-265 creates one field per sub-field. |
| `...core.schema.SchemaGenerationOptions` | `S/core/schema/SchemaGenerationOptions.java` | Parses the COLUMNS options. `isColumnIncluded` :90, `fieldIsIndexed` :129, docValues options :168-211, `validateColumns` :233-260. Allowed column options (:29-35): indexed, docValues, copyField, lowerCase, excluded. |
| `...core.schema.FieldMatchingTools` | `S/core/schema/FieldMatchingTools.java` | `columnExistsInMetadata` :44-99 resolves dotted UDT/tuple paths against the CQL metadata; `doFieldsMatch` :117. |
| `...core.schema.FieldSpecification` | `S/core/schema/FieldSpecification.java` | Description of one Solr field. `builder` :60-: Set or List makes the field multiValued with the element type; Map makes a dynamic field. `isDocValuesCompatible` :121 is false for `TupleField`. |
| `...core.schema.SchemaBuilder` | `S/core/schema/SchemaBuilder.java` | Applies field specs to the schema (also for `ALTER SEARCH INDEX SCHEMA`). `createDropFieldSpecs` :236-256, `isTupleSubField` :366, docValues rule for `TupleField` :167. |
| `...CassandraIndexSchema` | `S/CassandraIndexSchema.java` | Validation of a manual schema against the table (rejects unsupported schemas) and the block-join constants: `_parent_`, F, T, bool type (:104-107); `configureBlockJoinFields` :431-440; `validateThriftConstraints` ~:612-620; `validateCql3Constraints` ~:625-760; `validateDynamicField` ~:762-780; `isMultiRow` :463. |
| `...AbstractSolrSecondaryIndex` | `S/AbstractSolrSecondaryIndex.java` | The secondary index that feeds Solr. `doUpdate` :1034-1090 calls `postProcessDocuments`; `populateDocuments` :1356-1490 calls `addTupleToDocuments` at :1445; `doAddField` :1147; `doIndex` :1319 builds the update command. |
| `...Cql3SolrSecondaryIndex` | `S/Cql3SolrSecondaryIndex.java` | Row to Lucene documents for CQL3 tables (the "document builder"): `postProcessDocuments` :351-372, `addTupleToDocuments` :375-519, `addKeyToDocuments` :522, `addCollectionToDocuments` :635-675, inner `RowAccessor` :1061-. |
| `...ThriftSolrSecondaryIndex` | `S/ThriftSolrSecondaryIndex.java` | Legacy Thrift tables; refuses tuples at :237. |
| `...handler.update.CassandraAddUpdateCommand` | `S/handler/update/CassandraAddUpdateCommand.java` | Update command; `isBlock()` is true when there is more than one document (:75); the block id field is the unique key (:81); the last document is the parent (~:101). |
| `...Cql3CassandraRowReader` | `S/Cql3CassandraRowReader.java` | Reads stored values back; detects tuple sub-fields (:152-160); converts a tuple value to JSON in `field()` (:265-270). |
| `...Cql3CassandraRowWriter` | `S/Cql3CassandraRowWriter.java` | `deleteByQuery` excludes child documents with `_parent_:F` (:46-52). |
| `...Cql3Utils` | `S/Cql3Utils.java` | `maybeQuoteFieldNameForCQL` quotes every part of a dotted name when the root is a `TupleField` (~:403-420). |
| `...cql.SinglePassRowResponseHandler` | `S/cql/SinglePassRowResponseHandler.java` | Single pass query: rebuilds the native tuple/UDT value from the stored JSON (`toCassandraBB` :238-240). |
| `...cql.SolrSelectStatement` | `S/cql/SolrSelectStatement.java` | `SELECT ... WHERE solr_query=...`; the projection check lets a tuple sub-field map to the underlying column (~:130). |
| `...cql.NativeCQLSolrSelectStatement` | `S/cql/NativeCQLSolrSelectStatement.java` | CQL `WHERE` on UDT/tuple columns without `solr_query`: `RequestBuilder.addExpression` ~:205-250 and `buildNewSearchClause` ~:265-325; clause template for `{!tuple}` at :185; `SOLR_FQ_OPERATORS` :84. |
| `...dht.ShardRouter` | `S/dht/ShardRouter.java` | Adds the filter `-_parent_:F` so queries return parents only (`addParentsOnlyFilterQuery` :839-845; callers :324, :386). |
| `...fcwarmer.WarmupQueryExecutor` | `S/fcwarmer/WarmupQueryExecutor.java` | Adds the same parents-only filter to warmup queries (:65). |
| `com.datastax.bdp.util.SchemaTool` | `dse-core/src/main/java/com/datastax/bdp/util/SchemaTool.java` | Type helpers: `getCql3ColumnType` :833, `getElementType` :852, `getTupleSubFieldType` :867-905, `isTupleOrTupleCollection` :909. |
| `com.datastax.bdp.cassandra.cql3.SolrQueryOperationFactory` | `dse-search/src/main/java/com/datastax/bdp/cassandra/cql3/SolrQueryOperationFactory.java` | Decides if a `SELECT` goes to Solr; the comment at :417 says the Solr path is used only for raw identifiers, count(), or a UDT sub-field selection. |
| `DseSearchParser` (ANTLR grammar `DseSearchParser.g`) | `dse-core/src/main/antlr/org/apache/cassandra/cql3/DseSearchParser.g` | Parser of `CREATE/ALTER SEARCH INDEX`; `column_DseSearchClause` :320-327 accepts dotted column names (comment :116-125). |
| `S/SolrRequestGuardrail`, `DSEFieldCacheImpl`, `DSEUnInvertedFieldFactory`, `FieldCacheUtil` | `S/SolrRequestGuardrail.java` and neighbours | Sort and facet guardrails (docValues vs field cache); see C4 and C5. |
| `com.datastax.bdp.graphv2.dsedb.query.SearchPreparedStatement`, `...dsedb.schema.SearchIndex` | `dse-graph-server/src/main/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatement.java`, `dse-graph-server/src/main/java/com/datastax/bdp/graphv2/dsedb/schema/SearchIndex.java` | DSE Graph generates `{!tuple}` queries for nested UDT/tuple access. |

Notes:
1. There is no separate "field input transformer": indexing is done inside the secondary index classes above.
2. The only Solr field type dedicated to this feature is `TupleField`; the sub-fields use the ordinary types from C2.
