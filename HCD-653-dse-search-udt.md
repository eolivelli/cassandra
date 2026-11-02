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

## C2 — Schema: how a UDT/tuple column becomes search fields

### C2.1 Table: CQL column shape to search fields

Notation: `S/` and `T/` as in the header. "Sub" means the generated sub-field name. Test column names come from `T/functional/Cql3TupleTest.java`, schema `init` (:1263-1316).

| CQL shape | Accepted? | Search field names created | Solr field type(s) | file:line | Confidence |
|---|---|---|---|---|---|
| frozen UDT (`direc frozen<address>`) | yes | `direc` plus `direc.<udt field>` for each UDT field | `direc` is `TupleField`; sub-fields use the type of their CQL type (see C2.3) | `S/core/schema/SchemaGenerator.java:127-139, 220-265`; `T/core/schema/SchemaGeneratorTest.java:207-224` (userTypeCorrectlyNamesFields) | HIGH |
| non-frozen UDT (`direc address`) | yes, same field names and types as the frozen one | same as frozen UDT | same | `T/functional/Cql3TupleTest.java:1295` (maybeFreeze with freezeTuples=false, run for both modes e.g. :463); handled in `S/Cql3SolrSecondaryIndex.java:1118-1138, 1235-1251` | HIGH |
| tuple (`tuple<int,text,float>`) | yes | `col`, `col.field1`, `col.field2`, ... (1-based) | `TupleField` plus one type per component | `S/core/schema/SchemaGenerator.java:229`; `T/core/schema/SchemaGeneratorTest.java:169-182` (tupleTypeCorrectlyNamesFields) | HIGH |
| UDT nested in a UDT | yes, any depth | `col.inner` is another `TupleField`, its fields are `col.inner.f` | `TupleField` at each level | `S/core/schema/SchemaGenerator.java:257-261`; `T/core/schema/SchemaGeneratorTest.java:227-249` (userTypeWithUserTypeField); data test `T/functional/Cql3TupleTest.java:963` (query `direc.name.firstname`) | HIGH |
| tuple in a UDT, or tuple in a tuple | yes | `col.field2` is a `TupleField`, its components `col.field2.field1`... | `TupleField` | `T/core/schema/SchemaGeneratorTest.java:185-205` (tupleTypeWithTupleTypeField); `T/functional/Cql3TupleTest.java:1310` (nestedtuple) | HIGH |
| `list<frozen<udt>>` | yes | one multiValued `TupleField` `col`, sub-fields `col.f` (multiValued only if the leaf itself is a collection) | `TupleField` with `multiValued=true` on `col`; the element type decides the sub-field types | `S/core/schema/FieldSpecification.java:60-80` (List/Set: multiValued, type taken from the element); `T/functional/AutoCoreTest.java:272-285` (testTupleCollection); `T/functional/Cql3TupleTest.java:1298` | HIGH |
| `set<frozen<udt>>` | yes, same as list | same as list | same | `S/core/schema/FieldSpecification.java:60-80`; `T/functional/Cql3TupleTest.java:1299` | HIGH |
| `list<frozen<tuple<...>>>` and `set<frozen<tuple<...>>>` | yes | same as the UDT collection with `fieldN` names | same | `T/functional/Cql3TupleTest.java:1304-1305` | HIGH |
| `map<text, frozen<udt>>`, value | rejected, no search field | auto generation yields a dynamic `TupleField` named `col*` (the Map branch builds a dynamic field from the value type) and validation then fails | n/a | `S/core/schema/FieldSpecification.java:76-82`; `S/CassandraIndexSchema.java:762-773`. The test that shows the error is for a map of UDT inside a UDT: `T/functional/Cql3TupleTest.java:1401-1420`. A top-level `map<text,frozen<udt>>` was not found in any test | MEDIUM |
| `map<text, frozen<udt>>`, key | no shape accepted: dynamic field keys must be text | n/a | n/a | `S/CassandraIndexSchema.java:775-779` | HIGH |
| UDT or tuple whose field is a collection (`listfield`, `setfield` of text) | yes | multiValued sub-field `col.listfield`, `col.setfield` | element type of the collection | `S/core/schema/SchemaGenerator.java:233-247`; queries on them: `T/functional/Cql3TupleTest.java:919` (testCollectionsInsideUDTSearch) | HIGH |
| UDT whose field is a `frozen<map<text,text>>` | yes | dynamic field `col.mapfield*` (query uses `col.mapfieldkey2`: the dynamic part is appended to the sub-field name without separator) | `StrField` | `S/core/schema/FieldSpecification.java:76-82`; `T/functional/Cql3TupleTest.java:884` (testDynFieldSearch) | MEDIUM (name of the generated dynamic field concluded from the Map branch and the query in the test) |
| tuple or UDT inside a collection that is itself inside a UDT/tuple (`list<tuple<list<int>>>` in a tuple) | yes | recursion handles List and Set element types only, so every level gets its own multiValued field | `TupleField` | `S/core/schema/SchemaGenerator.java:235-247, 257-261`; `T/functional/Cql3TupleTest.java:1312-1313, 1052` | HIGH |
| collection of collections, any position | rejected | n/a | n/a | error "Nested collections are not supported. Offending field: <x>" `S/CassandraIndexSchema.java:664-667` | HIGH |
| Duration or Vector anywhere inside | rejected | n/a | n/a | `S/core/types/V2TypeMapper.java:106, 194-212` | HIGH |
| UDT or tuple as partition or clustering key | rejected | n/a | n/a | error "Unsupported key type: TupleField for field: <x>" `T/functional/AutoCoreTest.java:304-315` (thrown in `S/CassandraIndexSchema.java:543`; the test asserts the text and "field: id2") | HIGH |
| UDT or tuple column on a Thrift-compatible table | rejected | n/a | n/a | `S/CassandraIndexSchema.java:611-620`; `S/ThriftSolrSecondaryIndex.java:237` | HIGH |

### C2.2 Tuple component names

1. A tuple component gets the name `field` plus its 1-based position: `field1`, `field2`, ... `S/core/schema/SchemaGenerator.java:229`; same rule in the indexer `S/Cql3SolrSecondaryIndex.java:386-388`, in `S/core/types/TupleField.java:67-69` and in `S/core/schema/FieldMatchingTools.java:74-85`. HIGH.
2. A UDT field keeps its own name. The name is validated at `S/core/schema/SchemaGenerator.java:230`. HIGH.
3. Nesting is written with dots: `col.sub.sub`. `S/core/schema/SchemaGenerator.java:231`. HIGH.
4. In a CQL string the dotted name is split on dots; for tuples the digits in the part are parsed and 1 is subtracted (`dse-core/src/main/java/com/datastax/bdp/util/SchemaTool.java:867-905`, the tuple branch around :893). Tests for a bad name: `T/cql/functional/CreateSearchIndexTest.java:1344-1435`. HIGH.

### C2.3 Solr type of each leaf

Answer: same as plain columns. The leaf type is mapped by `S/core/schema/FieldSpecification.java:60-100` through `V2TypeMapper.cassandraToSolrTypes` (`S/core/types/V2TypeMapper.java:77-103`). Nothing in the tuple path overrides it, except the `lowerCase` column option, which changes the leaf to `LowerCaseStrField` (`S/core/schema/SchemaGenerator.java:157-170`, which the sub-field path also uses: :251). HIGH.

For completeness (same table as the plain columns): blob to BinaryField, text/varchar to StrField, tinyint/smallint/int to TrieIntField, bigint to TrieLongField, uuid to UUIDField, timeuuid to TimeUUIDField, timestamp to TrieDateField, boolean to BoolField, float to TrieFloatField, double to TrieDoubleField, date to SimpleDateField, time to TimeField, inet to InetField, ascii to AsciiStrField, decimal to DecimalStrField, varint to VarIntStrField, DateRange to DateRangeField, point/linestring/polygon to SpatialRecursivePrefixTreeFieldType. `S/core/types/V2TypeMapper.java:77-103`. A manual schema may choose another compatible type, e.g. TextField for text (`test/conf/solr/tupleFieldSchema.xml`, sub-field `info.text_col`); the validation compares the Cassandra type behind the Solr type (`S/CassandraIndexSchema.java:749-757`).

### C2.4 Are the fields generated automatically? Syntax to select fields

1. Yes. `CREATE SEARCH INDEX ON <t>` without COLUMNS indexes every column; for a UDT or tuple the generator creates the parent `TupleField` and one field per leaf recursively, all `indexed=true`. `S/core/schema/SchemaGenerator.java:127-139, 220-265`; test `T/core/schema/SchemaGeneratorTest.java:169-249`. HIGH.
2. Selecting single fields: in `CREATE SEARCH INDEX ... WITH COLUMNS` the column list accepts a dotted name, `col.sub` or `col.sub.sub`, with optional options in braces. Grammar `dse-core/src/main/antlr/org/apache/cassandra/cql3/DseSearchParser.g:320-327`; help text `resources/cassandra/pylib/cqlhelp/cqlCreateSearchIndex.py:37,39`. HIGH. Examples with the exact text are in C7.
3. Rules for the columns list (all in `S/core/schema/SchemaGenerationOptions.java:81-163`, tests in `T/cql/functional/CreateSearchIndexTest.java:974-1325`):
   1. Selecting a sub-field also includes its parent fields.
   2. Selecting a parent includes all its sub-fields.
   3. `excluded:true` on a parent excludes all of its children; a child can be re-included with `excluded:false`.
   4. `indexed:false` on a parent turns off indexing for all children unless a child sets `indexed:true`.
4. `ALTER SEARCH INDEX SCHEMA ON <t> ADD field <name>` for a tuple column adds the parent and its sub-fields; `DROP field <name>` drops the field and its children; `DROP field "col.sub"` drops one child. Tests `T/cql/functional/AlterSearchIndexTest.java:508, 563, 577`; code `S/core/schema/SchemaBuilder.java:236-256`. HIGH.

### C2.5 Per-field flags on UDT/tuple fields

| Flag | Allowed on UDT/tuple fields? | file:line | Confidence |
|---|---|---|---|
| indexed | yes, per sub-field (COLUMNS `indexed`) | `S/core/schema/SchemaGenerationOptions.java:129-163`; `S/core/schema/SchemaBuilder.java:113` | HIGH |
| stored | no flag is written by the schema generator (only name, type, indexed, multiValued, docValues are written); stored values come from Cassandra and the whole UDT is returned as JSON (C4.6) | `S/core/schema/SchemaBuilder.java:37-38, 113-114` | MEDIUM |
| docValues | on leaf fields yes (default on for types that support it, option `docValues`); on the `TupleField` itself never. Auto-generated docValues on a `TupleField` are only a warning. An explicit docValues request on a leaf of a type that cannot have docValues (for example BoolField) fails. A sub-field gets no docValues if a parent is neither indexed nor docValues | `S/core/schema/FieldSpecification.java:34, 121`; `S/core/schema/SchemaBuilder.java:160-175`; `S/core/schema/SchemaGenerator.java:310-324`; tests `T/core/schema/AutoGenerationDocValuesTest.java:126-250`, `T/cql/functional/CreateSearchIndexTest.java:450-485, 1325` | HIGH |
| multiValued | automatic: true for a List or Set element and for collection leaves; the validator requires a multiValued field to map to List or Set (or to a multi-row schema) | `S/core/schema/FieldSpecification.java:60-80`; `S/CassandraIndexSchema.java:731-738` | HIGH |
| tokenized (TupleField only) | the `tokenized` property is restricted on `TupleField` | `S/core/types/TupleField.java:152` | HIGH |
| analyzers (text) | not in the auto-generated schema (text maps to StrField). A manual schema may give a leaf a `TextField` with analyzers (`test/conf/solr/tupleFieldSchema.xml`, `info.text_col`); text-tokenised restrictions for CQL WHERE are in `S/Cql3SolrSecondaryIndex.java:134-203` | `S/core/types/V2TypeMapper.java:77-103`; `test/conf/solr/tupleFieldSchema.xml` | MEDIUM |
| lowerCase | allowed per leaf (turns StrField into LowerCaseStrField); not together with copyField | `S/core/schema/SchemaGenerator.java:157-170` | HIGH |
| copyField | a UDT/tuple sub-field can be a copy field source. A copy field target that has a Cassandra column prefix is rejected. A tuple sub-field as copy destination is not supported | `S/CassandraIndexSchema.java:667-682, 711-713`; tests `T/functional/Cql3TupleTest.java:285-361` (names in C6) | HIGH |

### C2.6 Rejected combinations

| Case | Error text | file:line |
|---|---|---|
| Tuple or UDT column on a Thrift-compatible table (manual schema) | "Indexes over Tuple/UDT columns are not supported with the legacy Thrift index. Offending field: <x>" | `S/CassandraIndexSchema.java:617` |
| Same at index time | "Tuples/UDTs are not supported on Thrift-compatible tables, offending field: <x>" | `S/ThriftSolrSecondaryIndex.java:237` |
| Static column | "Indexes over static columns are not supported. Offending field: <x>" | `S/CassandraIndexSchema.java:635` |
| Dynamic multi-valued field | "Dynamic multi-valued fields are not supported. Offending field: <x>" | `S/CassandraIndexSchema.java:642` |
| Duration or Vector inside the type | "Cassandra type <x> is not supported in DSE Search and can not be mapped to any index field. Offending field: <y>" | `S/CassandraIndexSchema.java:659` |
| Nested collections | "Nested collections are not supported. Offending field: <x>" | `S/CassandraIndexSchema.java:666` |
| Indexed tuple in a multi-row document schema | "Tuples cannot be indexed in schemas that allow multi-row documents." | `S/CassandraIndexSchema.java:688`; test `T/functional/MultiRowDocumentTest.java:123` |
| Parent field missing from the schema | "Field: [<x>] doesn't exist." | `S/CassandraIndexSchema.java:699` |
| Parent TupleField neither indexed nor docValues but a sub-field is | "Tuple: [<x>] is not indexed neither has docValues but you are trying to index one of its subfields: [<y>]" | `S/CassandraIndexSchema.java:704-705` |
| Copy field target with a Cassandra column | "To avoid ambiguity, the copy field target <x> should not have a corresponding Cassandra column." | `S/CassandraIndexSchema.java:712` |
| Dynamic field not on a Map | "Dynamic field <x> should be mapped to Map type, found: <y>" | `S/CassandraIndexSchema.java:766` |
| Dynamic field that is a TupleField (map of UDT/tuple) | "Dynamic fields cannot be tuple/UDT on CQL3 tables, offending field: <x>" | `S/CassandraIndexSchema.java:772`; test `T/functional/Cql3TupleTest.java:1419` (field `udtcol_list.mapfield*`) |
| Dynamic field map with non-text keys | "Dynamic field <x> should be mapped to Map type with text keys, found: <y>" | `S/CassandraIndexSchema.java:777` |
| Frozen map indexed as a dynamic field | "Cannot index frozen maps. Offending field: <x>" | `S/CassandraIndexSchema.java:727` |
| Multi-valued field on a non list/set | "Multi-valued field '<x>' should be mapped to either List or Set types, found: <y>" | `S/CassandraIndexSchema.java:735` |
| Solr and Cassandra type mismatch (also a manual `TextField` for a UDT, or a UDT mapped to a text field) | "Solr type '<x>' and Cassandra type '<y>' do not match for field '<z>'." | `S/CassandraIndexSchema.java:753`; tests `T/functional/Cql3SolrSchemaTest.java:427, 440`, `T/SchemaValidationTest.java:393` |
| Map with UDT values at index time | "Tuples/UDTs as Map values are not supported, offending field: <x>" | `S/Cql3SolrSecondaryIndex.java:474` |
| Tuple or UDT as key | "Unsupported key type: TupleField for field: <x>" | `S/CassandraIndexSchema.java:543`; test `T/functional/AutoCoreTest.java:304-315` |
| Auto generation with an unsupported type and no lenient option | "Type <x> is not supported with automatic Solr schema generation. Specify 'lenient: true' in your resource generation options to ignore unsupported columns." | `S/core/schema/FieldSpecification.java:100-102`; with `lenient:true` the column is ignored with a warning (:96-99) |
| Duration inside a non-frozen set | "Invalid type set<duration> for column d: duration types are not supported within non-frozen sets" | `T/functional/Cql3SolrSchemaUnsupportedTypesTest.java` (:161-216) |
| Bad sub-field name in COLUMNS | "Undefined name <x> in COLUMNS clause" | `S/core/schema/SchemaGenerationOptions.java:247`; tests `T/cql/functional/CreateSearchIndexTest.java:1344-1435` (blah, field0, out-of-range index, non-integer index, sub-field on a non-tuple column, unknown UDT field) |
| Unknown option on a column | "Undefined option(s) <x> on column <y>" | `S/core/schema/SchemaGenerationOptions.java:257` |
| lowerCase together with copyField | "Cannot have the combination of lowerCase and copyField flags on a column" | `S/core/schema/SchemaGenerator.java:164` |
| Explicit docValues on a leaf that cannot have it | "Field <x> of type class <y> is not compatible with docValues=true" (test text for BoolField: "Field <x> of type class org.apache.solr.schema.BoolField is not compatible with docValues=true") | `S/core/schema/SchemaBuilder.java:167-172`; test `T/cql/functional/CreateSearchIndexTest.java:461-471` |
| Field name with illegal characters (warning only) | "Column [<x>] is wrongly named for DSE Search. Field names should not start with a digit and consist of alphanumeric or underscore characters only." | `S/CassandraIndexSchema.java:673-674` |

Notes:
1. Only the combinations above were found by reading the validation method end to end (`S/CassandraIndexSchema.java:625-782`).
2. The line numbers of this section were checked with grep on the file.
