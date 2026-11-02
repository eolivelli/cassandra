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
2. Selecting single fields: in `CREATE SEARCH INDEX ... WITH COLUMNS` the column list accepts a dotted name, `col.sub` or `col.sub.sub`, with optional options in braces. Grammar `dse-core/src/main/antlr/org/apache/cassandra/cql3/DseSearchParser.g:320-327`; help text `resources/cassandra/pylib/cqlhelp/cqlCreateSearchIndex.py:37,39` (this help file is not tracked in tag 6.9.26, see the caution in C7.1). HIGH for the grammar, MEDIUM for the help text. Examples with the exact text are in C7.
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

## C3 — Indexing a row

### C3.1 How a UDT/tuple value is split into search fields

1. Answer: one Lucene field per leaf value, and one separate **child Lucene document** per UDT/tuple instance. The root columns of the row go in the parent document. Evidence: `S/Cql3SolrSecondaryIndex.java:375-519` (`addTupleToDocuments` creates a new child document, fills it with the leaf fields, and appends it only if it has at least one field :514-517). Confidence HIGH.
2. The row is read from Cassandra at index time and each cell is turned into field values in `populateDocuments` (`S/AbstractSolrSecondaryIndex.java:1356-1490`). When the column type is a tuple or UDT, `addTupleToDocuments` is called with the split component values (:1445). HIGH.
3. A nested UDT/tuple produces its own child document through a recursive call (`S/Cql3SolrSecondaryIndex.java:411-424`). So `direc.name.firstname` lives in a child that belongs to the nested UDT `direc.name`, and `direc.city` lives in the child of `direc`. HIGH.
4. A collection leaf (list or set of simple values) inside a UDT/tuple is added as multi-valued fields on the same child document (:427-465). HIGH.
5. The child is created only if the tuple field itself is indexed (or docValues) or if one of its sub-fields is a copy field source (:386). `shouldIndexField` is: not a BinaryField, and indexed or has docValues (`S/AbstractSolrSecondaryIndex.java:1198-1202`). HIGH.
6. Copy fields of a sub-field are applied to the parent document (:507). HIGH.

### C3.2 Collections of UDTs: block join, elements kept together

1. Answer: block join (child documents). Each element of a `list<frozen<udt>>` or `set<frozen<udt>>` calls `addTupleToDocuments`, so each element gets its own child document. `S/Cql3SolrSecondaryIndex.java:635-664` (`addCollectionToDocuments`). Confidence HIGH.
2. The fields of one element stay together because they are all on the same child document. The query parser `{!tuple}` matches within one child (C4). HIGH.
3. Multi-valued fields in the parent are not used for UDT elements; they are used only for collections of simple values (:666-672). HIGH.
4. Block layout: the code first builds the parent as the first document and the children after it, then `postProcessDocuments` moves the parent to the end, so Lucene gets children first, parent last (`S/Cql3SolrSecondaryIndex.java:351-372`). HIGH.
5. Marker field: every document of a block (only when there is more than one document) gets the field `_parent_`, value `T` on the parent and `F` on the children (:353-366; constants `S/CassandraIndexSchema.java:104-107`). A row without children has no marker. HIGH. Consequence: the filter `-_parent_:F` (C4) works for rows with and without children.
6. The unique key is added to every document of the block, so that deleting the parent also deletes the children (`S/Cql3SolrSecondaryIndex.java:576-598`, comment at :585-587). The partition-key field goes only to the parent (:560-569). Token fields go to all documents (`S/AbstractSolrSecondaryIndex.java:1052-1085`). HIGH.
7. The update command treats a request with more than one document as a block (`isBlock`, `S/handler/update/CassandraAddUpdateCommand.java:75`), uses the unique key as the block id (:81) and takes the last document as the parent (:~101). HIGH.

### C3.3 Nulls, unset, null UDT, empty collection

| Case | What is indexed | file:line | Confidence |
|---|---|---|---|
| Null or unset sub-field value | Nothing for that sub-field; other sub-fields of the same child are indexed | `S/Cql3SolrSecondaryIndex.java:405-408` | HIGH |
| Trailing null components (the serialized value is shorter than the type) | Treated as null; the component array is shorter than the type and missing positions are null | `S/Cql3SolrSecondaryIndex.java:402-404` | HIGH |
| All components null | The child has no fields, so no child document is added (the parent is indexed as usual) | `S/Cql3SolrSecondaryIndex.java:514-517` | HIGH |
| Null whole UDT/tuple column | No cell exists, so the column is skipped and nothing is indexed for it | `S/AbstractSolrSecondaryIndex.java:~1395-1399` (cell not found: skip) | MEDIUM |
| Removed or expired cell | Skipped | `S/AbstractSolrSecondaryIndex.java:~1402-1405` | MEDIUM |
| Empty string in a text/string sub-field | Indexed as an empty value for StrField; the query test uses an empty field with `-field:[* TO *]` (C4) | `S/AbstractSolrSecondaryIndex.java:1147-1160`; `T/functional/Cql3TupleTest.java:821-851` | MEDIUM |
| Empty string in a numeric (Trie) or DateRange sub-field | Skipped | `S/AbstractSolrSecondaryIndex.java:1151-1154, 1513-1516` | HIGH |
| Empty frozen `list`/`set` of UDT (collection with zero elements) | Nothing is indexed; an empty accessor is returned | `S/Cql3SolrSecondaryIndex.java:1199`; test `T/functional/FrozenCollectionsTest.java:145` (shouldIndexEmptyFrozenCollectionOfUserDefinedType) | HIGH |
| BinaryField (blob) sub-field | Never indexed (stored value only comes back from Cassandra) | `S/AbstractSolrSecondaryIndex.java:1198-1202` | HIGH |

### C3.4 Non-frozen UDT: update or delete of a single field

1. The accessor that walks the row filters out the cells of tuple/UDT columns and, for each such column, builds one synthetic "frozen summary cell" (`S/Cql3SolrSecondaryIndex.java:1087-1094` for the filter; :1118-1138 for the summary). The comment at :1065-1079 explains the intent: reuse the frozen tuple logic. HIGH.
2. The summary cell has the maximum TTL of the sub-cells and the minimum local deletion time of the sub-cells (:1123-1131). HIGH.
3. The UDT value is rebuilt from the cells: each sub-cell is placed by its cell path index; comment "UDTs only have depth of 1" (:1235-1251). Missing (null) sub-cells stay null. HIGH.
4. `indexDocument` re-reads the whole row from Cassandra (partition read with the clustering prefix) and builds the document again (`S/Cql3SolrSecondaryIndex.java:797-815`). So an update or a delete of a single UDT field reindexes the whole row document (parent and all children). Confidence HIGH for the re-read; MEDIUM for the claim that the update always goes through this path (the caller of `indexDocument` was not traced for every mutation type).
5. Test with TTL on a single sub-field of a non-frozen UDT: `T/functional/Cql3SolrTTLTest.java:243` (testNonFrozenTuplesSubFieldsTTL). Test with NULL values in a non-frozen UDT: `T/functional/Cql3TupleTest.java:195` (testNonFrozenUDTWithNULLValues). Tests run in two modes, frozen and non-frozen (`freezeTuples` parameter, :463-476, :489, :521, :552, :716). HIGH.

### C3.5 Deletes

1. Parent and children are deleted together because they share the unique key (see C3.2 item 6). HIGH.
2. A delete by query (`<delete><query>`) is run against parents only: the query is combined with the exclusion of `_parent_:F` (`S/Cql3CassandraRowWriter.java:46-52`), so children are not counted. Tests: `T/functional/Cql3TupleTest.java:521` (testDeleteByQueryWithSimpleKey, 20 documents become 18 when two rows with children are deleted) and :489, :552. HIGH.

### C3.6 Limits

1. Number of elements: UNANSWERED (no limit found). One sentence: no constant or check on the number of UDT/tuple instances or on the size of a collection exists in the indexing code. Files searched: `S/Cql3SolrSecondaryIndex.java`, `S/AbstractSolrSecondaryIndex.java`, `S/handler/update/CassandraAddUpdateCommand.java`, `S/core/schema/SchemaGenerator.java`, `S/CassandraIndexSchema.java` (grep for max/limit/child/depth/nest returned nothing relevant). Confidence MEDIUM.
2. Nesting depth: UNANSWERED for a numeric limit; recursion is unbounded in `explodeTupleTypeFields` and `addTupleToDocuments` (`S/core/schema/SchemaGenerator.java:257-261`; `S/Cql3SolrSecondaryIndex.java:411-424`). The Cassandra limit on nesting of frozen types applies on the table side. Test with several levels: `T/functional/Cql3TupleTest.java:1052` and the graph tests (C6). Confidence MEDIUM.
3. Value size: UNANSWERED, no check found in the files above.
4. Rejections that act as limits: collections nested in collections are rejected; tuples are rejected in multi-row-document schemas; maps with UDT values are rejected (C2.6).

## C4 — Queries

### C4.1 `solr_query` syntax on UDT fields, also inside collections

1. Syntax: the query parser prefix `{!tuple}` followed by `<column>.<sub>[.<sub>...]:<value>` in normal Solr/Lucene syntax. The same text works over HTTP Solr and as the `q` of `solr_query` in CQL. Evidence: `T/functional/Cql3TupleTest.java:780-819` (testSubFieldSearch: UDT `direc.zip`, `direc.city`, tuple `tuplecolumn.field1`, both over HTTP and CQL). Confidence HIGH.
2. Field inside a collection of UDTs or tuples uses the same path as for a single UDT: `udtcol_list.street:*`, `udtcol_set.street:*`, `tuplecollection_list.field1:3`, `tuplecollection_set.field1:3` (`T/functional/Cql3TupleTest.java:1089-1148`). HIGH.
3. Nested UDT: `direc.name.firstname:Bilbo`; nested tuple: `nestedtuple.field3.field1:6` (:963-998). HIGH.
4. Collection leaf inside a UDT: `direc.listfield:listval1`, `direc.setfield:setval1` (:919-961); collection of UDTs inside a UDT: `direc.names.firstname:*` (:1000-1050); collection inside nested UDT collections (:1052-1087). HIGH.
5. Dynamic map leaf inside a UDT: `direc.mapfieldkey2:dynVal2` (:884-917). HIGH.
6. The generated name of a UDT/tuple sub-field is used as is in the query; no quoting is needed in `solr_query` (the quoting helper `S/Cql3Utils.java:~403-420` is for CQL column lists). MEDIUM.

### C4.2 The tuple/UDT parser

1. Real name: `tuple`, class `TupleQParserPlugin` (`S/search/TupleQParserPlugin.java:26`), registered in `S/core/CassandraSolrConfig.java:208-210`. HIGH.
2. What it is: a subclass of the Solr block-join **parent** parser. The text after `{!tuple}` is a query over **child documents**; the parser returns the parents of the matching children. The parent filter is fixed by the class to `_parent_:T` (`S/search/TupleQParserPlugin.java:45`, constants `S/CassandraIndexSchema.java:104-107`). The user never writes the `which` parameter. HIGH.
3. Meaning: the text of one `{!tuple ...}` clause is a query over child documents, and a Lucene query over one document sees only the fields of that document. So several conditions joined by AND inside one clause can only match when one child document holds all of those fields, that is, one UDT instance or one collection element. This is concluded from the document model (C3.1, C3.2) and from the parser being a block-join parent parser. MEDIUM. No test was found that puts two conditions on different elements of the same collection into one clause and expects no match: the queries in `T/functional/FrozenCollectionsTest.java:169-205` (shouldIndexFrozenCollectionOfUserDefinedType) have one condition each (`names.first:foo`, `names.last:bar`, `names.first:John`, `names.last:Smith`; the last query `before:0 AND after:0` is a plain query on parent fields). So "same element" is not covered by a DSE test: UNANSWERED as tested behaviour, to be checked in the lab.
4. Because nested UDTs are child documents of their own (C3.1 item 3), two conditions in one clause that address different levels of nesting (for example `direc.city` and `direc.name.firstname`) fall on different child documents. No test combining them in one clause was found. LOW, inferred from the document model.
5. Forms of the clause: inline `{!tuple}direc.name.firstname:Bilbo`, or with the `v` local parameter: `{!tuple v='direc.name.firstname:Sam'}` (`T/functional/Cql3TupleTest.java:1209-1215, 1231-1240`). HIGH.
6. Combining several clauses: each `{!tuple}` clause is its own join, so the conditions of two clauses do not need to hit the same child:
   1. `({!tuple}direc.name.firstname:Sam AND {!tuple}udtcol_list.name.firstname:Sam)` returns 1 row (both conditions hold on the same row, in different columns); with `...Sam AND ...Bilbo` it returns 0 (`T/functional/Cql3TupleTest.java:1150-1262`, testBlockJoins). HIGH.
   2. OR across clauses works and returns all rows (:1181-1200). HIGH.
   3. `+{!tuple v='...'} +{!tuple v='...'}` is the equivalent form with the `v` parameter (:1231-1240). HIGH.
7. Combination with normal queries: a clause can be combined with plain field queries on the parent document in the same `q` (the join returns parents). No dedicated test of the mix was read. LOW.
8. Combination with `fq`: not tested for the `{!tuple}` parser in the files read. UNANSWERED for fq with `{!tuple}`; searched `T/functional/Cql3TupleTest.java`, `T/functional/FrozenCollectionsTest.java`. The filter cache is used for the parent join query: test `T/functional/Cql3TupleTest.java:93-132` (testParentQueryCaching, DSP-12812; second execution reads the filter cache and does not put again). HIGH for the cache fact.
9. Parents only: DSE adds the filter `-_parent_:F` to every normal request, so child documents never come back as results (`S/dht/ShardRouter.java:324, 386, 839-845`; `S/fcwarmer/WarmupQueryExecutor.java:65`). A `*:*` count therefore counts parents only. HIGH.
10. The stock Solr `{!parent}` and `{!child}` parsers are rejected (`S/core/CassandraSolrConfig.java:99-103`); tests `T/functional/Cql3TupleTest.java:598-620`. HIGH.
11. To look for children explicitly, a query can name the marker field inside the clause: `{!tuple}_parent_:F AND -direc.empty_field:[* TO *]` (`T/functional/Cql3TupleTest.java:821-851`). HIGH.

### C4.3 Query kinds on UDT/tuple fields

All rows are for fields inside `{!tuple}` over HTTP/`solr_query` unless the evidence says otherwise.

| Kind | Supported? | file:line | Confidence |
|---|---|---|---|
| term (string, int, etc.) | yes: `direc.city:bcn`, `tuplecolumn.field1:1` | `T/functional/Cql3TupleTest.java:780-819` | HIGH |
| term, several values | yes: `direc.name.firstname:(Bilbo OR Sam)` | `T/functional/Cql3TupleTest.java:1170-1180` | HIGH |
| range | yes: `direc.zip:[0 TO 5]`, `[5 TO *]` (used as facet queries) | `T/functional/Cql3TupleTest.java:181-190`; graph range forms `{23 TO *}`, `[23 TO *}`, `{* TO 23}`, `{* TO 23]` in `dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatementTest.java:1015-1075` | HIGH |
| date term | yes: full ISO form in quotes `direc.time:"1970-01-17T15:17:11.014Z"` | `T/functional/Cql3TupleTest.java:853-882` | HIGH |
| prefix | yes: `field:some_text*` generated by DSE Graph for prefix predicates on a UDT leaf | `dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatementTest.java:1236-1330` (cases Prefix, TextStartingWith) | MEDIUM (built query text is asserted, not executed) |
| suffix and wildcard | yes: `field:*some_text` and the regex form `field:/.*some_text.*/` for containing; CQL `LIKE` forms use `*x`, `x*`, `*x*` | `dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatementTest.java:1236-1330`; `S/cql/NativeCQLSolrSelectStatement.java:~300-310` | MEDIUM |
| phrase / analysed text | phrase with slop `field:"some_text"~3`, token, fuzzy `field:some_text~3`, regex `field:/some_text/` are generated for UDT leaves; they are only meaningful when the leaf is a `TextField` (manual schema). Auto-generated schema maps text to StrField (C2.3) | `dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatementTest.java:1236-1330` | MEDIUM |
| exists / not null | yes: `direc.zip:*`, `udtcol_list.street:*`, `direc.names.firstname:*` | `T/functional/Cql3TupleTest.java:919-1087` | HIGH |
| missing sub-field value | yes, with the child filter inside the clause: `_parent_:F AND -direc.empty_field:[* TO *]` (test expects all rows) | `T/functional/Cql3TupleTest.java:821-851` | HIGH |
| negation | yes inside a clause (above); in generated queries the negation prefix is moved in front of the tuple clause: `-{!tuple}...` | `dse-graph-server/src/main/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatement.java:185-200`; CQL `<>` path `S/cql/NativeCQLSolrSelectStatement.java:~315` | MEDIUM |
| IN (several values) | yes (graph `Within` produces `field:(23 OR 45)`) | `dse-graph-server/src/test/java/com/datastax/bdp/graphv2/dsedb/query/SearchPreparedStatementTest.java:1105-1160` | MEDIUM |

### C4.4 Sorting and faceting

| Operation | Supported? | file:line | Confidence |
|---|---|---|---|
| sort on a UDT/tuple sub-field, HTTP | no: request fails with a remote Solr exception | `T/functional/Cql3TupleTest.java:134-192` (testTupleExplicitlyUnsupportedFeatures) | HIGH for the fact; the error text is not asserted in the test, so UNANSWERED for the exact text (searched the test and `S/SolrRequestGuardrail.java`) |
| sort on a UDT/tuple sub-field, CQL `solr_query` with `sort` | no: InvalidQueryException | same test | HIGH |
| facet field on a sub-field, HTTP | no | same test | HIGH |
| facet field on a sub-field, CQL `solr_query` | no | same test | HIGH |
| facet query using `{!tuple}` | yes (two facet queries with ranges return two entries) | same test | HIGH |
| group on a sub-field | not tested in the files read | UNANSWERED; searched `T/functional/Cql3TupleTest.java`, `S/SolrRequestGuardrail.java` | LOW |
| why it fails | the sub-fields of a block-join child have docValues only when the leaf type supports it, but the facet and sort run on parent documents; the field cache is disabled by default and a field without docValues fails with "Field cache is disabled, set the field=<x> to be docValues=true and reindex. ..." (`S/DSEFieldCacheImpl.java:~79-90`). This is a reading of the code paths, not a statement made by DSE | `S/DSEFieldCacheImpl.java:75-90`; `dse-search/src/main/java/com/datastax/bdp/config/DseSearchConfig.java:133-134` | LOW |
| sort or facet on a TextField with docValues | rejected unless the property `textfield.docvalues.queries.allow` is set | `S/DSESearchProperties.java:43,47`; `S/SolrRequestGuardrail.java:94-127` (message "It's not allowed to apply facet, group or sort on TextField <x> with docValues enabled. Use StrField or LowerCaseStrField instead") | HIGH |

### C4.5 CQL `WHERE` on UDT/tuple columns without `solr_query`

1. Supported for equality on a whole UDT or tuple value: `SELECT * FROM <t> WHERE skill={name:'masonry',type:'bricks'}` and `... WHERE skill=('masonry','bricks')`. The statement is turned into one `{!tuple v='<col>.<sub>:(<value>)'}` clause per component. Code `S/cql/NativeCQLSolrSelectStatement.java:205-250` (`addExpression`), template :185. Test `T/functional/NativeCQLSolrQueryTest.java:860-883` (UDT), :914-936 (tuple). HIGH.
2. A null or missing component is sent as the empty value (:222), so a partial value `skill={name:'masonry'}` is searched as `type` equal to empty and returns 0 rows for a row with a non-empty `type` (test :875, expected count 0 through the search index). A row whose component really is the empty string matches (:878-881). HIGH.
3. Operators per component: after expansion the component goes through `buildNewSearchClause` (:272-325): CONTAINS, EQ, LIKE_MATCHES (exact, quoted); LT, LTE, GT, GTE (range, two bounds merged per column); LIKE_CONTAINS, LIKE_PREFIX, LIKE_SUFFIX; NEQ (negated clause); IS_NOT (exists); CONTAINS_KEY and IN. Anything else: "Expression not supported: [<x>] [<y>] [<z>]". HIGH for the code. It is not verified that the CQL grammar lets the range or LIKE operators be written on a whole UDT value, so only EQ on a whole value is tested. MEDIUM.
4. Not supported, with error texts:
   1. "Searching collections of tuples is unsupported" (:213). Collections of UDTs fall into this case.
   2. "Searching tuples with nested tuples is unsupported" (:226).
   3. "Searching tuples with nested collections is unsupported" (:230).
   Tests: `T/functional/NativeCQLSolrQueryTest.java:885-912` (UDT with a collection, UDT with a nested UDT) and :938-962 (tuples); they check only that the query is invalid, not the text. HIGH.
5. A single sub-field in CQL `WHERE` (for example `WHERE skill.name = 'x'`): not found in the tests read. UNANSWERED; searched `T/functional/NativeCQLSolrQueryTest.java`, `S/cql/NativeCQLSolrSelectStatement.java`.
6. Whether the native search path is used: `S/cql/SolrQueryOperationFactory`'s comment says Solr is not used unless the projection is only plain identifiers, `count(*)`, or UDT sub-field selections (`dse-search/src/main/java/com/datastax/bdp/cassandra/cql3/SolrQueryOperationFactory.java:417`). HIGH.
7. `supportsOperator` (`S/Cql3SolrSecondaryIndex.java:134-203`) rejects with "Operator <x> is not supported. Offending column: <y>" the operators ANN, BOUNDED_ANN, ANALYZER_MATCHES, NOT_IN, NOT_CONTAINS, NOT_CONTAINS_KEY, NOT_LIKE and its variants. It also says: decimal, varint and boolean are backed by strings and only allow EQ, IN, IS NOT, NEQ ("<type> is backed in Solr by a String so it doesn't support operator <x>. Offending column: <y>"); "CONTAINS on a map is not supported."; "Equality on a collections is not supported."; "LIKE operator is only supported against text types."; "Tokenized text only supports LIKE and IS NOT NULL operators. Offeding field: <x> for operator: <y>". These checks are by column type and apply to the top-level column; their effect on sub-fields was not traced. HIGH for the texts, LOW for sub-field effect.

### C4.6 Result shape

1. The whole row comes back. Nothing returns only the matching element of a collection. Evidence: tests assert on the full value of the column, for example the whole `udtcol_list` value (`T/functional/Cql3TupleTest.java:1089-1148`, the first element of the list is read after a match on a field). MEDIUM (negative claim from the tests and from the join design: the result is the parent).
2. Over HTTP, a UDT/tuple column is returned as a JSON string; nested UDTs are objects inside it; collections of UDTs are lists of JSON strings; dates are in ISO form; blobs are base64 text. Evidence: `T/functional/Cql3TupleTest.java:963-998` (parse of the JSON string), :622-690 (blob and date cases), `S/core/types/TupleField.java:51-62, 173`. HIGH.
3. Over CQL, the value is returned as the native UDT/tuple value. Single pass queries rebuild the native value from the stored JSON (`S/cql/SinglePassRowResponseHandler.java:238-240`); test `T/functional/Cql3TupleTest.java:642-690`. HIGH.
4. CSV writer: UDT and tuple columns are written as the JSON string (`T/functional/SolrCsvWriterTest.java:154, 199`). MEDIUM.
5. Projection of sub-fields in CQL: `SELECT name.lastname, name."firstName" FROM <t> WHERE solr_query=...` is supported; the sub-field maps to the underlying column and aliases are rejected with "Aliased column names, UDFs and similar features are not available for Solr queries. Offending inputs are [<x>] and [<y>]." (`S/cql/SolrSelectStatement.java:~126-138`; test `T/functional/Cql3TupleTest.java:213-259`). HIGH.
6. Other error texts of `solr_query` statements: "Solr queries do not allow offsets, but OFFSET <x> was provided." exists in 6.9.26 (`S/cql/SolrSelectStatement.java:120-123`; see C8).

## C5 — Schema changes and limits

### C5.1 `ALTER TYPE ... ADD field` and `RENAME field`

1. What happens to the search schema: UNANSWERED. One sentence: DSE Search has no listener or handler for changes of a user type; nothing in the search module reacts to `ALTER TYPE`. Files searched: all of `dse-search/src/main` (grep for `ALTER TYPE`, `onAlterUserType`, `AlterType`: no match), `S/core/CoreCleanupListener.java` (only `onDropTable`, :20), `S/core/CoreEncryptionListener.java` (only `onCreateTable` :16, `onAlterTable` :23, `onDropTable` :30), and `dse-search/src/test` (grep for `ALTER TYPE`: no match). Confidence MEDIUM (a negative result by grep; the type change code in the core Cassandra module of the bdp tree was not read).
2. What the code implies, as a reading and not as a DSE statement:
   1. The search schema is a stored XML file with explicit fields per sub-field (C2.1), so a new UDT field does not appear in it by itself.
   2. When the schema is auto generated, the user adds the new field with `ALTER SEARCH INDEX SCHEMA ON <t> ADD field "<col>.<newfield>"` (the same command that adds a tuple column and its children: `T/cql/functional/AlterSearchIndexTest.java:508`; the code in `S/core/schema/SchemaBuilder.java:236-256`), then `RELOAD SEARCH INDEX`. LOW for the first half of this sentence (adding a single new sub-field to an existing tuple was not found in a test; only adding a whole tuple column and dropping one child are tested).
   3. When rows were written before the schema knew a field, the indexer skips any sub-field that has no schema field (`S/Cql3SolrSecondaryIndex.java:396-400`: a sub-field with no schema field is skipped). Test: `T/functional/Cql3TupleTest.java:261` (testMissingSchemaTupleField, DSP-9711): a core created with a schema that does not contain the UDT column still indexes both rows (2 documents). HIGH for the skip.
3. Reindex: `ALTER SEARCH INDEX SCHEMA` and `RELOAD SEARCH INDEX` print warnings that say what reindex is needed: "Full reindex with deleteAll=true required:" when docValues, the field type or a text field type changed; "Incremental reindex with deleteAll=false required:" when fields were added; then lines "docValues changed for fields: <x>", "field type changed for fields: <x>", "text field type definition changed: <x>", "new fields added: <x>" (`dse-search/src/main/java/com/datastax/bdp/cassandra/cql3/statements/SolrSchemaChangedWarnings.java:14-62`; called from `AlterSearchIndexStatement.java:116` and `ReloadSearchIndexStatement.java:95` in the same directory; test `T/cql/functional/SchemaChangedWarningsTest.java:49-58`). HIGH. Nothing there is specific to UDTs.
4. RENAME of a UDT field: UNANSWERED, same files as item 1. The search schema names sub-fields by UDT field name (C2.2), so a rename changes the name the schema would need; nothing in the code handles it.

### C5.2 Unsupported CQL types inside a UDT or tuple

| Type | Supported? | Error text | file:line | Confidence |
|---|---|---|---|---|
| duration (anywhere inside a UDT/tuple, also in a collection leaf) | no | In a manual schema: "Cassandra type <x> is not supported in DSE Search and can not be mapped to any index field. Offending field: <y>". In auto generation: "Type <x> is not supported with automatic Solr schema generation. Specify 'lenient: true' in your resource generation options to ignore unsupported columns." (with `lenient:true` the column is ignored and a warning is logged) | `S/core/types/V2TypeMapper.java:106, 194-212`; `S/CassandraIndexSchema.java:655-662`; `S/core/schema/FieldSpecification.java:93-102`; tests `T/functional/Cql3SolrSchemaUnsupportedTypesTest.java:161-216` | HIGH |
| vector | no (6.9 only; 6.8.65 has only duration in the list) | same texts | `S/core/types/V2TypeMapper.java:106` | HIGH |
| counter | UNANSWERED: not mentioned in the search module; a counter cannot be part of a UDT/tuple in Cassandra itself. Files searched: `S/core/types/V2TypeMapper.java`, `S/CassandraIndexSchema.java` | | | LOW |
| blob | allowed; mapped to `BinaryField`, which is never indexed or given docValues, only returned (JSON base64) | no error | `S/core/types/V2TypeMapper.java:77`; `S/AbstractSolrSecondaryIndex.java:1198-1202`; tests `T/functional/Cql3TupleTest.java:622-690` | HIGH |
| nested collection (collection of collections) | no | "Nested collections are not supported. Offending field: <x>" | `S/CassandraIndexSchema.java:664-667` | HIGH |
| collection leaf inside a UDT/tuple | yes (list, set; frozen collections inside non-frozen UDTs: the test comment says "Non-fozen Tuples require frozen collections atm") | no error | `T/functional/Cql3TupleTest.java:1282-1283` | HIGH |
| map leaf inside a UDT/tuple | yes as a dynamic field when frozen and with text keys | otherwise "Dynamic field <x> should be mapped to Map type with text keys, found: <y>" | `S/CassandraIndexSchema.java:762-780` | HIGH |
| map with UDT/tuple values | no | "Dynamic fields cannot be tuple/UDT on CQL3 tables, offending field: <x>" and, at index time, "Tuples/UDTs as Map values are not supported, offending field: <x>" | `S/CassandraIndexSchema.java:772`; `S/Cql3SolrSecondaryIndex.java:474` | HIGH |
| non-frozen UDT inside a collection | not a Cassandra shape (collections require frozen elements) | n/a | n/a | MEDIUM |
| non-frozen UDT as a column | yes | no error | C3.4 | HIGH |
| smallint, tinyint | yes, mapped to `TrieIntField` | no error | `S/core/types/V2TypeMapper.java:79-81` | HIGH |
| decimal, varint | yes, stored as strings in Solr (`DecimalStrField`, `VarIntStrField`); CQL `WHERE` allows only EQ, IN, IS NOT, NEQ | see C4.5 item 7 | `S/core/types/V2TypeMapper.java:96-97`; `S/Cql3SolrSecondaryIndex.java:145-155` | HIGH |
| time-uuid, uuid, inet, date, time, timestamp, ascii, boolean, float, double | yes | no error. A BoolField leaf cannot get docValues (error in C2.6) | `test/conf/solr/tupleFieldSchema.xml` shows one leaf of each type | HIGH |

### C5.3 Configuration options that change UDT/tuple indexing

No option specific to UDT/tuple indexing was found: UNANSWERED for a dedicated option. Files searched: `dse-search/src/main/java/com/datastax/bdp/config/DseSearchConfig.java`, `S/DSESearchProperties.java`, `S/core/CassandraAutoCoreOptions.java`, `S/core/schema/SchemaGenerationOptions.java`. The options that touch the same code paths are:

| Option | Default | Effect | file:line | Confidence |
|---|---|---|---|---|
| `lenient` (resource generation option of `CREATE SEARCH INDEX ... WITH OPTIONS`) | false | Unsupported column types (duration, vector) are skipped with a warning instead of failing; applies to leaves of UDTs/tuples | `S/core/schema/SchemaGenerationOptions.java:40-67`; `S/core/schema/FieldSpecification.java:93-102` | HIGH |
| COLUMNS options `indexed`, `docValues`, `copyField`, `lowerCase`, `excluded` (per column or per sub-field) | indexed true; docValues by type default | see C2.4 and C2.5 | `S/core/schema/SchemaGenerationOptions.java:29-35, 81-211` | HIGH |
| `solr_field_cache_enabled` (dse.yaml) | false | Allows sort/facet on fields without docValues through the field cache; a request parameter `useFieldCache` overrides it. Sort/facet on a UDT sub-field is rejected in the test irrespective of this option, which was not varied | `dse-search/src/main/java/com/datastax/bdp/config/DseSearchConfig.java:133-134, 435`; `S/FieldCacheUtil.java` | MEDIUM |
| `textfield.docvalues.queries.allow` (core file `dse-search.properties`) | false | Without it, sort, facet and group on a `TextField` with docValues are rejected | `S/DSESearchProperties.java:39, 43, 47`; `S/SolrRequestGuardrail.java:94-127` | HIGH |
| `cql_solr_query_paging` (dse.yaml; values include `driver`) | see test setup | Paging mode of `solr_query`; used by the tuple tests (`T/functional/LowerCaseStrFieldTestBase.java:159`); not UDT-specific | `S/cql/CqlSolrQueryExecutor.java:238` | MEDIUM |
| Shard options (`shard.shuffling.strategy`, `shard.set.cover.finder`, `shard.set.cover.finder.inertia`) | RANDOM, STATIC, 1 | Shard routing; not UDT-specific | `S/DSESearchProperties.java:40-42, 46-49` | HIGH |

## C6 — Tests

`T/` = `dse-search/src/test/java/com/datastax/bdp/search/solr/`. `G/` = `dse-graph-server/src/test/java/com/datastax/bdp/graphv2/`. Resources are in `test/conf/solr/` (the tests refer to them as `solr/<file>`). Scenario lines were written from the test bodies read for this section; where a body was not opened the line says "name only". Run modes: the Cql3TupleTest scenarios named "frozen / non-frozen" run twice, once with frozen UDT/tuple columns and once with non-frozen ones.

### C6.1 Test schema used by the main functional test

`T/functional/Cql3TupleTest.java`, helper `init` (:1263-1316). Types and table:

| Object | Definition in words |
|---|---|
| UDT `fullname` | firstname text, lastname text, hobbies frozen list of text |
| UDT `address` | street text, city text, zip int, time timestamp, empty_field text, listfield list of text, setfield set of text (both non-frozen only in the non-frozen mode), mapfield frozen map text to text, name frozen `fullname`, names frozen list of frozen `fullname` |
| Table columns | id text primary key, body, date, title, name text; `direc` (`address`); `udtcol_list` list of frozen `address`; `udtcol_set` set of frozen `address`; `tuplecolumn` tuple of int, text, float, map text to text, timestamp, text; `tuplecollection_list` and `tuplecollection_set` of frozen tuple of int, text, float; `tuplewithcollection` tuple of int, text, list of text; `nestedtuple` tuple of int, text, tuple of int; `tuplewithtuplecollection` tuple of int, text, list of tuple of list of int; `tuplewithtuplecollectionwithcollection` the same with text |

Other helpers: `initNonFrozenWithCasedFields` (:1318), `initSimpleWithNestedTuple` (:1337), `initWithSimpleKey` (:1362), `initWithCompoundKey` (:1381), `initUdtDynamicField` (:1401), `initWithNonTupleColumn` (:1423).

### C6.2 `T/functional/Cql3TupleTest.java` (1503 lines)

| Test class | Method | Scenario in one line |
|---|---|---|
| Cql3TupleTest | `testParentQueryCaching` (:93) | UDT `skill` with name/type; one row without UDT, one with; query `{!tuple}skill.name:masonry` returns 1; the second run of the same query reads the filter cache and does not put again |
| Cql3TupleTest | `testTupleExplicitlyUnsupportedFeatures` (:134) | sort on `direc.city` fails over HTTP and CQL; facet field on `direc.city` fails over HTTP and CQL; two facet queries with `{!tuple}` ranges on `direc.zip` work |
| Cql3TupleTest | `testNonFrozenUDTWithNULLValues` (:195) | non-frozen UDT with NULL fields; name only, body not read |
| Cql3TupleTest | `testNonFrozenTupleSubFieldProjection` (:213) | `SELECT name.lastname, name."firstName" ... solr_query` returns the sub-field values; aliases are rejected |
| Cql3TupleTest | `testMissingSchemaTupleField` (:261, DSP-9711) | core created with a manual schema that does not have the UDT column; two inserts (one with UDT); both rows are indexed (2 documents) |
| Cql3TupleTest | `testTupleCollectionSubFieldAsCopyFieldSource` (:285) | `set<frozen<job_skill>>` with copy field `skills.name` to multi-valued `skill_names`; two filter queries on `skill_names` (masonry, gardening) both match the same 1 row |
| Cql3TupleTest | `testTupleSubFieldAsCopyFieldSource` (:314, DSP-8471, DSP-9157; parameterized by schema file and frozen/non-frozen) | nested UDT `skill.detail.salary`; copy fields to `primary_skill` and `copied_salary`; queries on the copies return 1; an update with a new UDT value updates the copy |
| Cql3TupleTest | `testTupleSubFieldAsCopyFieldDestinationNotSupported` (:347) | schema with copy field into `skill.name`: core creation fails with "To avoid ambiguity, the copy field target skill.name should not have a corresponding Cassandra column" |
| Cql3TupleTest | `testTimeUUIDFieldDoesntFailOnCoreCreation` (:363, DSP-7008) | UDT with int and timeuuid: core creation works |
| Cql3TupleTest | `testCoreCreationWithSmallerIntFieldInTuple` (:376) | UDT with int, smallint, tinyint: core creation works |
| Cql3TupleTest | `testNoDuplicatesInRT` (:389, DSP-6268) | live indexing; the same row inserted twice with a UDT; `*:*` returns 1 |
| Cql3TupleTest | `testNonIndexedSubfieldsSchema` (:405) | manual schema with a non-indexed sub-field of a set of UDT; `{!tuple}direct_reports.firstname:*` returns 0 |
| Cql3TupleTest | `testNotIndexedInSolrSchema` (:426) | manual schema where the set-of-UDT column is not indexed; same query returns 0 |
| Cql3TupleTest | `testSolrSchemaIndexingInconsistencies` (:447) | parent not indexed but `direct_reports.lastname` indexed: core creation fails with "Tuple: [direct_reports] is not indexed neither has docValues but you are trying to index one of its subfields: [direct_reports.lastname]" |
| Cql3TupleTest | `testInsertAndQuery` (:463; frozen / non-frozen) | 102 rows, full schema of C6.1; runs `testCommonScenarios` (below) |
| Cql3TupleTest | `testInsertAndQueryWithLiveIndexing` (:476; frozen / non-frozen) | the same with the live indexing core option |
| Cql3TupleTest | `testDeleteByQueryDoesntIssueMultipleCQLStatements` (:489; frozen / non-frozen) | simple key; query `{!tuple}name.firstname:fn_0` returns 1; a delete by query `id:0` issues exactly one delete statement |
| Cql3TupleTest | `testDeleteByQueryWithSimpleKey` (:521; frozen / non-frozen) | deletes by query on parents; document count goes from 20 to 18 (children are deleted with parents) |
| Cql3TupleTest | `testDeleteByQueryWithCompoundKey` (:552; frozen / non-frozen) | the same with a compound key |
| Cql3TupleTest | `testDynamicUDTsAreNotSuppported` (:592) | UDT with a frozen map of text to frozen UDT inside a list of UDT: core creation fails with "Dynamic fields cannot be tuple/UDT on CQL3 tables, offending field: udtcol_list.mapfield*" |
| Cql3TupleTest | `testParentBlockJoinIsNotSupported` (:598) | `{!parent which=...}` over HTTP fails with a remote Solr exception |
| Cql3TupleTest | `testChildBlockJoinIsNotSupported` (:610) | `{!child of=...}` over HTTP fails |
| Cql3TupleTest | `shouldQueryTupleWithBlobCollectionOverHTTP` (:622; frozen / non-frozen) | UDT (int, list of blob); `*:*` returns 1 over HTTP |
| Cql3TupleTest | `shouldSinglePassQueryTupleWithBlobElement` (:642) | UDT (int, blob); single pass CQL query returns the blob bytes 0x1afb; over HTTP the stored JSON is a string with a=2 and b=base64 `Gvs=` |
| Cql3TupleTest | `shouldSinglePassQueryTupleWithSimpleDateElement` (:668) | UDT (int, date); single pass query returns 1 row |
| Cql3TupleTest | `testWithIntegerUniqueKey` (:691) | integer key; insert with UDT gives 2 documents (parent and child); an update of a non-UDT column keeps 2 documents; an insert of other columns on the same key keeps 2 documents (no duplicates) |
| Cql3TupleTest | `testAddingTupleDoesntCauseDuplicates` (:716, DSP-10177; frozen / non-frozen) | insert without UDT, then add a UDT, then change the UDT: `numFound` is 1 each time |

Scenarios called from `testCommonScenarios` (:743-761), each over HTTP and over CQL `solr_query`, on both UDT and tuple columns:

| Test class | Method | Scenario in one line |
|---|---|---|
| Cql3TupleTest | `testSelectJson` (:763) | `select json *` with `{!tuple}direc.city:bcn` and `tuplecolumn.field1:1` returns the expected rows |
| Cql3TupleTest | `testSubFieldSearch` (:780) | term queries on `direc.zip`, `direc.city`, `tuplecolumn.field1`; the returned JSON string holds the matching zip |
| Cql3TupleTest | `testEmptySubFieldSearch` (:821) | `{!tuple}_parent_:F AND -direc.empty_field:[* TO *]` and the same on `tuplecolumn.field6` return all rows; the empty field comes back as empty text |
| Cql3TupleTest | `testDateSubFieldSearch` (:853) | `direc.time:"1970-01-17T15:17:11.014Z"` and the tuple timestamp field |
| Cql3TupleTest | `testDynFieldSearch` (:884) | `direc.mapfieldkey2:dynVal2` on the dynamic map leaf |
| Cql3TupleTest | `testCollectionsInsideUDTSearch` (:919) | `direc.listfield:listval1`, `direc.setfield:setval1`, tuple with collection `tuplewithcollection.field3` |
| Cql3TupleTest | `testNestedUDTSearch` (:963) | `direc.name.firstname:Bilbo` (nested UDT, JSON has the nested object), `nestedtuple.field3.field1:6` |
| Cql3TupleTest | `testUDTCollectionInsideUDTSearch` (:1000) | `direc.names.firstname:*` and `:Bilbo` (list of UDT inside a UDT), `tuplewithtuplecollection.field3.field1:9` |
| Cql3TupleTest | `testCollectionsInsideNestedUDTCollectionsSearch` (:1052) | queries on collections inside the UDTs that are inside collections (`direc.names.hobbies:swim1` and the tuple counterpart); body read only by name |
| Cql3TupleTest | `testCollectionsOfUDTSSearch` (:1089) | `udtcol_list.street:*`, `udtcol_set.street:*`, `tuplecollection_list.field1:3`, `tuplecollection_set.field1:3` |
| Cql3TupleTest | `testBlockJoins` (:1150) | adds a row with `Sam`; OR across and inside clauses returns all rows; AND across two `{!tuple}` clauses returns 1 when both match the same row, 0 when they do not; also with the `v` parameter form |

### C6.3 Other tests of the search module that cover UDT/tuple

| Test class | Method | Scenario in one line |
|---|---|---|
| `T/unit/TupleFieldTest` (441 lines, unit) | `simpleTupleTest` (:86), `simpleUDTTest` (:104) | tuple (text, int) and UDT converted from bytes to JSON (field1 = text, field2 = "32") and back to the same bytes |
| `T/unit/TupleFieldTest` | `collectionsInTupleTest` (:146), `collectionsInUDTTest` (:168) | tuple/UDT with a set of int, a list of int and a map of text to int: JSON has list and object values, round trip to bytes |
| `T/unit/TupleFieldTest` | `nestedTupleTest` (:221), `nestedUDTTest` (:251) | tuple/UDT containing a tuple/UDT: nested JSON object, round trip |
| `T/unit/TupleFieldTest` | `tupleCollectionTest` (:323), `udtCollectionTest` (:354) | tuple/UDT whose third field is a list of tuples/UDTs: JSON list of objects, round trip |
| `T/unit/TupleFieldTest` | helpers `simpleTuple2JsonTest` 124, `simpleTuple2BBTest` 134, `collectionsInTuple2JsonTest` 192, `collectionsInTuple2BBTest` 203, `nestedTuple2JsonTest` 290, `nestedTuple2BBTest` 304, `tupleCollection2JsonTest` 391, `tupleCollection2BBTest` 403 | the assertions of the scenarios above |
| `T/core/schema/SchemaGeneratorTest` | `tupleTypeCorrectlyNamesFields` (:169) | tuple (text, int): `value2` TupleField and `value2.field1` StrField, `value2.field2` TrieIntField, all indexed, not multi-valued |
| `T/core/schema/SchemaGeneratorTest` | `tupleTypeWithTupleTypeField` (:185) | tuple in tuple: `value2.field2` TupleField, `value2.field2.field1`, `.field2` |
| `T/core/schema/SchemaGeneratorTest` | `userTypeCorrectlyNamesFields` (:207) | UDT: fields named by the UDT field names |
| `T/core/schema/SchemaGeneratorTest` | `userTypeWithUserTypeField` (:227) | UDT in UDT: `value2.secondfield.innerfirstfield` |
| `T/core/schema/AutoGenerationDocValuesTest` | `tupleTypeGetsDefaultDocValues` (:126) | int sub-fields get docValues by default, ascii sub-fields do not, the TupleField does not |
| `T/core/schema/AutoGenerationDocValuesTest` | `tupleTypeGetsRequestedDocValues` (:142), `tupleTypeSubFieldsGetsRequestedDocValues` (:161) | docValues requested on the tuple or on sub-fields |
| `T/core/schema/AutoGenerationDocValuesTest` | `deepTupleTypeGetsDefaultDocValues` (:180), `deepTupleTypeGetsRequestedDocValues` (:203), `deepTupleTypeSubFieldGetsRequestedDocValues` (:229) | the same on deep nesting |
| `T/core/schema/FieldMatchingToolsTest` | `columnExistsInMetadata_tupleColumnMatching` (:66) | `value2.field1`, `.field2`, `.field2.field1`, `.field2.field2` exist; `field0`, `field3`, `fieldn`, `blah`, `field1.field1` do not |
| `T/core/schema/FieldMatchingToolsTest` | `columnExistsInMetadata_udtColumnMatching` (:92) | UDT field names and nested names exist; `blah` and over-deep names do not |
| `T/core/ResourceUpdateTest` | `tupleTypeIsAddedCorrectly` (:774), `canDropTupleField` (:887), `canDropTupleChildField` (:909) | the same schema update scenarios as in AlterSearchIndexTest, at resource level |
| `T/cql/functional/AlterSearchIndexTest` | `tupleTypeIsAddedCorrectly` (:508) | `ALTER SEARCH INDEX SCHEMA ... ADD field value2` for a tuple column adds `value2`, `value2.field1` StrField, `value2.field2` TrieIntField |
| `T/cql/functional/AlterSearchIndexTest` | `canDropTupleField` (:563), `canDropTupleChildField` (:577) | `DROP field value2` removes the tuple and both children; `DROP field "value2.field1"` removes only that child |
| `T/cql/unit/CreateSearchIndexGrammarTest` | `withTupleColumnsAreAdded` (:77) | the grammar accepts dotted tuple names in COLUMNS (name only) |
| `T/cql/functional/SchemaChangedWarningsTest` | `addField` (:49) | warning text after adding a field and after RELOAD; not UDT-specific |
| `T/SchemaValidationTest` | `shouldFailValidationOnMissingCQL3Table` (:352) | manual schema with a tuple on a legacy Thrift table: "Indexes over Tuple/UDT columns are not supported with the legacy Thrift index" |
| `T/SchemaValidationTest` | `shouldValidateNestedTupleSchema` (:375) | valid nested tuple schema (`tupleFieldSchema.xml`) does not fail |
| `T/SchemaValidationTest` | `shouldFailValidationOnTupleSubtypeMismatch` (:393) | "Solr type 'ascii' and Cassandra type 'blob' do not match for field 'info.ascii_col'" |
| `T/SchemaValidationTest` | `shouldFailValidationOnStoredCopyFieldTarget` (:411) | copy field into `info.text_col` fails with "should not have a corresponding Cassandra column" (`schema-tuple-copy-field-target.xml`) |
| `T/SchemaValidationTest` | `shouldFailValidationOnTupleSubFieldNameMismatch` (:432) | a sub-field name in the schema that is not in the UDT fails (name and setup `setupTupleColumnSchemaMaybeBroken` :500) |
| `T/core/types/V1TypeMapperTest` | `testV1TypeMapperTupleType` (:350), `testV1TypeMapperReversedTupleType` (:362) | tuple bytes pass through the V1 mapper unchanged, also for a reversed tuple type |
| `T/core/types/V2TypeMapperTest` | `testV2TypeMapperFormatToSolrTypeTuple` (:79) | tuple value text is passed unchanged to Solr |
| `T/functional/AutoCoreTest` | `testTupleCollection` (:272) | `list<frozen<address>>` core is created with automatic resource generation; the check class `TestTupleFieldsPresent` returns false (meaning no problem found) |
| `T/functional/AutoCoreTest` | `testTupleColumn` (:288) | the same with a frozen UDT column |
| `T/functional/AutoCoreTest` | `testTuplePK` (:304) | UDT as clustering key: "Unsupported key type: TupleField" for "field: id2" |
| `T/functional/AutoCoreTest` | `testSupportedTypesViaHttp` (:557) and helpers (:846, :863, :880) | name only; the helpers create the three table shapes above |
| `T/functional/Cql3SolrSchemaTest` | `testSchemaWithTupleNotSupported` (:427), `testSchemaWithTupleCollectionNotSupported` (:440) | a UDT mapped to a `text` field fails with "Solr type 'text' and Cassandra type 'frozen<address>' do not match for field 'value'" (also for the collection) |
| `T/functional/Cql3SolrSchemaUnsupportedTypesTest` | tuple (:161), UDT auto (:174), UDT with `schema-simple-udt.xml` (:188), list of UDT with `schema-simple-udt-multivalued.xml` (:202), nested tuple/UDT/list (:216) | unsupported leaf types (duration, vector) inside each shape give the errors of C5.2 |
| `T/functional/Cql3SolrTTLTest` | `testNonFrozenTuplesSubFieldsTTL` (:243, nightly) | non-frozen UDT; `UPDATE ... USING TTL 5 SET name.lastname`; after expiry the old value `ln_0` is no longer found by `{!tuple}name.lastname:ln_0` |
| `T/functional/Cql3SolrTypeMappingTest` | `UDTField_col` mapping (:936, :1210) | a UDT column in the type-mapping matrix; name only |
| `T/functional/FrozenCollectionsTest` | `shouldIndexEmptyFrozenCollectionOfUserDefinedType` (:145) | empty frozen list/set of UDT: row is indexed and found by `id:*` and by `id IS NOT NULL` |
| `T/functional/FrozenCollectionsTest` | `shouldIndexFrozenCollectionOfUserDefinedType` (:169) | frozen list/set of UDT with two elements (foo/bar and John/Smith); `{!tuple}names.first:foo`, `names.last:bar`, `names.first:John`, `names.last:Smith` each return 1; `before:0 AND after:0` returns 1 |
| `T/functional/MultiRowDocumentTest` | `shouldNotAllowIndexedTupleField` (:123) | `schema-three-keys-with-tuple.xml`: error "Tuples cannot be indexed in schemas that allow multi-row documents." |
| `T/functional/NativeCQLSolrQueryTest` | `testUDTEQ` (:860) | `WHERE skill={name:'masonry',type:'bricks'}` returns 1 using the search index; partial UDT value returns 0; empty field value matches |
| `T/functional/NativeCQLSolrQueryTest` | `testUDTWithCollectionFails` (:885), `testUDTWithNestedTupleFails` (:899) | the same query is invalid when the UDT has a collection or a nested UDT |
| `T/functional/NativeCQLSolrQueryTest` | `testTupleEQ` (:914) | same for a tuple of two texts with `skill=('masonry','bricks')` |
| `T/functional/NativeCQLSolrQueryTest` | `testTupleWithCollectionFails` (:938), `testTupleWithNestedTupleFails` (:951) | invalid for a tuple with a collection or nested tuple |
| `T/functional/LowerCaseStrFieldTestBase` | `tupleTest` (:159) | on every node, `{!tuple}skill.name:name_2` returns 40 over HTTP and over `solr_query` with `paging` set to `driver` |
| `T/functional/SolrCsvWriterTest` | `tupleTest` (:154) | tuple of text and a tuple of two texts: with no field list the sub-fields come back with empty values; with `fl` the column comes as a JSON string |
| `T/functional/SolrCsvWriterTest` | `udtTest` (:199) | the same for a UDT; body read by name only |
| `T/functional/SinglePassDistributedQueryTest` | `testAllSupportedTypes` (:431) | one row with a UDT field among all supported types is returned by a single pass query |
| `T/ng/SolrTestRunner` | `initAllSupportedTypesCqlSchema` (:535) | helper schema that includes `UDTField_col frozen<fullname>` |
| `T/ ... DateRangeCodecTest` (`dse-search/src/test/java/com/datastax/driver/core/`), `DateRangeIntegrationTest` (`dse-search/src/test/java/org/apache/cassandra/db/marshal/`), `DateRangeSerializerTest` (`dse-search/src/test/java/org/apache/cassandra/serializers/`) | not read | listed by the first grep; the word tuple appears there only incidentally, not UDT search. Confidence LOW |

### C6.4 `T/cql/functional/CreateSearchIndexTest.java` (COLUMNS options with tuples and UDTs)

| Test class | Method | Scenario in one line |
|---|---|---|
| CreateSearchIndexTest | `docValuesForTupleFields` (:450) | `COLUMNS tuplevalues { docValues : true }` on a tuple of int, boolean, float: sub-fields 1 and 3 have docValues, sub-field 2 (boolean) and the tuple do not |
| CreateSearchIndexTest | `docValuesForTupleSubBoolField` (:461) | docValues requested on the boolean sub-field fails with "Field tuplevalues2.field2 of type class org.apache.solr.schema.BoolField is not compatible with docValues=true" |
| CreateSearchIndexTest | `docValuesForTupleSubFields` (:476) | docValues on `tuplevalues2.field1` only: the tuple has none, the sub-field has |
| CreateSearchIndexTest | `docValuesTypeDefaults` (:485), `docValuesAllRequested` (:540), `docValuesSpaceSavingProfile` (:595) | docValues options and the space saving profile across all column types including tuples; name only for the tuple parts |
| CreateSearchIndexTest | `nonIndexedFieldHasDocValues` (:974) | non-indexed field with docValues; name only |
| CreateSearchIndexTest | `includingTopLevelTupleFieldIncludesAllSubFields` (:985) | `COLUMNS id, tuplevalue` creates `tuplevalue`, `.field1`, `.field2` |
| CreateSearchIndexTest | `canIncludeIndividualTupleSubField` (:997) | `COLUMNS id, tuplevalue.field1` creates the tuple and `.field1` but not `.field2` |
| CreateSearchIndexTest | `excludingTopLevelTupleFieldExcludesAllSubFields` (:1009), `canExcludeIndividualTupleSubField` (:1021) | `excluded:true` on the tuple removes all; on one sub-field removes only that |
| CreateSearchIndexTest | `excludeAllFieldsExceptOneTupleSubField` (:1033), `excludeAllFieldsExceptTupleSubFieldsArbitraryDepth` (:1048) | `COLUMNS * { excluded : true }, tuplevalue.field2 { excluded : false }` and the deep variant |
| CreateSearchIndexTest | `indexedOffForAllFieldsExceptTupleField` (:1068), `...ArbitraryDepth` (:1082), `indexedOffForAllFieldsExceptTupleSubField` (:1100), `...ArbitraryDepth` (:1114), `excludedAndIndexedOffForAllFieldsExceptTupleSubFieldArbitraryDepth` (:1132) | `COLUMNS * { indexed : false }, tuplevalue { indexed : true }` and variants for sub-fields and depth |
| CreateSearchIndexTest | `settingStateOfTopLevelTupleFieldSetsStateOfAllSubFields` (:1150), `canControlStateOfTupleSubField` (:1162), `canControlStateOfMultipleLevelTupleSubField` (:1174) | an option on the parent applies to all children; an option on a sub-field applies to it |
| CreateSearchIndexTest | UDT counterparts (:1186, :1200, :1214, :1228, :1242, :1257, :1281, :1295, :1309) | the same scenarios with UDT columns |
| CreateSearchIndexTest | `docValuesNotAddedToSubFieldIfParentNotIndexed` (:1325) | UDT `test` (text, frozen tuple of int, int) with `udtvalue { indexed : false }`: all parts have `indexed=false` and the nested parts have no docValues |
| CreateSearchIndexTest | `invalidTupleSubFieldName` (:1344), `zeroIndexTupleSubFieldName` (:1360), `outOfRangeIndexTupleSubFieldName` (:1376), `nonIntegerIndexTupleSubFieldName` (:1392), `subFieldOnNonTupleField` (:1408), `invalidUDTSubFieldName` (:1424) | each fails with "Undefined name <x> in COLUMNS clause" (for example `tuplevalue.field1.field2` and `udtvalue.last`) |

### C6.5 DSE Graph tests (they generate `{!tuple}` queries from Gremlin predicates)

| Test class | Method | Scenario in one line |
|---|---|---|
| `G/dsedb/query/SearchPreparedStatementTest` | `nestedAccessWithComparisonPredicates` (:1019) | for UDT (`complexUdt.nested_udt.a`), tuple (`tuple.field2.field2.a`) and their list/set variants: Eq gives `x:23`, Neq gives `(x:* AND -x:23)`, Gt `{23 TO *}`, Gte `[23 TO *}`, Lt `{* TO 23}`, Lte `{* TO 23]`; all prefixed with `{!tuple}` |
| `G/dsedb/query/SearchPreparedStatementTest` | `nestedAccessWithINOUT` (:1104) | Within gives `x:(23 OR 45)`, Without gives `(x:* AND -x:(23 OR 45))` |
| `G/dsedb/query/SearchPreparedStatementTest` | `nestedAccessWithGeoInside` (:1181) | geo predicate errors for wrong value types and the query text `field:"IsWithin(BUFFER(POINT (3 7), 4.000000))"` |
| `G/dsedb/query/SearchPreparedStatementTest` | `nestedAccessWithTextPredicates` (:1238) | token `b:some_text`, phrase `b:"some_text"~3`, regex `b:/some_text/`, prefix `b:some_text*`, fuzzy `b:some_text~3`, suffix `b:*some_text`, contains `b:/.*some_text.*/`; negative predicates use the negated tuple query |
| `G/dsedb/query/SearchQueryAssert` | helpers `usesTupleQuery`, `usesNegativeTupleQuery` | assertion helper |
| `G/dsedb/schema/SearchIndexTest` | `testListAndSetSupportEqOnNestedElements` (:275) and tests at :255-400 | the schema can serve Eq, Contains and text predicates on nested UDT/tuple fields in lists and sets; collection leaves (list, set, map) inside UDTs support Eq and Contains as listed there |
| `G/engine/SearchIntegrationTest` | `nestedUdtAccess` (:639) | vertex with a UDT with nested UDT and tuple; index created from one property; `has(path, value)` finds the vertex for 9 nested paths |
| `G/engine/SearchIntegrationTest` | `nestedTupleAccess` (:667) | the same for a tuple with 7 paths |
| `G/engine/SearchIntegrationTest` | `nestedAccessWithAllSearchPredicates` (:694, nightly) | between, eq, neq, gt, gte, lt, lte, within, without and text predicates on UDT and tuple leaves |
| `G/engine/SearchIntegrationTest` | `nestedAccessWithAndOr` (:793) | AND and OR of a UDT leaf condition and normal property conditions |
| `G/engine/SearchIntegrationTest` | `nestedListAndSetAccess` (:1119) | list/set of tuples and UDTs: containing, endingWith, regex, eq, gte, lt, between on `field1`, `field2` and `a`; each condition matches the vertex that has such an element |

### C6.6 Schema and data files used by the tests (`test/conf/solr/`)

| File | Content in one line | Used by |
|---|---|---|
| `tupleFieldSchema.xml` | field `info` TupleField plus 19 leaf fields, one per supported CQL type (ascii, bigint, blob as BinaryField, boolean, decimal, double, float, frozen_col, inet, int, list_col, set_col, text as TextField, timestamp, timeuuid, tuple_col, uuid, varchar, varint) | `T/SchemaValidationTest` (:65) |
| `schema-simple-udt.xml` | `info` TupleField and `info.text_col` | `T/functional/Cql3SolrSchemaUnsupportedTypesTest` (:194), `T/SchemaValidationTest` (:67) |
| `schema-simple-udt-multivalued.xml` | the same with `multiValued=true` for a list of UDT | `T/functional/Cql3SolrSchemaUnsupportedTypesTest` (:208) |
| `schema-three-keys-with-tuple.xml` | multi-row-document schema with an indexed `name` TupleField | `T/functional/MultiRowDocumentTest` |
| `schema-tuple-copy-field-target.xml` | `info.text_col` as copy field destination of `value` | `T/SchemaValidationTest` (:66) |
| `schema-tuple-subfield-copy-field.xml` | `skill`, `skill.name`, `skill.type`, `skill.detail`, `skill.detail.salary`; copy fields from `skill.name` and `skill.detail.salary` | `T/functional/Cql3TupleTest` (:314) |
| `schema-tuple-subfield-copy-field-dest.xml` | copy field from `name` into `skill.name` | `T/functional/Cql3TupleTest` (:347) |
| `schema-collection-subfield-copy-field.xml` | multi-valued `skills` TupleField and copy field from `skills.name` to `skill_names` | `T/functional/Cql3TupleTest` (:285) |
| `schema-non-indexed-tuple-subfield-copy-field.xml` | same as the sub-field copy schema but all tuple fields `indexed=false` | `T/functional/Cql3TupleTest` (:314) |
| `nonIndexedTupleSchema.xml` | `direct_reports` multi-valued TupleField not indexed, `name` indexed | `T/functional/Cql3TupleTest` (:426) |
| `nonIndexedTupleSchemaInconsistencies.xml` | `direct_reports` not indexed but `direct_reports.lastname` indexed | `T/functional/Cql3TupleTest` (:447) |
| `nonIndexedTupleSubfieldsSchema.xml` | `direct_reports` indexed but `direct_reports.firstname` not indexed | `T/functional/Cql3TupleTest` (:405) |
| `DSP-1876-schema-cql3.xml` | type matrix schema with fieldType `udt` of class TupleField and field `UDTField_col` | `T/functional/Cql3SolrTypeMappingTest` (:936) |

Notes:
1. The line numbers of the methods were taken from the files with grep.
2. "name only" rows mean the body was not read for this report; the method name and the line are real.
3. Completeness: every file of the second file list appears in C6.2-C6.5; `G/dsedb/schema/SearchIndexTest` is summarized in one row and `T/functional/AutoCoreTest.testSupportedTypesViaHttp` is name only.

## C7 — Documentation and examples

### C7.1 User-facing documents, help texts, demo schemas

| Path | What it shows | Confidence |
|---|---|---|
| `resources/cassandra/pylib/cqlhelp/cqlCreateSearchIndex.py:37` | cqlsh help of `CREATE SEARCH INDEX`: the column list "can include tuple fields and subfields". CAUTION: this file is not tracked in tag 6.9.26. The ignore rule `.gitignore:22` covers `resources/cassandra/pylib/cqlhelp/cql*.py`, and commit ef240495830 (DSP-15957) says the CQL shell help is no longer part of the DSE repository and is integrated from published artifacts. The text was read from the untracked copy in the working tree (file date 17 Sep); the copy in the 6.8.65 tree does not exist. | MEDIUM |
| `resources/cassandra/pylib/cqlhelp/cqlCreateSearchIndex.py:39` | (same caution as above) the list may contain column names, `tuplefield`, or `tuplefield.subfield`; "When a subfield is selected for inclusion, parent fields are always included" | HIGH |
| `dse-core/src/main/antlr/org/apache/cassandra/cql3/DseSearchParser.g:116-125` | grammar comment of the `CREATE SEARCH INDEX` syntax (COLUMNS, PROFILES, CONFIG, OPTIONS); the column rule itself accepts dotted names at :320-327 | HIGH |
| `test/conf/solr/*.xml` (13 files with `TupleField`, table in C6.6) | the only sample Solr schemas that show how UDT and tuple fields are declared by hand: a `fieldType` with class `com.datastax.bdp.search.solr.core.types.TupleField`, a field of that type for the column, and one field per sub-field named `<column>.<sub>` | HIGH |

Searched with no result for UDT/tuple search content: `DSE_Search_consistency_guarantees.md` and `DSE69-vs-ApacheCassandra3-differences.md` at the root of the bdp working tree (grep for udt, tuple, user defined: no match; both files are untracked and not in tag 6.9.26 either); `resources/cassandra/CHANGES-DSE.txt` (UDT lines are about sstable headers and null handling in tuples at :33, :75, :84, :85, not about search); `resources/cassandra/pylib/cqlhelp/cqlAlterType.py`, `cqlCreateType.py`, `cqlDropType.py` (no search content); `demos/` (the folders are dsefs, http_receiver, portfolio_manager, solr_stress, spark-jobserver, spark-mllib, triggers, weather_sensors, wikipedia; grep for tuple and udt found only unrelated Python/Java library names); `dse-search/src/main/resources` (grep for tuple: no match). No user manual exists in this tree. The three commands of the header found no `.md`, `.txt`, `.xml` or `.cql` file with "search" in its path. Confidence MEDIUM that nothing else exists, since only these places were searched.

### C7.2 Example queries and statements found

Query strings are copied as they appear in the tests. `<t>` stands for a table name. The data model behind the `direc`, `udtcol_list` and `tuple*` examples is in C6.1.

| Query or statement | file:line |
|---|---|
| `{!tuple}skill.name:masonry` | `T/functional/Cql3TupleTest.java:115` |
| `{!tuple}direc.city:bcn` | `T/functional/Cql3TupleTest.java:796, 809` |
| `{!tuple}direc.zip:*` | `T/functional/Cql3TupleTest.java:747` |
| `{!tuple}direc.zip:[0 TO 5]` and `{!tuple}direc.zip:[5 TO *]` (as facet queries) | `T/functional/Cql3TupleTest.java:189-190` |
| `{!tuple}direc.zip:<n>` (a number from the data) | `T/functional/Cql3TupleTest.java:785, 790` |
| `{!tuple}tuplecolumn.field1:1` | `T/functional/Cql3TupleTest.java` (testSubFieldSearch, :780-819) |
| `{!tuple}direc.time:"1970-01-17T15:17:11.014Z"` | `T/functional/Cql3TupleTest.java:858, 872` |
| `{!tuple}direc.mapfieldkey2:dynVal2` | `T/functional/Cql3TupleTest.java` (testDynFieldSearch, :884-917) |
| `{!tuple}direc.listfield:listval1`, `{!tuple}direc.setfield:setval1` | `T/functional/Cql3TupleTest.java:924, 932` |
| `{!tuple}tuplewithcollection.field3:(text1 OR text3)` | `T/functional/Cql3TupleTest.java:1178` |
| `{!tuple}direc.name.firstname:Bilbo` | `T/functional/Cql3TupleTest.java:968, 988` |
| `{!tuple}nestedtuple.field3.field1:6` | `T/functional/Cql3TupleTest.java` (testNestedUDTSearch, :963-998) |
| `{!tuple}direc.names.firstname:*` and `{!tuple}direc.names.firstname:Bilbo` | `T/functional/Cql3TupleTest.java:1005, 1036` |
| `{!tuple}tuplewithtuplecollection.field3.field1:9` | `T/functional/Cql3TupleTest.java` (testUDTCollectionInsideUDTSearch, :1000-1050) |
| `{!tuple}direc.names.hobbies:swim1` | `T/functional/Cql3TupleTest.java:1057` |
| `{!tuple}udtcol_list.street:*` and `{!tuple}udtcol_set.street:*` | `T/functional/Cql3TupleTest.java:1096, 1124` |
| `{!tuple}tuplecollection_list.field1:3` and `{!tuple}tuplecollection_set.field1:3` | `T/functional/Cql3TupleTest.java` (testCollectionsOfUDTSSearch, :1089-1148) |
| `{!tuple}direc.name.firstname:(Bilbo OR Sam)` and `{!tuple}udtcol_list.name.firstname:(Bilbo OR Sam)` | `T/functional/Cql3TupleTest.java:1172, 1175` |
| `({!tuple}direc.name.firstname:Bilbo OR {!tuple}direc.name.firstname:Sam)` | `T/functional/Cql3TupleTest.java:1194, 1204` |
| `({!tuple}direc.name.firstname:Sam AND {!tuple}udtcol_list.name.firstname:Sam)` returns 1 row; with `Bilbo` in the second clause returns 0 | `T/functional/Cql3TupleTest.java:1215, 1238` |
| `({!tuple}tuplewithcollection.field3:text3 AND {!tuple}tuplecolumn.field2:text)` returns 1 row; with `text3` in the second clause returns 0 | `T/functional/Cql3TupleTest.java` (testBlockJoins, :1150-1262) |
| `{!tuple v='direc.name.firstname:Bilbo OR direc.name.firstname:Sam'}` (the test writes it with a leading plus sign) | `T/functional/Cql3TupleTest.java:59, 1210` |
| `+{!tuple v='direc.name.firstname:Sam'} +{!tuple v='udtcol_list.name.firstname:Sam'}` | `T/functional/Cql3TupleTest.java:1225-1250` |
| `{!tuple}_parent_:F AND -direc.empty_field:[* TO *]` and `{!tuple}_parent_:F AND -tuplecolumn.field6:[* TO *]` | `T/functional/Cql3TupleTest.java:827, 833` |
| `{!tuple}name.firstname:fn_0` | `T/functional/Cql3TupleTest.java` (testDeleteByQueryDoesntIssueMultipleCQLStatements, :489-519) |
| `{!tuple}name.lastname:ln_0` | `T/functional/Cql3SolrTTLTest.java:243-270` |
| `{!tuple}names.first:foo`, `{!tuple}names.last:bar`, `{!tuple}names.first:John`, `{!tuple}names.last:Smith` | `T/functional/FrozenCollectionsTest.java:184-193` |
| `{!tuple}skill.name:name_2` | `T/functional/LowerCaseStrFieldTestBase.java:164, 168` |
| `{!tuple}direct_reports.firstname:*` | `T/functional/Cql3TupleTest.java:405-445` |
| CQL: `SELECT * FROM <t> WHERE solr_query='{!tuple}direc.city:bcn'` | `T/functional/Cql3TupleTest.java:768, 809` |
| CQL: `SELECT * FROM <t> WHERE solr_query='{"q":"{!tuple}direc.city:bcn","sort":"direc.city asc"}'` (fails) | `T/functional/Cql3TupleTest.java:157` |
| CQL: `SELECT id FROM <t> WHERE solr_query='{"q":"id:*","facet":{"field":"direc.city"}}'` (fails) | `T/functional/Cql3TupleTest.java:176-180` |
| CQL: `SELECT * FROM <t> WHERE solr_query='{"q":"{!tuple}skill.name:name_2","paging":"driver"}'` | `T/functional/LowerCaseStrFieldTestBase.java:168` |
| CQL: `SELECT json * FROM <t> WHERE solr_query='{!tuple}direc.city:bcn'` | `T/functional/Cql3TupleTest.java:763-779` |
| CQL: `SELECT * FROM <t> WHERE solr_query='{"q": "*:*", "distrib.singlePass": true}'` | `T/functional/Cql3TupleTest.java:642-690` |
| CQL native search: `SELECT * FROM <t> WHERE skill={name:'masonry',type:'bricks'}` | `T/functional/NativeCQLSolrQueryTest.java:860-883` |
| CQL native search: `SELECT * FROM <t> WHERE skill=('masonry','bricks')` | `T/functional/NativeCQLSolrQueryTest.java:914-936` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS id, tuplevalue` | `T/cql/functional/CreateSearchIndexTest.java:985` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS id, tuplevalue.field1` | `T/cql/functional/CreateSearchIndexTest.java:1001` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS id, udtvalue.first` | `T/cql/functional/CreateSearchIndexTest.java:1206` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS * { excluded : true }, tuplevalue.field2 { excluded : false }` | `T/cql/functional/CreateSearchIndexTest.java:1037` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS * { indexed : false }, tuplevalue { indexed : true }` | `T/cql/functional/CreateSearchIndexTest.java:1072` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS * { indexed : false }, tuplevalue.field2.field1 { indexed : true }` | `T/cql/functional/CreateSearchIndexTest.java:1118` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS * { excluded : true, indexed : false }, tuplevalue.field2.field1 { indexed : true }` | `T/cql/functional/CreateSearchIndexTest.java:1136` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS tuplevalues { docValues : true }` | `T/cql/functional/CreateSearchIndexTest.java:450-458` |
| `CREATE SEARCH INDEX ON <t> WITH COLUMNS id, value, udtvalue { indexed : false }` | `T/cql/functional/CreateSearchIndexTest.java:1325-1340` |
| `ALTER SEARCH INDEX SCHEMA ON <t> ADD field value2` (tuple column) | `T/cql/functional/AlterSearchIndexTest.java:508-520` |
| `ALTER SEARCH INDEX SCHEMA ON <t> DROP field value2` and `... DROP field "value2.field1"` | `T/cql/functional/AlterSearchIndexTest.java:563-590` |
| Generated by DSE Graph (queries after the `{!tuple}` prefix): `complexUdt.nested_udt.a:23`, `tuple.field2.field2.a:{23 TO *}`, `(tuple.field2.field2.a:* AND -tuple.field2.field2.a:23)`, `tuple.field2.field2.a:(23 OR 45)`, `tuple.field2.field2.b:"some_text"~3`, `tuple.field2.field2.b:/some_text/`, `tuple.field2.field2.b:some_text*` | `G/dsedb/query/SearchPreparedStatementTest.java:1019-1330` (G/ as in C6) |

Notes:
1. The `{!tuple v=...}` example in the test is written with doubled quotes because it goes through a format string; the query that reaches Solr has single quotes around the value.
2. Examples without a number after the file name were located by method and range, not by exact line.

## C8 — 6.8.65 differences

Tree: `$HOME/dev/bdp-6.8.65`, tag `6.8.65`, commit 4a7b9ebba46. Method: every file named in C1 and every test file of the second file list was compared with the 6.9.26 file of the same path (file by file difference). Paths below are the same in both trees. Confidence HIGH for the file comparison.

### C8.0 Files that are identical in both versions

`S/core/types/TupleField.java`, `S/search/TupleQParserPlugin.java`, `S/CassandraIndexSchema.java`, `S/Cql3CassandraRowReader.java`, `S/Cql3CassandraRowWriter.java`, `S/Cql3Utils.java`, `S/ThriftSolrSecondaryIndex.java`, `S/core/CassandraSolrConfig.java`, `S/core/schema/FieldMatchingTools.java`, `S/core/schema/FieldSpecification.java`, `S/core/schema/SchemaBuilder.java`, `S/core/schema/SchemaGenerationOptions.java`, `S/core/schema/SchemaGenerator.java`, `S/core/types/CassandraSolrTypeMapper.java`, `S/cql/SinglePassRowResponseHandler.java`, `S/dht/ShardRouter.java`, `S/handler/update/CassandraAddUpdateCommand.java`, `S/fcwarmer/WarmupQueryExecutor.java`, `S/SolrRequestGuardrail.java`, `S/DSESearchProperties.java`, `S/FieldCacheUtil.java`, `S/DSEFieldCacheImpl.java`, `dse-core/src/main/java/com/datastax/bdp/util/SchemaTool.java`, `dse-core/src/main/antlr/org/apache/cassandra/cql3/DseSearchParser.g`, `dse-search/src/main/java/com/datastax/bdp/config/DseSearchConfig.java`, `dse-search/src/main/java/com/datastax/bdp/cassandra/cql3/statements/SolrSchemaChangedWarnings.java`, `dse-graph-server/.../dsedb/query/SearchPreparedStatement.java`, `dse-graph-server/.../dsedb/schema/SearchIndex.java`. All 234 files of `test/conf/solr/` are identical too.

### C8.1 Per section

| Section | Difference | 6.8.65 file:line (vs 6.9.26) | Confidence |
|---|---|---|---|
| C1 (class map) | no difference: the same classes exist with the same roles | files above | HIGH |
| C2 (schema) | no difference in the generation, naming, flags and validation messages (all those files are identical). One difference in the list of unsupported types: 6.8.65 lists only Duration; 6.9.26 also lists Vector | `S/core/types/V2TypeMapper.java:104` (6.8.65, the list has one entry); 6.9.26 has the second entry at `S/core/types/V2TypeMapper.java:106` | HIGH |
| C3 (indexing) | no difference in the document model, the block join, nulls, non-frozen handling, deletes (`Cql3SolrSecondaryIndex.java` differs only in `supportsOperator`, see C4; `AbstractSolrSecondaryIndex.java` differs only in imports of `Memtable`, `Striped`, `Semaphore`, `ConcurrentMap`, `CassandraMetricsRegistry`, which are not used for the UDT path, and in the name of the method that returns the post-index filter: `postIndexQueryFilter` at :765 in 6.8.65, `getPostIndexQueryFilter` at :760 in 6.9.26) | `S/AbstractSolrSecondaryIndex.java:24-136, 765` | HIGH for "no difference" in the UDT paths; MEDIUM that the 9 differing lines hide nothing else, since the full difference was read |
| C4 (queries) | the `{!tuple}` parser, the parents-only filter, sort/facet restrictions are identical. Differences outside UDT semantics: (1) in 6.9.26 `supportsOperator` first rejects the operators ANN, BOUNDED_ANN, ANALYZER_MATCHES, NOT_IN, NOT_CONTAINS, NOT_CONTAINS_KEY, NOT_LIKE and its four variants with "Operator <x> is not supported. Offending column: <y>"; 6.8.65 has no such block, because those operators do not exist there (`S/Cql3SolrSecondaryIndex.java:136` in 6.8.65 is the first type check of the method, :134 is its signature). (2) 6.9.26 rejects OFFSET in `solr_query` statements with "Solr queries do not allow offsets, but OFFSET <x> was provided."; 6.8.65 has no such check (`S/cql/SolrSelectStatement.java:120` in 6.8.65 is the column mapping loop that follows in both versions). (3) ORDER BY handling uses a newer API in 6.9.26 and adds "ANN is not supported by Solr"; the sort clause is built as `<column> <DIRECTION>` from the enum name in 6.9.26 and as `<column> desc` or `asc` in 6.8.65 (`S/cql/NativeCQLSolrSelectStatement.java:499-502` in 6.8.65; :500-508 in 6.9.26). (4) The expression kind `MAP_EQUALITY` of 6.8.65 is named `MAP_COMPARISON` in 6.9.26 and the row filter is built through a builder (`S/cql/NativeCQLSolrSelectStatement.java:143-144, 168-178`); the WHERE relations are read through `whereClause.root().relations()` in 6.9.26 (`S/cql/NativeCQLSolrSelectStatement.java:263-264, 354` and `dse-search/src/main/java/com/datastax/bdp/cassandra/cql3/SolrQueryOperationFactory.java` differs by the same API changes). None changes how UDT or tuple columns are searched | `S/Cql3SolrSecondaryIndex.java:136`; `S/cql/SolrSelectStatement.java:120`; `S/cql/NativeCQLSolrSelectStatement.java:143-178, 263, 354, 451-472, 499-502` | HIGH |
| C5 (schema changes, limits) | no difference in `ALTER SEARCH INDEX SCHEMA`, the warnings text, options and defaults (`DseSearchConfig.java`, `DSESearchProperties.java`, `SolrSchemaChangedWarnings.java` identical). The only difference is the Vector type of C2. No ALTER TYPE handling in 6.8.65 either: grep for `ALTER TYPE` and `onAlterUserType` in `dse-search/src/main` of 6.8.65 is empty, and `S/core/CoreCleanupListener.java` and `S/core/CoreEncryptionListener.java` are identical to 6.9.26 (only `onDropTable` :20; `onCreateTable` :16, `onAlterTable` :23, `onDropTable` :30) | `S/core/types/V2TypeMapper.java:104` | MEDIUM |
| C6 (tests) | all test files of the list are identical except: `T/cql/functional/AlterSearchIndexTest.java` (20 lines: the test `cannotDropFieldTypeInUse` is written with a different assertion style and the expected message accepts the field `id` or `value`; not a tuple test); `T/functional/Cql3SolrSchemaUnsupportedTypesTest.java` (30 lines: 6.9.26 adds the vector type to the parameter list of unsupported types, expects a list of messages instead of one, and adds a condition that skips a test unless the type is duration); `T/functional/Cql3SolrTypeMappingTest.java` (8 lines: 6.9.26 adds "VectorType" to the list of unsupported types, plus whitespace). `Cql3TupleTest.java` and `TupleFieldTest.java` are identical, so every scenario of C6.2 exists in 6.8.65 | `T/cql/functional/AlterSearchIndexTest.java:651-661`; `T/functional/Cql3SolrSchemaUnsupportedTypesTest.java:45-50, 66-214, 221-239`; `T/functional/Cql3SolrTypeMappingTest.java:149` | HIGH |
| C7 (docs, examples) | the grammar file and all test schemas are identical. The cqlsh help file `resources/cassandra/pylib/cqlhelp/cqlCreateSearchIndex.py` does not exist in the 6.8.65 tree (and is not tracked in 6.9.26, see C7.1): no difference can be stated. All example queries of C7.2 come from files that are identical in both trees except the three test files above, which contain none of them | `resources/cassandra/pylib/cqlhelp/` (6.8.65: only `__init__.py` and `terminalhelp.py`) | MEDIUM |

Summary: for UDT and tuple search, 6.8.65 and 6.9.26 behave the same. The only differences that touch this feature are the Vector type being unsupported in 6.9.26 and the operators and OFFSET rejected in 6.9.26 (C4).
