# W2 — SAI Nested Data: staged implementation plan

## 0. Design thesis and end-state architecture

**Semantics target (OpenSearch parity):**

| OpenSearch | This plan |
|---|---|
| `object` field, dotted path `a.b` | Stage N1: SAI index on UDT field path (`address.city`) |
| `object` inside arrays (flattened, cross-element match) | Stage N2: path index into `collection<frozen<udt>>`, ANY-element semantics per single predicate |
| `nested` type + `nested` query (block join, same-element match) | Stage N3: nested predicate groups (`CONTAINS ELEMENT (...)`), per-element candidate intersection via element-ordinal postings |
| `inner_hits` | out of scope (noted as follow-up) |

**Key architectural insight:** in SAI the index is only a *candidate generator*; correctness is always guaranteed
by post-filtering the real merged row (`FilterTree` on replicas, `RowFilter.Expression.isSatisfiedBy` at
coordinator/RFP). Therefore per-element (block-join) semantics can be made *correct* purely with (i) a nested
`RowFilter` expression evaluated against the real collection value and (ii) row-level AND intersection of per-path
indexes — a strict superset of per-element matches. Element-ordinal postings (the block-join analog) are then a
*precision/performance* layer, never a correctness dependency. This lets us ship OpenSearch-equivalent semantics at
N3a and add the ordinal index format at N3b — while the on-disk format for path indexes is defined with ordinals
from the first new version so no second rewrite is needed.

**Ordinal identity (the Cassandra-specific problem OpenSearch doesn't have):** OpenSearch docs are immutable;
Cassandra rows are merged from cells across sstables/memtables. Define `elementOrdinal` per indexed element as a
stable function of the element's identity, not its position:
- non-frozen `list<frozen<udt>>` / `set<frozen<udt>>` / `map<K, frozen<udt>>`: 32-bit Murmur hash of the
  `CellPath` bytes (list timeuuid / set value / map key). One element == one frozen cell, so two path indexes built
  over the same sstable/memtable always agree on the ordinal; an element can never be "split" across sstables.
- frozen outer collection: element position in the serialized value (deterministic, whole value is one cell).

Cross-sstable disagreement (element written in sstable A, row also in sstable B) can never produce false negatives
at per-element intersection within one sstable, because both sub-terms of one element come from the same frozen
cell in the same sstable; cross-sstable staleness only produces false positives, which post-filtering removes.
Hash collisions also only produce false positives. Capture this argument in `index/sai/README.md`.

---

## Stage N1 — Path indexing into UDT columns (object semantics)

### N1.1 DDL syntax and target representation

```sql
CREATE CUSTOM INDEX city_idx ON tab(address.city) USING 'StorageAttachedIndex';
CREATE CUSTOM INDEX ON tab(address.geo.lat) ...;          -- UDT-in-UDT (frozen inner)
```

1. **Grammar** — `src/antlr/Parser.g`, rule `indexIdent` (~line 900): extend the first alternative to
   `c=cident ('.' f=fident { path.add(f); })*` producing `IndexTarget.Raw.simpleIndexOn(c, path)`. `fident` already
   exists (~line 1502); precedent for `cident '.' fident` is `udtFieldCondition` in column conditions (~line 1785).
   No keyword additions needed. Also allow the suffix on `K_VALUES/K_KEYS/K_ENTRIES(...)` forms (used in N2).
2. **`cql3/statements/schema/IndexTarget.java`** — add `public final List<FieldIdentifier> path` (empty = today's
   behavior); `asCqlString()` renders `values(people).city` / `address.city`; `Raw.prepare(TableMetadata)` resolves
   the path against the column type (walk `UserType.fieldPosition`, unwrap frozen collections/UDTs), keeping the
   existing SIMPLE→VALUES auto-correction for collections.
3. **Target string encoding (schema metadata)** — the `"target"` entry of `IndexMetadata.options` stores the CQL
   form, e.g. `address.city`, `values(people).city`, with each segment quoted per existing rules.
   **`src/java/org/apache/cassandra/index/TargetParser.java`** must be extended, backward-compatibly: keep the
   current whole-string column lookup *first* (column names may legally contain dots when quoted), then attempt
   longest-prefix column match + quote-aware `.`-split of the remainder into field path. Return type changes from
   `Pair<ColumnMetadata, IndexTarget.Type>` to a small `ParsedTarget {column, type, path}`; adapt the ~6 call
   sites; legacy 2i / other index kinds reject non-empty paths with `ConfigurationException`.
4. **`CreateIndexStatement.java`** (`validateIndexTarget` ~line 307):
   - allow paths only for `IndexMetadata.Kind.CUSTOM` with SAI class;
   - relax `CREATE_ON_NON_FROZEN_UDT` (~line 354) when a field path is present and kind is SAI;
   - validate: every non-terminal segment is a UDT (frozen or the non-frozen root), terminal type ∈
     `StorageAttachedIndex.SUPPORTED_TYPES` (implemented: vector terminals are rejected outright at DDL — no flag);
   - reject `duration` inside indexed UDT (existing rule ~line 324), reject counters, reject paths through
     non-frozen inner collections (N1);
   - duplicate-index detection already compares `options["target"]` — two different paths on the same column are
     distinct, same path twice is a duplicate; add a test.
   - default index name generation (`generateIndexName` ~line 358) should incorporate the path
     (`tab_address_city_idx`).

### N1.2 Query syntax and restrictions

```sql
SELECT ... WHERE address.city = 'Paris';
SELECT ... WHERE address.geo.lat >= 48.0;
SELECT ... WHERE address.city : 'paris';      -- ANALYZER_MATCHES
```

1. **Grammar** — `relation` rule (~line 1819): add alternative `name=cident ('.' fident)+ type=relationType t=term`
   (plus `containsOperator`/`K_LIKE`/`:` variants as needed). Unambiguous for LL: no other `relation` alternative
   has `'.'` after `cident`. Produces `SingleColumnRelation(entity, path, op, value)`.
2. **`cql3/SingleColumnRelation.java`** — add `List<FieldIdentifier> path` alongside the existing `mapKey` pattern
   (map-entry restriction `col[key] = v` is the exact precedent to copy). `newEQRestriction`/`newSliceRestriction`
   etc. produce a new **`SingleColumnRestriction.UdtFieldRestriction`** whose receiver spec is the terminal field
   type. `Selectable.WithFieldSelection`/`FieldSelector` (`cql3/selection/`) are *not* directly reusable
   (selection-side), but reuse their field-resolution logic (`UserType.fieldPosition`) via a small shared helper.
3. **`RowFilter`** — `src/java/org/apache/cassandra/db/filter/RowFilter.java`: new `Expression` subtype
   **`FieldPathExpression`** (new `Kind` value — landed as `FIELD_PATH(101)`, in the fork's 100+ range; the enum at ~line 1000 is designed for
   additive values) carrying `column + short[] fieldPositions (path) + operator + value`. Its `isSatisfiedBy(...)`:
   - frozen UDT column: `row.getCell(column)`, then `UserType.split(...)` walk;
   - non-frozen UDT column: `row.getComplexColumnData(column)`, cell at `UserType.cellPathForField(field)`
     (`db/marshal/UserType.java` line 183) for the first hop, `split` for deeper frozen hops.
   Serializer (~line 1213): serialize kind + path; **gate on messaging version** — in mixed clusters where a peer
   doesn't understand the kind, `StatementRestrictions` must reject the query (same pattern as the existing
   disjunction-serialization assertion at ~line 940).
4. **`StatementRestrictions`** — treat `UdtFieldRestriction` as index-requiring: supported iff some index returns
   true from `Index.supportsExpression(RowFilter.Expression)`; otherwise require `ALLOW FILTERING` (evaluation then
   happens purely via `FieldPathExpression.isSatisfiedBy`). `Index.java` already has the expression-granular
   overload (default method, line ~477) — SAI overrides it.

### N1.3 SAI plumbing

1. **`StorageAttachedIndex.java`**:
   - accept path targets in `validateOptions`/creation (type checks at ~349-385 run against the *path-resolved*
     validator, not the column type);
   - override `supportsExpression(RowFilter.Expression)` to require kind/path equality with this index's target
     (keep `(column, operator)` overload for legacy expressions); `dependsOn(column)` stays base-column (drop
     column ⇒ drop path indexes, correct);
   - `SecondaryIndexManager.getBestIndexFor` then routes each `FieldPathExpression` to the right per-path index
     with no further changes (`QueryController.getBestIndexFor`, line 828, uses the same API).
2. **`IndexContext.java`** — the pivotal class. Add `@Nullable IndexPath path` (resolved field positions + terminal
   `AbstractType`). `validator` becomes the terminal type (this automatically fixes analyzers, memtable trie
   encoding, BKD vs trie selection via `TypeUtil.isLiteral`, `supports(Operator)`).
   - `getValueOf` (line 784): for `REGULAR/STATIC` with path — frozen: `cell.buffer()` → `split` walk; non-frozen
     UDT: `row.getComplexColumnData(column)` → cell at field path → deeper `split`.
   - `index()` (291), `update()` (421), `validateMaxTermSizeForRow` (321): route path-UDT through the single-value
     branch (a UDT path yields ≤1 value in N1).
   - All write paths funnel through `getValueOf`/`getValuesOf` — memtable (`IndexContext.index`), flush
     (`disk/v1/MemtableIndexWriter`), compaction/initial build (`disk/v1/SSTableIndexWriter.addRow` lines 123-135)
     — no other write-path changes needed for N1. Verify with a targeted trace test.
   - `analyzeGroup` in `plan/Operation.java` (line 68) keys expressions by `ColumnMetadata`
     (`ListMultimap<ColumnMetadata, Expression>`); with two path indexes on one column this wrongly merges groups —
     change the key to a `(ColumnMetadata, path)` record (touches `plan/FilterTree.java` which iterates the same
     multimap, lines 84-120).
3. **Partial updates / overwrites** — non-frozen UDT field cells behave like regular column overwrites: each
   sstable indexes the cells it contains; stale/absent values are corrected by post-filtering on the merged row.
   No new machinery; add tests for "field updated in later sstable", TTL'd field cell, field deletion
   (`Operation.FieldDeletion` grammar line 615).

### N1.4 Analyzer support on UDT text paths

Because `IndexContext.validator` is the terminal type, `AbstractAnalyzer.fromOptions` works unchanged. Fix the
guard at `analyzer/AbstractAnalyzer.java` ~line 209 ("frozen collection" rejection) to consult the path-resolved
type: a `text` field inside a frozen UDT **is analyzable**. Enable `:` (ANALYZER_MATCHES), `EQ`-with-analyzer, and
BM25 (BM25 for single-valued UDT paths is safe — `IndexContext.supports` line ~738 currently requires
`!isCollection()`; make that check path-aware). Tests modeled on
`test/unit/org/apache/cassandra/index/sai/cql/LuceneAnalyzerTest.java`.

---

## Stage N2 — Paths inside collections of UDTs (object-style, ANY-element)

### N2.1 DDL

```sql
CREATE CUSTOM INDEX ON tab(people.city) ...;            -- sugar; people is list<frozen<person>>
CREATE CUSTOM INDEX ON tab(values(people).city) ...;    -- canonical stored form
CREATE CUSTOM INDEX ON tab(values(attrs).score) ...;    -- map<text, frozen<stats>>
```

Grammar: the `('.' fident)*` suffix from N1 applied to the `values/keys/entries` alternatives of `indexIdent`
(keys-with-path only valid if the key type is a frozen UDT; `entries(...)` + path is rejected).
`IndexTarget.Raw.prepare` applies the SIMPLE→VALUES correction before path resolution. Works for non-frozen
`list/set/map<..., frozen<udt>>` and frozen outer collections.

### N2.2 Query syntax

ANY-element semantics:

```sql
SELECT ... WHERE people[*].city = 'Paris';
SELECT ... WHERE people[*].age >= 30;        -- range over elements, ANY semantics
```

Grammar: extend the existing map-entry alternative at `relation` (~line 1836):
`name=cident '[' '*' ']' ('.' fident)+ type=relationType t=term`. `'*'` is not a valid `term` start so a syntactic
predicate on `'[' '*'` disambiguates from `name '[' key=term ']'`. Desugars to the same `RowFilter` form as N1 but
with **quantifier = ANY**: reuse `FieldPathExpression` with a `collection` flag (multi-valued evaluation like
today's CONTAINS: `isSatisfiedBy` iterates elements — frozen: deserialize list/set/map; non-frozen:
`ComplexColumnData` cells — and applies op per element).

### N2.3 SAI plumbing

- `IndexContext.getValuesOf` (line 815): when `path != null` and column is a collection, wrap
  `TypeUtil.collectionIterator(...)` with a per-element field extractor (element buffer → `UserType.split` → path
  terminal). `index()/update()/validateMaxTermSizeForRow` take the multi-value branch (`isNonFrozenCollection()`
  checks become "is multi-valued target", true also for frozen outer collections with path — unlike today's
  FULL-blob behavior).
- `plan/Expression.java`: the ANY-element predicate behaves exactly like CONTAINS does today (multi-expression
  handling in `Operation.analyzeGroup` — add the new expression form to the `isMultiExpression = true` set). Range
  operators over multi-valued targets: mark as multi-expression, each sstable match is a candidate, post-filter
  validates — same model as existing collection RANGE support.
- **Write the new on-disk version (see N3b) already carrying ordinals for these indexes**, even though N2 queries
  don't use them — "format designed for the end state"; makes N3b a pure read/query-side feature.

---

## Stage N3 — Full nested semantics (same-element match)

### N3.0 Design options for per-element index intersection

- **(a) Element-ordinal postings — CHOSEN.** Extend postings for path-into-collection indexes to interleaved
  `(rowId, ordinal)` pairs (rowId non-decreasing, duplicates allowed, ordinal ascending within a row). Precedent
  already in-tree: `disk/v1/postings/PostingsWriter.java` interleaves `[delta][freq]` pairs when
  `writeFrequencies` (lines 288-305), gated by version (`Version.BM25_EARLIEST`); `PostingList` already exposes
  `frequency()` — add `ordinal()` the same way. Blast radius contained: `PostingsWriter/PostingsReader`,
  `PostingList`, memtable structure, one new query-side intersection component, one `Version` letter. Cost:
  postings grow for multi-element rows; skip tables keyed on max rowId still work.
- **(b) Synthetic sub-row IDs (Lucene-block analog) — REJECTED.** Would expand the rowId space so `PrimaryKeyMap`
  (TOKEN_VALUES/PRIMARY_KEY_TRIE/PRIMARY_KEY_BLOCKS), `SegmentMetadata`, every `KeyRangeIterator`, the ANN path and
  the cost planner all need parent/child awareness; and because Cassandra rows mutate across sstables there is no
  stable "block" — the property that makes Lucene blocks cheap (immutability) is absent.
- **(c) Ordinal-in-term encoding — REJECTED.** Breaks range queries and term dictionaries, and same-element
  intersection across two *different* per-path indexes would require enumerating unbounded ordinals per term. Only
  viable for exact-match single-index tricks (essentially OpenSearch `flat_object`'s `_valueAndPath`, which is
  explicitly not nested semantics).

### N3.1 (Stage N3a) Syntax + semantics, correctness via post-filter

```sql
SELECT ... WHERE people CONTAINS ELEMENT (city = 'Paris' AND zip = '75001');
SELECT ... WHERE people CONTAINS ELEMENT (city = 'Paris' AND age >= 30 AND age < 40);
```

- **Grammar**: in `relation`, `name=cident K_CONTAINS K_ELEMENT '(' nestedPredicate (K_AND nestedPredicate)* ')'`
  where `nestedPredicate := fident relationType term` (fields relative to the element; sub-paths
  `fident('.' fident)*` allowed for UDT-in-UDT). New unreserved keyword `K_ELEMENT` disambiguates immediately after
  `CONTAINS` from `CONTAINS <term>` (note `CONTAINS ('a','b')` tuple literal is legal today — the `ELEMENT` keyword
  avoids that ambiguity entirely). OR inside the group deferred.
- **Restrictions**: new `SingleColumnRestriction.NestedElementRestriction` holding the sub-predicate list;
  `addToRowFilter` emits one **`RowFilter.NestedExpression`** (new `Kind` — landed as `NESTED(102)`): base column +
  `List<(fieldPath, Operator, ByteBuffer)>`. `isSatisfiedBy` iterates real elements of the merged row (frozen blob
  or `ComplexColumnData` cells, tombstone/liveness-aware — reuse N2 iteration) and returns true iff **one element
  satisfies all sub-predicates**. This single evaluation point gives correctness at replica post-filter
  (`plan/FilterTree.localSatisfiedBy` — add a branch that delegates nested expressions straight to
  `NestedExpression.isSatisfiedBy`) and at coordinator/replica-filtering-protection. Serializer version-gated as in
  N1.
- **Index execution (N3a)**: `plan/Operation.Node.buildExpression` (line 299) expands a `NestedExpression` into a
  new `NestedNode`: index-side it contributes the **row-level AND** of its sub-predicates (each routed via
  `QueryController.getContext` to its per-path index; sub-paths without an index simply don't contribute — the
  intersection of the remaining ones is still a superset); filter-side it contributes the per-element `FilterTree`
  node. Requirement to use the syntax at all: at least one sub-path indexed, else `ALLOW FILTERING`. Cost model:
  reuse AND-intersection estimates in `plan/Plan.java` initially, with a selectivity discount constant for the
  nested correction.

### N3.2 (Stage N3b) Element-ordinal postings and per-element intersection

**On-disk (shared new version letter `GA`, `V9OnDiskFormat`; `Version.NESTED_EARLIEST = GA`; `Version.LATEST`
flips only when default-enabled):**
- `SegmentMetadata`/per-index metadata records `hasOrdinals` for path-into-collection indexes.
- `PostingsWriter`: third interleave mode `[delta][ordinal]` (or `[delta][freq][ordinal]` for analyzed text paths
  so BM25 keeps working); allow repeated rowIds (relax the strictly-ascending assertion to non-decreasing when
  ordinals present). `PostingsReader`/`disk/PostingList.java` expose `ordinal()`.
- Same treatment in the BKD path (`disk/v1/kdtree` postings) for numeric sub-fields — the largest format task; ship
  trie (literal) first, numerics second (numerics can meanwhile stay at row-level intersection within a group —
  still correct).
- No new `IndexComponentType` strictly required (ordinals live inside `POSTING_LISTS`/`KD_TREE_POSTING_LISTS`); if
  separation proves cleaner for the KD-tree case, add `ORDINAL_LISTS` — decide during implementation.
- **Memtable**: `memory/TrieMemoryIndex.java` stores `InMemoryTrie<PrimaryKeys>` (line 88); for ordinal-bearing
  contexts store `PrimaryKeysWithOrdinals` (per-key small int-set) [as landed: `TrieMemoryIndex` records ordinals only so that FLUSH produces ordinal-bearing postings; the memtable QUERY path stays row-level by design, with the nested post-filter correcting — see STATUS.md]; `IndexContext.index/update` pass the ordinal
  computed from the `CellPath` hash. `MemtableIndexWriter` flush propagates ordinals into segment postings.
- **Backward compat**: pre-`GA` sstable indexes lack ordinals → `NestedNode` degrades to row-level intersection for
  those sstables (correct, just wider candidates). No rebuild required; `nodetool rebuild_index` upgrades.
  `IndexFeatureSet` advertises ordinal support per view.

**Query side:**
- New `NestedIntersectionIterator` (in `index/sai/iterators/`): per sstable-index-set, obtain each sub-predicate's
  `PostingList` (with ordinals) *within the same sstable segment*, k-way intersect on `(rowId, ordinal)`, emit
  rowIds, map via `PrimaryKeyMap` to a per-sstable `KeyRangeIterator`; memtable analog over
  `PrimaryKeysWithOrdinals` [superseded — see the flush-only note above]; union across memtables/sstables (`KeyRangeUnionIterator` / `KeyRangeConcatIterator`).
  Plumb through `QueryController` (new `buildNestedIterator(NestedExpression)`) and `QueryViewBuilder` (joint view:
  for each sstable, the set of involved per-path indexes; any sstable missing one index or ordinals falls back to
  row-level intersection for that sstable only).
- `plan/Plan.java`: new leaf node type for nested-intersection with its own selectivity estimate (product of
  sub-selectivities × average element count correction).

**Updates/tombstones:** ordinals are `CellPath`-hash based, so overwriting element `k` in a newer sstable creates a
new posting with the *same* ordinal there; the stale old-sstable posting can only create false-positive candidates,
removed by `NestedExpression.isSatisfiedBy` against the merged row (which sees the tombstone/newer cell).
Collection range tombstones (`UPDATE ... SET people = [...]`) likewise. Document + test explicitly.

---

## Cross-cutting

- **Schema/metadata**: everything rides in `IndexMetadata.options["target"]` — no new schema tables.
  `DESCRIBE INDEX` round-trip via `IndexTarget.asCqlString` (check `SchemaCQLHelper`). **`AlterTypeStatement.java`**:
  field *rename* (and type alter) must scan all indexes whose target path references the renamed field and reject
  first (simplest); today only column-level checks exist (~line 165-194).
- **Guardrails** (`db/guardrails/Guardrails.java`): `sai_index_path_depth` (default 2-3),
  `sai_indexed_paths_per_column`, `sai_nested_predicates_per_group` — analogous to OpenSearch
  `index.mapping.nested_fields.limit`.
- **Virtual tables** (`index/sai/virtual/ColumnIndexesSystemView.java`, `IndexesSystemView.java`): add
  `target_path` column; `SegmentsSystemView` gains `has_ordinals`.
- **Mixed clusters**: new `RowFilter.Expression` kinds refused for serialization to peers below the new messaging
  version (clean error at coordinator); DDL for path indexes refused until cluster min-version supports it.
- **Docs**: update `src/java/org/apache/cassandra/index/sai/README.md` with the ordinal-identity correctness
  argument and syntax reference.

## Testing strategy

Model on `test/unit/org/apache/cassandra/index/sai/cql/CollectionIndexingTest.java` and `MapEntriesIndexTest.java`:
- `UdtPathIndexTest` (N1): frozen/non-frozen UDT, nested frozen UDT, partial field updates across flushes, field
  deletion, TTL, static columns, all supported terminal types, analyzers (`LuceneAnalyzerTest` analog), BM25 on
  path, ALLOW FILTERING path (no index), duplicate-index rejection, DESCRIBE round-trip, ALTER TYPE rename
  rejection.
- `CollectionUdtPathIndexTest` (N2): list/set/map × frozen/non-frozen outer, `[*]` EQ/range, element overwrites,
  collection replacement, compaction correctness (flush/compact loops).
- `NestedElementQueryTest` (N3a) semantics-first, fully independent of format: same-element true/false matrices,
  cross-element rejection ("Paris" in e1, "75001" in e2 ⇒ no match), tombstoned elements, multi-sstable rows; then
  N3b re-runs the same suite with ordinal intersection enabled + `PostingsWriter/Reader` round-trip unit tests
  (`test/unit/.../sai/disk/v1/postings/`) + mixed-version format tests + a randomized model-checking test comparing
  index results against brute-force `ALLOW FILTERING`.
- Distributed/upgrade: `test/distributed` mixed-version messaging rejection; harry/fuzz coverage for the collection
  cases.

## Decomposition into parallel agent tasks (git-worktree friendly)

| # | Task | Depends on |
|---|---|---|
| T1 | `IndexTarget` + grammar `indexIdent` + `TargetParser` path support + `CreateIndexStatement` validation (N1.1, N2.1 DDL) | — |
| T2 | `RowFilter.FieldPathExpression` + serializer + version gating | — |
| T3 | Relation grammar + `SingleColumnRelation`/restrictions (N1.2, N2.2) | T2 |
| T4 | `IndexContext` path extraction (`getValueOf/getValuesOf`, index/update/validate) + `StorageAttachedIndex.supportsExpression` + `(column,path)` keying in `Operation`/`FilterTree` | T1, T2 |
| T5 | Analyzer-on-path enablement + BM25 path support | T4 |
| T6 | N1/N2 CQL test suites | T3, T4 |
| T7 | `RowFilter.NestedExpression` + `CONTAINS ELEMENT` grammar/restrictions + `FilterTree` delegation (N3a) | T2, T3 |
| T8 | N3a index execution (`NestedNode`, row-level AND expansion, Plan cost stub) + N3a tests | T4, T7 |
| T9 | On-disk ordinal postings write/read (trie first), memtable ordinals, flush plumbing | T4 (parallel to T7/T8) |
| T10 | `NestedIntersectionIterator` + `QueryController`/`QueryViewBuilder` joint views + fallback logic (N3b) | T8, T9 |
| T11 | KD-tree ordinal postings (numeric sub-fields per-element) | T9 |
| T12 | Cross-cutting: guardrails, virtual tables, `AlterTypeStatement` guard, DESCRIBE, docs | T1 (mostly independent) |

T1/T2 unblock everything and should land first; T7+T8 (full semantics, filter-backed) can ship to users before
T9-T11 (performance) complete.

## Risks / open questions

- ANTLR3 lookahead conflicts for `[*]` and `CONTAINS ELEMENT` — mitigations chosen (keyword after CONTAINS;
  syntactic predicate for `['*'`), verify early in T1/T3 since `Cql.g` regeneration is all-or-nothing.
- `analyzeGroup` re-keying touches core query planning shared by all SAI queries — needs broad regression runs
  (existing `sai/cql` suite is the safety net).
- Postings size growth for high-cardinality collections — bounded by guardrails; frequencies precedent suggests
  acceptable overhead.
- Vector-in-UDT (ANN on path) intentionally deferred behind a flag; ORDER BY BM25 within nested groups
  (per-element scoring) explicitly out of scope, documented.
