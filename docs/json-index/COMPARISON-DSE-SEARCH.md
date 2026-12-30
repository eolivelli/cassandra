<!--
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# JsonIndex and DSE Search

A goal of the JSON index is to answer **every query pattern of DSE Search**, on a JSON column and in its own query
syntax, and to do it faster and with fewer resources than DSE Search and SAI. `solr_query` and its Lucene query syntax
are **out of scope**. This page lists every query capability of DSE Search 6.9, where each one stands in the design, and
what is still to be designed. Two things are not covered: joins between tables, and the languages whose analysis needs
more than the common analysis module of Lucene.

The DSE Search column shows one example: a value of `q`, a key of the JSON form of `solr_query`, a predicate of CQL, or
a class of the index schema. `c` is a column, `t` an analyzed text, `n` a number, `d` a timestamp, `g` a spatial value.
The JSON index column gives the form of a `filter`, unless it says otherwise. The numbers in parentheses are
sections of the design.

| Status | Meaning |
| :--- | :--- |
| done | in the code of this branch, reached by a query with `expr`. It is released with phases 1 and 2 |
| designed, phase N | in the design, not in the code. Phase N of [section 16](10-PROJECT.md); phases 1 and 2 are the first release |
| to be designed | the design has nothing for it, or refuses it; the row says what is needed |
| out of scope | decided: not covered |
| different on purpose | the need is met in another way, which the row describes |
| not applicable | there is nothing to answer; the row says why |
| not reachable through CQL in DSE | in the last table only |

## Values and ranges

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Equality on an integer | `n:42` | `{"n": 42}`. Types do not mix: the string `"42"` is another value, not an error ([5.3](03-CQL.md)) | done |
| Equality on a `float` or a `double` | `n:1.5` | `{"n": 1.5}`; numbers are `long` or `double` ([4.4](02-DOCUMENT-MODEL.md)) | done |
| Range on numbers | `n:[1 TO 10}` | `{"n": {"$gte": 1, "$lt": 10}}`, on the value at the path; for the elements of an array see "Collections" ([5.3](03-CQL.md)) | done |
| `decimal` and `varint` | `n:586`; ranges compare text | numeric equality and ranges, as `long` or `double`: two decimals that differ beyond the precision of a `double` are equal ([4.4](02-DOCUMENT-MODEL.md)) | different on purpose |
| Boolean | `b:true` | `{"b": true}`. Only the JSON booleans are booleans. Ranges too, false before true ([5.3](03-CQL.md)) | done |
| Equality on a `uuid` or a `timeuuid` | `u:550e8400-…` | `{"u": {"$uuid": "550e8400-…"}}` or the plain string ([4.3](02-DOCUMENT-MODEL.md)) | done |
| Range on a `uuid` | `u:[a TO b]`, the order of the text | ranges on the string, in the same order ([5.3](03-CQL.md)) | done |
| Range and order of a `timeuuid` by its date | `tu:[2024-01-01T00:00:00Z TO NOW]` | today the order is that of the text. Needed: the order of a time-based uuid by its date | to be designed |
| `timestamp`: equality and ranges | `d:[2024-01-01T00:00:00Z TO *]` | `{"d": {"$gte": {"$date": 1704067200000}}}`: milliseconds, not ISO text ([5.2](03-CQL.md)) | done |
| Date math | `d:[NOW/DAY-7DAYS TO NOW]` | needed: date math in a range bound, with one "now" for the whole query | to be designed |
| Time zone of the rounding | `"TZ": "Europe/Rome"` | needed: a time zone for date math and for calendar buckets | to be designed |
| `date`, a day | `dd:[2024-05-01 TO 2024-05-31]` | a string `yyyy-MM-dd`, whose order is that of the days, or a `$date` ([5.3](03-CQL.md)) | done |
| Date ranges as values, partial dates | `dr:2017-02`, `{!field f=dr op=Within}…` | a partial date asked of a `$date` is a range. Needed: an interval as a value, with intersects, contains and within | to be designed |
| `time` | `tm:[08:00 TO 12:00]` | a string in a fixed format such as `"08:00:00"`, or a number ([5.3](03-CQL.md)) | done |
| `inet` | `ip:127.0.0.1` | the string of the address; a range follows the text, as in DSE Search. A prefix is a pattern, under "Text" ([5.3](03-CQL.md)) | done |
| Enumerated text | `EnumField` | needed: an order given by a list of values, for ranges and sorts | to be designed |
| A value exists | `n:[* TO *]`, `c:*`, `c IS NOT NULL` | `{"n": {"$exists": true, "$ne": null}}`; `$exists` alone also accepts `null`. An empty array exists ([5.3](03-CQL.md)) | done |
| A value is absent | `-c:[* TO *]` | `{"$or": [{"c": {"$exists": false}}, {"c": null}]}`; `$exists: false` alone for a missing path ([5.3](03-CQL.md)) | done |
| Any of several values | `n:(1 OR 2)`, `{!terms f=c}a,b` | `{"n": {"$in": [1, 2]}}`, at most `max_in_values`: 100, up to 1,000 ([5.2](03-CQL.md)) | done |

## Boolean logic and filters

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| AND, OR, NOT, groups | `a:1 AND (b:2 OR c:3) NOT d:4` | `$and`, `$or`, `$not`. The nesting is explicit, so no precedence can surprise ([5.2](03-CQL.md)) | done |
| Default operator | `a:1 b:2`, an OR | nothing to choose: several conditions in one object are an AND, an OR is written ([5.2](03-CQL.md)) | not applicable |
| Optional conditions, which only raise the rank | `+a:1 c:3` | required and prohibited conditions are the filter. Needed: optional conditions that rank rows and exclude none | to be designed |
| Negation | `-a:1` | `$ne`, `$nin`, `$not`, at any depth, also as the only condition. See the table on semantics for nulls ([5.2](03-CQL.md), [5.3](03-CQL.md)) | done |
| Several filters without effect on a score | `"fq": ["a:1", "b:2"]` | every condition of `filter`; none gives a score ([5.2](03-CQL.md)) | done |
| Hints on cache and order of filters | `{!cache=false cost=100}…`, `filter(b:2)` | no effect on the rows: the index chooses the order of the conditions by their cost in each segment ([5.3](03-CQL.md)) | not applicable |
| A query of another kind as one clause | `a:1 AND _query_:"{!terms f=b}x,y"` | every operator is a condition as any other, inside `$and`, `$or` and `$not` ([5.2](03-CQL.md)) | done |
| Number of clauses | 1,024, `maxBooleanClauses` | limits of its own: 64 operators, up to 100; 256 filter objects, up to 1,000; the values of a list count apart ([5.2](03-CQL.md)) | different on purpose |
| Default field | `paris` | every condition names its path ([5.2](03-CQL.md)) | not applicable |
| Choice of the parser, local parameters | `{!lucene q.op=AND df=t v=…}` | syntax of `solr_query` only: there is one grammar ([5.2](03-CQL.md)) | not applicable |
| Syntax that tolerates the errors of end users | `{!simple qf=t}a + b` | syntax only: `$match` takes any text as words, so no text of a user is a syntax error ([5.5](03-CQL.md)) | not applicable |
| Choice of a query from a literal | `{!switch case.a=…}a` | a tool for the configuration of a server: the application writes the query it wants | not applicable |
| One condition on every column | a copy field, `all:paris` | an analyzer on a list of paths, `*` included for one segment; `$match` on the whole list ([5.5](03-CQL.md)) | designed, phase 3 |

## Collections, maps, tuples and user-defined types

A collection is a JSON array, a map or a user-defined type is an object. An array of objects has the paths
`addr.0.city`, never `addr.city` ([section 4.3](02-DOCUMENT-MODEL.md)).

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| A collection contains a value | `tags:red`, `tags CONTAINS 'red'` | `{"tags": "red"}` ([5.3](03-CQL.md)) | done |
| A range on the elements of a collection | `nums:[1 TO 5]` | `{"nums": {"$elemMatch": {"$gte": 1, "$lte": 5}}}`, on one same element; an `$and` of two `$elemMatch` for two elements. A range alone looks at the value of the path, not at elements ([5.8](03-CQL.md)) | designed, phase 2 |
| Contains all of several values | `tags:red AND tags:blue` | `{"tags": {"$all": ["red", "blue"]}}` ([5.3](03-CQL.md)) | done |
| Does not contain a value | `-tags:red` | `{"tags": {"$ne": "red"}}`, `$nin`; rows without `tags` match ([5.3](03-CQL.md)) | done |
| A map entry | `dyna_city:Rome`, `m['m_a'] = 'x'` | `{"m.city": "Rome"}`; the key needs no prefix ([5.3](03-CQL.md)) | done |
| A range on a map key | `dyna_age:[18 TO *]` | `{"m.age": {"$gte": 18}}`; the other operators too, as on any path ([5.3](03-CQL.md)) | done |
| Sort on a map key | `"sort": "dyna_age asc"` | a sort on the path `m.age`, declared as a sort path; 64 of them at most in a table ([5.1](03-CQL.md), [10.4](06-READ-PATH.md)) | designed, phase 4 |
| A map has a key | `dyna_city:*`, `m CONTAINS KEY 'm_a'` | `{"m.city": {"$exists": true}}` ([5.3](03-CQL.md)) | done |
| A map has a value, under any key | only through a copy field from `dyna_*`; `CONTAINS` is refused on a map | `{"m": {"$hasValue": v}}`, one level deep: from the index on a path declared in `value_paths`, as the copy field is declared; on any other path the matcher reads the rows that have the map ([5.1](03-CQL.md), [5.3](03-CQL.md)) | designed, phase 1 |
| A field of a user-defined type or tuple, nested ones included | `{!tuple}user.name.first:Ann` | `{"user.name.first": "Ann"}`; a position of an array: `{"tup.0": 5}` ([5.3](03-CQL.md)) | done |
| Several fields of the same element | `{!tuple v='addr.city:Rome AND addr.zip:1'}` | `{"addr": {"$elemMatch": {"city": "Rome", "zip": 1}}}`, on any array, nested ones included ([5.8](03-CQL.md)) | designed, phase 2 |
| Fields of different elements | `+{!tuple v='addr.city:Rome'} +{!tuple v='addr.city:Paris'}` | an `$and` with one `$elemMatch` for each condition. `addr.city` alone looks inside no array ([5.8](03-CQL.md)) | designed, phase 2 |
| Negation on elements that are objects | `-{!tuple v='addr.city:Rome'}` | no element matches: `$not` around the `$elemMatch`. One element does not match: `{"addr": {"$elemMatch": {"city": {"$exists": true, "$ne": "Rome"}}}}` ([5.8](03-CQL.md)) | designed, phase 2 |
| A field of a nested object is missing | `-{!tuple}_parent_:false AND user.name.first:[* TO *]` | `{"user.name.first": {"$exists": false}}` ([5.3](03-CQL.md)) | done |
| A field is missing in the elements of a collection | the same, on a collection | in every element: `{"$not": {"addr": {"$elemMatch": {"zip": {"$exists": true}}}}}`, which also matches rows without the array, without elements or with a value that is no array; in one of them: `{"addr": {"$elemMatch": {"zip": {"$exists": false}}}}` ([5.8](03-CQL.md)) | designed, phase 2 |
| Equality with a whole user-defined type | `addr = {city: 'Rome', zip: 1}` | `{"addr": {"city": "Rome", "zip": 1}}`: every member, in the order of the document ([5.3](03-CQL.md)) | done |

## Text

A "word" is a term that the analyzer wrote: under a stemming analyzer `running` is the word `run`, and a pattern or a
fuzzy match on `running` does not find it. For patterns use `standard`, or a chain without a stemmer
([section 5.7](03-CQL.md)).

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Equality on exact text | `c:Paris`, `c:"New York"`, `{!term f=c}a b:c` | `{"c": "New York"}`: whole string, byte for byte ([5.3](03-CQL.md)) | done |
| Range on exact text | `c:[a TO b}` | `{"c": {"$gte": "a", "$lt": "b"}}`, by UTF-8 bytes; both bounds always hold ([5.3](03-CQL.md)) | done |
| Range on the words of an analyzed text | `t:[a TO b}` | needed: a range on one word of an analyzed text | to be designed |
| Every row | `*:*` | `{}`: every row with a valid document; a row whose document is null is not one ([5.2](03-CQL.md)) | done |
| Escaping | `c:a\:b`, `\u00e9` | a value is a JSON string, with nothing else to escape; `*`, `?` and `\` only in a pattern ([5.6](03-CQL.md)) | not applicable |
| A word of an analyzed text | `t:paris` | `{"t": {"$match": "paris"}}`, on a path with an analyzer ([5.5](03-CQL.md)) | designed, phase 3 |
| Several words without quotes | `t:(new york)`, an OR | `$match` analyzes the whole text and asks for every word; "any of the words" is an `$or`. Phase 3 ([5.5](03-CQL.md)) | different on purpose |
| Phrase: adjacent words | `t:"quick fox"`, `{!field f=t}quick fox` | `{"t": {"$phrase": "quick fox"}}` ([5.7](03-CQL.md)) | designed, phase 3 |
| Proximity: words within a distance | `t:"quick fox"~3` | `{"t": {"$phrase": {"query": "quick fox", "slop": 3}}}`, a `slop` of at most 50; closer words get no score ([5.7](03-CQL.md)) | designed, phase 3 |
| Patterns, alternatives or fuzzy words inside a phrase | `{!complexphrase df=t}"jo* smith"` | not in this version ([5.7](03-CQL.md)). Needed: patterns and alternatives as the words of a phrase; the positions are there | to be designed |
| Ordered and unordered distance, nested | `{!surround df=t}3w(foo, bar)`, `{!xmlparser}…` with spans | `ordered` is reserved in `$phrase` ([5.7](03-CQL.md)). Needed: words in a given order within a distance, and such conditions nested | to be designed |
| Prefix of the whole value | `c:Par*`, `ip:10.1.*`, `c LIKE 'Par%'` | `{"c": {"$wildcard": "Par*"}}`, on every path ([5.6](03-CQL.md)) | designed, phase 1 |
| Wildcards inside | `c:P?ri*s` | `{"c": {"$wildcard": "P?ri*s"}}`; `?` is exactly one character ([5.6](03-CQL.md)) | designed, phase 1 |
| Suffix and "contains" | `c:*ris`, `c LIKE '%ari%'` | `{"c": {"$wildcard": "*ari*"}}`. It can read every distinct string of the path, at most `max_pattern_terms` per shard and request; cheap with a wildcard index, phase 3 ([5.6](03-CQL.md)) | designed, phase 1 |
| A pattern on the partition key | `pk:Par*` on a text key | an error: `_id` takes equality and ranges ([5.4](03-CQL.md)). Needed: a pattern on a text key | to be designed |
| Prefix or wildcard on a word | `t:qui*`, `t LIKE '%uic%'` | `{"t": {"$word": {"$wildcard": "qui*"}}}`, on a path with an analyzer ([5.7](03-CQL.md)) | designed, phase 3 |
| Fuzzy match | `c:roam~1` | `{"c": {"$word": {"$fuzzy": {"value": "roam", "fuzziness": 1}}}}`; `$fuzzy` alone for the whole string, on any path. `c:roam~` is `"fuzziness": 2`. Every term within the distance counts, and rows come in token order, not the nearest first ([5.7](03-CQL.md)) | designed, phase 2; `$word` 3 |
| Regular expression | `c:/[mb]oat/` | `{"c": {"$regexp": "[mb]oat"}}`, on the whole string, on any path; inside `$word`, on a word. Lucene's syntax without `&`, `~` and named automata; `\d` and `\w` are classes here, letters in DSE Search; an expression that is too large is refused ([5.7](03-CQL.md)) | designed, phase 2; `$word` 3 |
| Equality that ignores case | `LowerCaseStrField` | `$match` on a path whose analyzer is the `keyword` tokenizer with a `lowercase` filter ([5.5](03-CQL.md)) | designed, phase 3 |
| Wildcards that ignore case | a pattern on a `LowerCaseStrField` | through an analyzer: `{"c": {"$word": {"$wildcard": "*ris*"}}}` on a path with the `keyword` tokenizer and a `lowercase` filter, whose one word is the whole string, up to 8,192 bytes. `$wildcard` has no option for it ([5.7](03-CQL.md)) | designed, phase 3 |
| Sort and facets that ignore case | the same type | needed: a sort key and a bucket made from the normalized string | to be designed |
| Tokenizers | `<tokenizer class="solr.StandardTokenizerFactory"/>` | `index_analyzer` with a `tokenizer`: standard, whitespace and keyword; letter, e-mail and URL and n-grams when `allowed_tokenizers` has them. Not pattern, path hierarchy, classic, Wikipedia and Thai ([5.5](03-CQL.md)) | built |
| Normalization of characters | `LowerCase`, `ASCIIFolding`, `HTMLStrip`, `Mapping`, … | `filters` and `charFilters` of the analyzer, those that `allowed_token_filters` and `allowed_char_filters` have; not `htmlStrip`, `mapping` and `patternReplace` ([5.5](03-CQL.md)) | built |
| Stop words | `StopFilter`, `CommonGrams` | a filter of the analyzer, its words as an argument; a query of stop words only matches nothing ([5.5](03-CQL.md)) | built |
| Synonyms of one word | `SynonymFilter` | refused in the first version ([5.5](03-CQL.md)). Needed: a bound on the list | to be designed |
| Synonyms of several words, at query time | `SynonymFilter`, in quotes | an error in the first version ([5.7](03-CQL.md)). Needed: a graph of words in a query | to be designed |
| Stemming | `Porter`, `KStem`, `Snowball`, light stemmers | a built-in language analyzer such as `english`, or a filter ([5.5](03-CQL.md)) | built |
| N-grams and shingles, autocomplete | `EdgeNGram`, `Shingle`, `CJKBigram` | the same filters, with a `query_analyzer` of its own ([5.5](03-CQL.md)). That of a shingle index must give the shingles without the single words, else a single word is enough for a match ([5.7](03-CQL.md)) | designed, phase 3 |
| Splitting of compound words | `WordDelimiter`, `DictionaryCompoundWord`, `PatternCaptureGroup` | the same filters; `$match` asks for every position, not for any ([5.5](03-CQL.md)) | designed, phase 3 |
| Analysis that needs another Lucene module | ICU, Japanese, Chinese, `Stempel`, `Morfologik`, phonetic | the analyzers of Lucene's common analysis module are the supported set ([5.5](03-CQL.md)) | out of scope |
| Analysis that needs a dictionary file | `Hunspell`, hyphenation | analysis that depends on the dictionary of a language is not covered: an analyzer takes its data as arguments, not from files | out of scope |
| Another analyzer for the query | `<analyzer type="query">` | `query_analyzer` ([5.5](03-CQL.md)) | designed, phase 3 |
| Exact and analyzed search on one column | `copyField`, `c_exact:X` | every path is indexed as it is, with or without an analyzer ([5.3](03-CQL.md), [5.5](03-CQL.md)) | designed, phase 3 |
| One column with several analyzers | several `copyField` | two analyzers on one path are refused ([5.5](03-CQL.md)). Needed: a path with several analyzers, and a way to name one | to be designed |
| Order of a language | `ICUCollationField` | order is by UTF-8 bytes. A collation needs ICU, and the analyzers of Lucene's common analysis module are the supported set | out of scope |

## Sort, paging and count

A sort needs a declared sort path; paths are declared in phase 3 and sorted on in phase 4.

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Sort on several columns, with directions | `"sort": "a asc, b desc"`, `ORDER BY` | `"sort": {"a": 1, "b": -1}`, on declared paths; ties by token, then key ([10.4](06-READ-PATH.md)) | designed, phase 4 |
| Sort on text | `"sort": "c asc"` | by UTF-8 bytes, on the first 256 bytes (`sort_key_bytes`) ([10.4](06-READ-PATH.md)) | designed, phase 4 |
| Place of missing values | `sortMissingLast` in the schema | fixed: a missing path, then `null`, before every value; after them when descending ([10.4](06-READ-PATH.md)). Needed: missing values first or last in a sort | to be designed |
| Sort by relevance | `"sort": "score desc"` | `"sort": {"t": "words"}`, alone in the sort ([14.1](07-SEARCH.md)) | designed, phase 6 |
| Relevance beside another sort key, or ascending | `"sort": "score desc, d desc"` | needed: a score as one key among several | to be designed |
| Sort by a function of the row | `"sort": "sum(a,b) desc"` | needed: a computed sort key | to be designed |
| Sort by the score of a subquery | `"sort": "{!query v='c:x'} desc"` | needed: rows that match a condition first | to be designed |
| Random order | `"sort": "random_123 asc"` | needed: an order by a seed, stable for the same seed | to be designed |
| Order of `decimal` and `varint` | textual, so wrong | the order of the numbers. Phase 4 ([4.4](02-DOCUMENT-MODEL.md), [10.4](06-READ-PATH.md)) | different on purpose |
| `LIMIT` | `LIMIT 100` | `LIMIT`; without it every row, by pages. In a sort it is required, at most `search_max_limit`, 10,000 ([5.2](03-CQL.md)) | done |
| Offset | `"start": 20` | `skip` in a sort; `LIMIT` and `skip` together at most `search_max_limit` ([10.4](06-READ-PATH.md)) | designed, phase 4 |
| Paging without a sort | `"paging": "driver"` | the paging of the driver, in token order ([10.3](06-READ-PATH.md)) | done |
| Paging of a sort | the same, with a `sort` | a sorted statement returns one page; the next one starts at `after`, the sort values and the key of the last row. Phase 4 ([10.4](06-READ-PATH.md)) | different on purpose |
| Count | `SELECT count(*)` | `SELECT count(*)`, checked on the rows, up to `count_max_rows`, 1,000 ([5.2](03-CQL.md)) | done |
| Count of any number of rows | the same | `SELECT json_index_count(doc)`, from the index, approximate ([11](06-READ-PATH.md)) | done |
| Total number of matches beside the rows | `DSESearch.numFound` in the payload | a second statement with `json_index_count`. Needed: the total of the matches in the answer to a page | to be designed |
| Stop at enough rows | `"terminateEarly": true` | always so for an unsorted filter: it stops when the page or the `LIMIT` is full ([10.3](06-READ-PATH.md)) | done |
| Time limit of a query | `"timeAllowed": 500` | the timeout of the statement. A limit never gives a partial result: the query goes on or fails ([3.2](01-ARCHITECTURE.md)) | different on purpose |
| Any column in the result, `SELECT JSON` | `SELECT JSON a, b` | any projection ([5.2](03-CQL.md)) | done |

## Facets and aggregations

`json_index_aggs` returns one row with a JSON text. A field must be a declared sort path ([section
11](06-READ-PATH.md)).

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Field facet | `"facet": {"field": ["a", "b"]}` | one `terms` aggregation per field; a document counts once per bucket. A map key is a path ([11](06-READ-PATH.md)) | designed, phase 5 |
| Facet on the words of an analyzed text | the same, on a `TextField` | needed: the words of an analyzed path as buckets | to be designed |
| Number of values | `"limit": 20` | `size` of `terms`, default 10, up to `aggregation_max_buckets` ([11](06-READ-PATH.md)) | designed, phase 5 |
| Offset, or all the values | `"offset": 40`, `"limit": -1` | needed: pages of buckets | to be designed |
| Order of the values | `"sort": "count"`, `"sort": "index"` | by count, ties by value ([11](06-READ-PATH.md)). Needed: buckets in the order of the values | to be designed |
| Minimum count, and values without a match | `"mincount": 1` | only values with a match are returned ([11](06-READ-PATH.md)). Needed: a minimum count, and buckets with 0 | to be designed |
| Rows without a value | `"missing": true` | needed: a bucket for the missing values | to be designed |
| Values by prefix or substring | `"prefix": "Pa"`, `"contains": "ar"` | needed: a pattern on the values listed | to be designed |
| Settings for one field | `"f.a.limit": 5` | every aggregation has its own parameters ([11](06-READ-PATH.md)) | designed, phase 5 |
| Accuracy of the top values | `"overrequest.ratio": 1.5` | `shard_size`; the answer gives the bound of its error, and DSE Search gives exact counts by a second round ([11](06-READ-PATH.md)) | designed, phase 5 |
| Execution method | `"method": "enum"` | no effect on the result: the index chooses for each segment ([11](06-READ-PATH.md)) | not applicable |
| Counts of arbitrary queries | `"facet": {"query": ["n:[* TO 10]"]}` | one `json_index_count` for each. Needed: an aggregation made of filters | to be designed |
| Histogram of a number | `"range": "n", "range.gap": 10` | `histogram` with an `interval`; a bucket has its lower bound and not its upper one ([11](06-READ-PATH.md)) | designed, phase 5 |
| Start, end and bounds of the buckets, rows outside them | `"range.start"`, `"range.include"`, `"range.other"` | needed: the start and end of a histogram, which bounds belong to a bucket, counts before, after and between | to be designed |
| Histogram of a date | `"range.gap": "+1DAY"` | `date_histogram` with an `interval` of fixed length, in UTC ([11](06-READ-PATH.md)) | designed, phase 5 |
| Histogram of a date by calendar | `"range.gap": "+1MONTH"`, `TZ` | [11](06-READ-PATH.md) has no calendar intervals. Needed: months and years, in a time zone | to be designed |
| Pivot facet | `"facet": {"pivot": "country,city"}` | needed: an aggregation under an aggregation | to be designed |
| Interval facet | `"f.n.interval.set": ["[0,10)", "[10,*]"]` | needed: buckets from a list of ranges, which may overlap | to be designed |
| Heatmap | `"facet": {"heatmap": "g"}` | needed: a grid of counts over a region, with the spatial types | to be designed |
| A facet that ignores one filter | `{!tag=x}c:a` with `{!ex=x}c` | one statement for each facet, with its own filter. Needed: filters that hold for some aggregations only | to be designed |
| One row per value | `{!collapse field=c max=n}` | needed: the best row for each value of a path, over all the nodes | to be designed |

## Relevance and functions

DSE Search uses the score for the order only and never returns it. The JSON index returns it with
`json_index_score(doc)` ([section 14.1](07-SEARCH.md)).

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Ranking model | `t:(quick fox)`, BM25 | a BM25 sort on one analyzed path index: the rows with any of the words. The statistics are those of the node ([14.1](07-SEARCH.md)) | designed, phase 6 |
| Boost of a clause | `t:quick^4 OR t:fox` | needed: a weight for a part of a ranked query | to be designed |
| Constant score | `(c:a OR c:b)^=1.0` | needed: conditions that give a fixed score | to be designed |
| Several fields with weights | `{!edismax qf='title^3 body'}quick fox` | `"sort": {"$search": {"query": "quick fox", "path": {"title": 3, "body": 1}}}`, on paths indexed apart ([5.5](03-CQL.md)). For each word the best path, then the sum over the words ([14.1](07-SEARCH.md)). Unlike `edismax`: no `tie`, no phrase boosts (`pf`), no other boosts, no query syntax in the text | designed, phase 6, not built |
| Minimum number of matching words | `mm=2`, `mm=75%` | in a ranking, `"matchCriteria"` of `$search`: `"any"`, `"all"` or a number of words ([5.2](03-CQL.md)). No percentages or conditions such as `3<90%`. In a filter `$match` asks for every word | designed, phase 6, not built |
| Boost of near words | `pf=title ps=2` | needed: a phrase that raises the score and excludes no row | to be designed |
| Boost by a function | `{!boost b=recip(ms(NOW,d),…)}t:fox` | needed: a score multiplied by a function of the row, such as its age | to be designed |
| A function as the score | `{!func}sum(a,b)` | needed: with the sort by a function | to be designed |
| Filter by a function | `{!frange l=5}sub(a,b)` | needed: a condition on a computed value, such as two paths compared | to be designed |
| Arithmetic | `sum`, `product`, `log`, `map`, `max`, … | needed: a small language of functions | to be designed |
| Logic and default values | `if(exists(a),a,b)`, `def(a,0)` | needed: the same | to be designed |
| Difference of dates | `ms(NOW,d)` | needed: the same | to be designed |
| Statistics of terms | `docfreq`, `tf`, `idf`, `norm` | needed: the same, for one path with an analyzer | to be designed |
| Distance of strings | `strdist("paris",c,edit)` | needed: the same | to be designed |
| Score of a subquery in a function | `query({!v='t:fox'},0)` | needed: the same | to be designed |
| Distances in a function | `geodist()`, `hsin`, `dist` | needed: the same, with the spatial types | to be designed |
| Score of the best clause only | `{!maxscore tie=0}a b` | needed: with the weights of several paths | to be designed |
| Values from a file | `ExternalFileField` | a value is a member of the document and changes by a write; the index reads no file from the nodes | not applicable |

## Similar rows

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| More like this | `{!mlt qf=t mintf=1}key` | needed: a ranked query made of the typical words of a given row | to be designed |

## Spatial

The index has no spatial type. A point kept as two numbers can be filtered by a rectangle with two ranges.

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Types: points, lines, polygons, on the sphere or in a plane | `PointType`, `LatLonType` | needed: a spatial value in a document, and its index | to be designed |
| A shape intersects another | `g:"Intersects(POLYGON((…)))"` | needed: the shapes and the predicate | to be designed |
| Other predicates | `IsWithin(…)`, `Contains(…)`, `IsDisjointTo(…)` | needed: the same | to be designed |
| Circle around a point | `{!geofilt sfield=g pt=45.1,7.6 d=5}`, `BUFFER(POINT(…), 0.1)` | needed: points within a distance | to be designed |
| Bounding box, rectangle | `{!bbox …}`, `g:["7 45" TO "8 46"]` | two ranges, `{"g.lat": {…}, "g.lon": {…}}`, for a point. Needed: the date line, shapes, the box of a circle | to be designed |
| Sort by distance | `"sort": "geodist(g,45.1,7.6) asc"` | needed: a distance as a sort key | to be designed |
| A distance between two bounds | `{!frange l=1 u=5}geodist(…)` | needed: a ring | to be designed |
| Distance as the score | `{!geofilt score=distance …}` | needed: with the boosts | to be designed |
| Rectangles as values, ranked by overlap | `BBoxField`, `score=overlapRatio` | needed: a box as a value, and its overlap as a score | to be designed |

## Joins

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Rows whose partition matches in another table | `{!join fromIndex=ks.other}c:x` | an index covers one table, and joining tables is left to the application | out of scope |
| Join combined with other clauses, nested joins | `a:1 AND _query_:"{!join …}c:x"` | an index covers one table, and joining tables is left to the application | out of scope |
| Join on any column, deprecated | `{!join from=a to=b force=true}…` | an index covers one table, and joining tables is left to the application | out of scope |
| Score of the joined rows | `score=max` | an index covers one table, and joining tables is left to the application | out of scope |

## Routing, consistency and visibility

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| One partition and a condition | `WHERE pk = 1 AND solr_query = …` | `WHERE pk = 1 AND expr(…)`, or `_id` in the filter: a point read, without the index and always fresh ([5.4](03-CQL.md), [10.2](06-READ-PATH.md)) | done |
| A token range | `token(pk) > 1 AND …` | `token(pk)` beside `expr`, any range ([5.2](03-CQL.md)) | done |
| Choice of the nodes without a filter | `"route.partition": ["1"]` | returns rows that depend on where data is: a restriction on the key or the token is the way. `route` pins the replicas of a sort ([10.4](06-READ-PATH.md)) | not applicable |
| Single pass | `"distrib.singlePass": true` | a detail of the transport: rows always come from the base table ([3.2](01-ARCHITECTURE.md)) | not applicable |
| A replica fails during the query | `"shards.failover": true` | the ranges of a failed or slow replica go to another one; the shared code has it, the index does not use it yet ([10.3](06-READ-PATH.md)) | designed, phase 1 |
| Partial results | `"shards.tolerant": true` | never: a range that no replica can serve fails the query ([3.2](01-ARCHITECTURE.md), [10.5](06-READ-PATH.md)) | different on purpose |
| Consistency level | `ONE` or `LOCAL_ONE` | a filter runs at any level but `NODE_LOCAL`; a sort finds its rows through one replica and reads them at the level asked ([10.5](06-READ-PATH.md)) | different on purpose |
| Choice of the replica | `shard.shuffling.strategy` | internal to the coordinator; no effect on the meaning of a query ([10.4](06-READ-PATH.md)) | not applicable |
| Delay of a write | soft commit, 10 s by default | a refresh, one to five seconds after the time in the queue ([6.4](04-WRITE-PATH.md)) | done |
| See the writes made before the query | `"commit": true` | `"refresh": "wait_for"`: the query waits for the refresh ([6.4](04-WRITE-PATH.md)) | done |
| Deleted and expired rows | dropped after a commit or a purge | never returned and never in `count(*)`: each row is read and checked ([3.2](01-ARCHITECTURE.md), [7](04-WRITE-PATH.md)) | done |
| Name of a query for the metrics | `"query.name": "home"` | no effect on the rows; the metrics are per table ([21.1](09-OPERATIONS.md)) | not applicable |
| Field cache | `"useFieldCache": true` | a detail of execution: a sort needs a declared path, and nothing is loaded in memory for a request ([10.4](06-READ-PATH.md)) | not applicable |

## Native CQL predicates

DSE turns a normal `WHERE` into a search. The conditions are in the index's own expression here; the last but one row is
about CQL itself. `IS NOT NULL` is under "Values and ranges", `LIKE` under "Text", `CONTAINS`, map entries and
user-defined types under "Collections", `ORDER BY` and `count(*)` under "Sort".

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Equality | `c = 'x'` | `{"c": "x"}` ([5.3](03-CQL.md)) | done |
| `IN` | `c IN ('a', 'b')` | `{"c": {"$in": ["a", "b"]}}` ([5.3](03-CQL.md)) | done |
| Ranges | `n >= 1 AND n < 5` | `{"n": {"$gte": 1, "$lt": 5}}`, decimals and booleans included ([5.3](03-CQL.md)) | done |
| Not equal | `c != 'x'` | `{"c": {"$ne": "x"}}`; rows without `c` match, as in DSE ([5.3](03-CQL.md)) | done |
| A range on the partition key | `pk1 > 5` | `{"_id": {"$gt": 5}}`, for a key of one column ([5.4](03-CQL.md)) | done |
| A part of a composite partition key | `pk1 = 1` | refused beside `expr`: the whole key or none. The column can be a member of the document too ([5.2](03-CQL.md), [5.4](03-CQL.md)) | different on purpose |
| A condition on a clustering column | `ck = 5` | the table of a JSON index has none; what was one is a member of the document ([2](01-ARCHITECTURE.md)) | not applicable |
| The same in CQL, without an expression | `WHERE c = 'x' ORDER BY n` | phase 7 is named, with one example, `doc['address.city'] = 'Rome'` ([5.2](03-CQL.md), [16](10-PROJECT.md)). Needed: the syntax | to be designed |
| Opt out | payload `search-disable-solr-native-cql-query` | a statement uses the index only through `expr` ([5.2](03-CQL.md)) | not applicable |

## Not reachable through CQL in DSE

DSE Search 6.9 refuses these in a CQL query, or has them only over HTTP. Whether any of them is wanted is open. The
third column says what the design has all the same.

| Capability | DSE Search | JSON index | Status |
| :--- | :--- | :--- | :--- |
| Equality with a whole collection, its size, an element by position | none | `{"a": [1, 2]}`, `$size`, `{"a.0": 1}`: done ([5.3](03-CQL.md)) | not reachable through CQL in DSE |
| Sort or facet on a field of a user-defined type | refused | a nested path declared as a sort path: phases 4 and 5 ([10.4](06-READ-PATH.md), [11](06-READ-PATH.md)) | not reachable through CQL in DSE |
| Tuples and user-defined types as keys or as map values | not indexed | an object in an object is a path as any other: done. As a partition key: equality only ([5.4](03-CQL.md)) | not reachable through CQL in DSE |
| Search on `blob`, `duration`, `vector`, `counter`, static columns, nested and frozen collections | not indexed | nested arrays and objects: done ([5.3](03-CQL.md)). Vectors: phase 6 ([14.2](07-SEARCH.md)). `$binary`: existence only ([4.3](02-DOCUMENT-MODEL.md)). No counter or static column ([2](01-ARCHITECTURE.md)) | not reachable through CQL in DSE |
| Payloads of words | no parser reads them | nothing | not reachable through CQL in DSE |
| Sort on a multi-valued field | refused | arrays are one group in a sort, in no order among them ([10.4](06-READ-PATH.md)) | not reachable through CQL in DSE |
| Distinct values | `SELECT DISTINCT` refused | a `terms` aggregation: phase 5 ([11](06-READ-PATH.md)). `SELECT DISTINCT` is refused ([5.2](03-CQL.md)) | not reachable through CQL in DSE |
| Statistics: minimum, maximum, sum, mean, percentiles, distinct count | HTTP `stats` | `stats`, `min`, `max`, `sum`, `avg`, `percentiles`, `cardinality`: phase 5 ([11](06-READ-PATH.md)). No standard deviation | not reachable through CQL in DSE |
| Nested aggregations, order of buckets by a metric | HTTP `json.facet` | nothing: no aggregation under another in the first version ([11](06-READ-PATH.md)) | not reachable through CQL in DSE |
| The top rows of each value | HTTP `group` | nothing | not reachable through CQL in DSE |
| Internal functions | `agg*`, `currency`, `sleep` | nothing; no use for a query | not reachable through CQL in DSE |
| Frequency of a term in a join | `joindf` | an index covers one table, and joining tables is left to the application | out of scope |
| Ranking the top rows again | `{!rerank …}` needs `rq` | only inside a vector search, `rerank_factor`: phase 6 ([14.2](07-SEARCH.md)) | not reachable through CQL in DSE |
| Editorial results | component not in CQL | nothing | not reachable through CQL in DSE |
| Highlighting | HTTP `hl` | nothing | not reachable through CQL in DSE |
| Spell checking | HTTP, configured | nothing | not reachable through CQL in DSE |
| Suggester | HTTP, configured | nothing; a prefix or an analyzer with n-grams serve autocomplete ([5.5](03-CQL.md), [5.6](03-CQL.md)) | not reachable through CQL in DSE |
| List of the terms of the index | HTTP `/terms` | nothing; a `terms` aggregation is close: phase 5 ([11](06-READ-PATH.md)) | not reachable through CQL in DSE |
| Similar rows for each result | HTTP `mlt` | nothing | not reachable through CQL in DSE |
| Explanation of a score | `debugQuery` | nothing | not reachable through CQL in DSE |
| Term vectors | HTTP | nothing | not reachable through CQL in DSE |
| Parent and child documents | `{!parent}` refused | nothing: one document per row ([2](01-ARCHITECTURE.md)) | not reachable through CQL in DSE |
| Graph traversal | `{!graph}` refused | nothing | not reachable through CQL in DSE |
| Clustering columns beside the search | refused | no clustering columns ([2](01-ARCHITECTURE.md)) | not reachable through CQL in DSE |
| Real-time get | refused | a read by key: done ([10.2](06-READ-PATH.md)) | not reachable through CQL in DSE |
| Several search expressions, `ALLOW FILTERING`, `GROUP BY`, `PER PARTITION LIMIT` | refused | one `expr`, with any filter in it. `ALLOW FILTERING` on other columns at `ONE` and `LOCAL_ONE`, `GROUP BY` up to `count_max_rows`, `PER PARTITION LIMIT` without effect: done ([5.2](03-CQL.md)) | not reachable through CQL in DSE |
| Row-level access control | refused | this fork has none; a masked JSON column is refused ([2](01-ARCHITECTURE.md)) | not reachable through CQL in DSE |
| `NOT IN`, `NOT CONTAINS`, `NOT LIKE`, `OR` in native predicates | refused | `$nin`, `$ne`, `$or`: done ([5.3](03-CQL.md)); `$not` around a pattern: phase 1 ([5.6](03-CQL.md)) | not reachable through CQL in DSE |

## Semantics that differ or must be decided

The last column says "a difference on purpose" where the design chose its behaviour, "a difference" where it follows
from another choice, and "to be decided" where the design does not settle it.

| Subject | DSE Search 6.9 | JSON index | Standing |
| :--- | :--- | :--- | :--- |
| Null under a negation | `-a:1` and `a != 1` match the rows where `a` is null; so does `-n:[1 TO 5]` | `$ne`, `$nin` and every other negation match a missing path and a `null`. **The negation of a range does not**: it is the opposite range ([5.2](03-CQL.md), [5.3](03-CQL.md)) | the same but for ranges, as in the Data API; to be confirmed for DSE Search parity |
| A row without a document | a row whose columns are all null is still a document and matches a negation | a row whose document is null or invalid matches nothing, negations included ([5.2](03-CQL.md)) | a difference |
| What "exists" means | a null, an empty collection and a text without a token do not exist | `null` and an empty array exist ([5.3](03-CQL.md)) | a difference: the filter for "not null" is in the table on values |
| Negation inside a group | `x AND (-a:1)` matches nothing | a negation means the same at any depth ([5.2](03-CQL.md)) | a difference on purpose |
| Precedence of AND and OR | `a OR b AND c` requires `b` and `c`, and `a` is optional | no precedence: the nesting is written ([5.2](03-CQL.md)) | a difference on purpose |
| Decimals | ranges and order of `decimal` and `varint` compare text: `[586 TO 590]` returns 59 | `long` or `double`, in numeric order; decimals beyond the precision of a `double` are equal ([4.4](02-DOCUMENT-MODEL.md)) | a difference on purpose |
| Types | a value that is not a number is an error on a number; on a boolean, all but `1`, `t` and `T` first is false | types do not mix: another type is no error and no match ([5.3](03-CQL.md)) | a difference on purpose |
| Order of uuids | the text; a `timeuuid` by its date, to the millisecond | the text, for both ([4.3](02-DOCUMENT-MODEL.md)) | to be decided for time-based uuids |
| Half-open ranges on text | `c:[a TO *] AND c:[* TO b}` returns nothing or ignores the upper bound; a single range is exact | each bound is a condition, and all must hold ([5.2](03-CQL.md)) | a difference on purpose |
| Ranges on a collection | true if one element is in the range; two ranges may be met by two elements | elements are looked at inside `$elemMatch` only, where all the conditions are on one element ([5.8](03-CQL.md)). **A range written as in DSE Search, `{"nums": {"$gte": 1}}`, gives an empty answer on an array, without an error**: write `{"nums": {"$elemMatch": {"$gte": 1}}}` | a difference on purpose |
| Fuzzy | the 50 nearest terms only, so rows can be missing; the distance is 2 by default | every term within the distance; `"auto"` by the length of the value ([5.7](03-CQL.md)) | a difference on purpose |
| Words of a text | an OR by default | `$match` asks for every word ([5.5](03-CQL.md)) | a difference on purpose; a ranking takes any word, all, or a minimum number of them ([5.2](03-CQL.md)), designed and not built |
| A query without a word | a clause made only of stop words disappears | it matches nothing, and its negation every row ([5.5](03-CQL.md)) | a difference on purpose |
| Consistency | `ONE` and `LOCAL_ONE` only; one replica per range, no comparison, no read repair | a filter: the replicas of the level asked, merged. Sorts, counts from the index and aggregations: one replica per range finds the rows, which are read at the level asked. A filter does no read repair either ([3.2](01-ARCHITECTURE.md), [10.5](06-READ-PATH.md)) | a difference on purpose |
| Order without a sort | by score, or undefined with driver paging | token order, always ([3.2](01-ARCHITECTURE.md)) | a difference on purpose |
| Rows without `LIMIT` and without paging | 10 | all of them ([5.2](03-CQL.md)) | a difference on purpose |
| Paging and the key in the sort | ties have no defined order; the primary key should be in the sort; pages are not a snapshot | ties go by token, then key, and `after` holds the key; pages are not a snapshot either ([10.4](06-READ-PATH.md)) | a difference on purpose |
| Missing values in a sort | without a setting in the schema a missing number sorts as 0, a missing text first | first when ascending, last when descending, whatever the type ([10.4](06-READ-PATH.md)) | to be decided: a choice in the query |
| Long strings in a sort | the whole string | the first 256 bytes, then token and key ([10.4](06-READ-PATH.md)) | a difference |
| Empty strings | a value of an exact field; whether `c:*` finds it is open | `""` is a value: it exists, equals `""` and is not `null` ([5.3](03-CQL.md)) | to be compared once DSE Search is run |
| Expired rows | out of the results; `count(*)` and facets can include them until the purge, every 300 s | out of the results, of `count(*)` and of `json_index_count` ([11](06-READ-PATH.md)) | a difference |
| Exact counts | exact on one replica per range, for any number of rows | `count(*)` is exact on the rows found, up to `count_max_rows`; `json_index_count` has no limit and is approximate ([5.2](03-CQL.md), [11](06-READ-PATH.md)) | a difference |
| Stale entries | a row found by an old entry is returned with its new values, even if they do not match | the matcher checks the row that was read: a returned row satisfies the filter ([3.2](01-ARCHITECTURE.md)) | a difference on purpose |
| Time zones | UTC values; `TZ` changes rounding and calendar gaps, daylight saving included | UTC, without date math or calendar buckets ([11](06-READ-PATH.md)) | to be decided with date math |
| Statistics of a ranking | those of a shard | those of all the shards of a node ([14.1](07-SEARCH.md)) | the same limit: two replicas can rank rows in another order |

## To confirm with a run of DSE 6.9

These points come from the documentation and the code of DSE 6.9 and were not seen on a running node.

1. **Driver paging and the sort key.** The cursor code refuses a sort without the unique key ("requires a sort
   containing a uniqueKey field tie breaker"), but the documentation says that a sort is optional, and pages without a
   sort were observed. With a page size of 100 and no `LIMIT`: do no sort, `"sort":"n asc"` and `"sort":"n asc, pk asc"`
   (composite key) work, and what breaks ties?
2. **Order without a sort.** Is it score order with `paging: off`, and what is it with driver paging?
3. **Extent of the text range bug.** Does `c:[a TO *] AND c:[* TO b}` fail on `LowerCaseStrField`, `TextField`, `ascii`,
   `inet`, `date`; with and without docValues; and when the halves are two `fq`? The cause is not known.
4. **Equality on `decimal`.** Does `n:1.0` find a row that stores `1.00`, and `n:1E1` one that stores `10`?
5. **Missing values in a sort.** Where do nulls appear, ascending and descending, for text, `int` and `timestamp`, with
   the schema generated by DSE?
6. **Date math** on `date` and `timeuuid` columns: are `dd:[NOW/DAY-7DAYS TO NOW]` and the same on a `timeuuid`
   accepted?
7. **Parsers that are registered but not documented for CQL.** Are these accepted by CQL, with correct distributed
   results: `{!dismax}`, `{!edismax}` with `qf`, `mm`, `pf`, `bq` and `bf` as local parameters, `{!boost}`, `{!func}`,
   `{!frange}`, `{!complexphrase}`, `{!surround}`, `{!simple}`, `{!switch}`, `{!xmlparser}`, `{!term}`, `{!terms}`,
   `{!raw}`, `{!geofilt}`, `{!bbox}`, `filter()`? Do functions fail on a column without docValues?
8. **`{!collapse}` and `{!mlt}`.** Is `{!collapse}` accepted in `fq`, and are duplicates returned with several nodes?
   Does `{!mlt}` find a source row owned by another node, and what is the form of the key?
9. **`geodist` in a sort.** Does `geodist(g,lat,lon) asc` work on `LatLonType` and on the CQL `PointType`, and in which
   unit?
10. **Facets.** Do `{!ex=…}`, `{!tag=…}` and `{!key=…}` work? Is `missing` shown as a null key in the JSON? Is
    `mincount` really 0 by default? Is a facet on a `TextField` refused or only logged?
11. **`ORDER BY` next to `solr_query`.** Is it an error, or ignored? And is `count(*)` with `LIMIT` really the
    documented error?
12. **Empty string.** Does `c:*` find a row with `c = ''` on an exact text column, and how is `c = ''` written in the
    native form?
13. **Native equality of a user-defined type with a null field.** The documentation asks for all the fields. What do
    `{city:'Rome'}` and `{city:'Rome', zip:null}` return?
14. **`!=` and nulls.** Are rows with a null column returned, as the code says?
15. **Expired rows.** Are they counted by `count(*)` and facets between the expiry and the purge, and is a page shorter
    then?
16. **Changed rows.** Is a row found by a stale index entry returned with values that no longer match?
17. **Local parameters `sort`, `rows`, `start`.** The parser reads them from `{!lucene sort='…' rows=…}`. Do they
    override the JSON `sort` and the `LIMIT`?
18. **Facet settings for one field, on dotted names and on several fields.** The key is split on dots: which names
    break?
19. **Types not checked.** Are `CollationField`, `EnumField`, `RandomSortField` and `ExternalFileField` accepted for the
    index of a table? Which text formats does a `time` column accept?
20. **Guardrails.** Do CQL queries log the warnings above 20,000 rows, above 20,000 facet values and for a limit of -1,
    and does `-Dsolr.fail.guardrails=true` refuse them?

## Differences that a comparison must state

- **One row per partition.** The benchmark table has a clustering column; for the JSON index its rows become one
  partition each.
- **One JSON column.** The typed columns of the benchmark become members of the document. Numbers are `long` or
  `double`; a uuid and a date are written in their extended forms.
- **Visibility.** DSE Search and the JSON index both make a write searchable after a delay
  ([section 6.4](04-WRITE-PATH.md)); `"refresh": "wait_for"` asks for an acknowledged write to be seen.
- **Consistency.** A filter of the JSON index runs at any consistency level and is checked on the rows; DSE Search
  answers from one replica per range.
