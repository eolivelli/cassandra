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

A goal of the JSON index is to answer **every query pattern of DSE Search** (`solr_query`), on a JSON column, and to do
it faster and with fewer resources than DSE Search and SAI. This page is the list of the patterns, where each one
stands in the design, and what is still to be designed. The patterns of the first two tables are those that the
index benchmark of the team runs today on SAI, DSE Search and the OpenSearch index, each verified against a closed-form
model; the third table is what DSE Search does beyond them.

"Phase" is the phase of [section 16](10-PROJECT.md) in which the pattern arrives; phases 1 and 2 are the first
release.

## Patterns that every engine of the benchmark answers

| Pattern | DSE Search | JSON index | Phase |
| :--- | :--- | :--- | :--- |
| Equality on text, integers, doubles, booleans, dates | `c:v` | `{"c": v}` ([section 5.3](03-CQL.md)) | 1 |
| Equality on a decimal | `DecimalStrField` | a number: a `long` or a `double`, so two decimals that differ beyond the precision of a `double` are equal ([section 4.4](02-DOCUMENT-MODEL.md)) | 1 |
| Equality on a uuid | `UUIDField` | `{"$uuid": "…"}`, a string | 1 |
| Ranges on numbers and dates | `c:[a TO b}` | `$gt`, `$gte`, `$lt`, `$lte` | 1 |
| Ranges on text, in binary order | the same | the same, on strings | 1 |
| Ranges on a uuid | the order of the uuid type | the order of its text, which differs for time-based uuids | 1; **the order is a difference** |
| Ranges on a boolean | the same | the same; false before true | 1 |
| `IN` | `c:(a OR b)` | `$in` | 1 |
| AND, OR of conditions on different fields | `AND`, `OR` | `$and`, `$or` | 1 |
| Negation | `-c:v` | `$ne`, `$nin`, `$not` | 1 |
| A partition key and a condition | `fq` on the key | `_id` in the filter: a point read ([section 5.4](03-CQL.md)) | 1 |
| A condition on a clustering column | indexed column | none: the table of a JSON index has no clustering column ([section 2](01-ARCHITECTURE.md)) | not planned |
| Case-insensitive equality | `LowerCaseStrField` | `$match` on a path whose analyzer is the `keyword` tokenizer with a `lowercase` filter ([section 5.5](03-CQL.md)) | 3 |
| A word of an analyzed text | `TextField`, `c:word` | `$match` | 3 |
| A collection contains a value | multi-valued field | an array: `{"tags": v}`, `$all` | 1 |
| A map has a key; a map entry | dynamic fields | `{"m.k": {"$exists": true}}`, `{"m.k": v}` | 1 |
| A map has a value, under any key | not indexable for every map type | **to be designed** | |
| The first rows in the order of a field | `sort` | `sort` on a declared path ([section 10.4](06-READ-PATH.md)) | 3 and 4 |

## Patterns of the search engines only

| Pattern | DSE Search | JSON index | Phase |
| :--- | :--- | :--- | :--- |
| Sort on two fields, with directions | `"sort": "a asc, b desc"` | `sort` on several declared paths | 4 |
| Field facet over a slice, and over the whole table | `"facet": {"field": …}` | `terms` aggregation ([section 11](06-READ-PATH.md)) | 5 |
| Phrase: adjacent words | `{!field f=c}w1 w2`, `"w1 w2"` | **to be designed**; the analyzed fields already hold positions ([section 4.6](02-DOCUMENT-MODEL.md)) | |
| Prefix of the whole value | `c:abc*` on a string field | `{"c": {"$wildcard": "abc*"}}` ([section 5.6](03-CQL.md)) | 1 |
| Prefix of a word | `c:abc*` on a `TextField` | **a gap**: `$wildcard` matches the whole string, never a word of it, and `$match` takes whole words. A pattern on the terms of an analyzed path would be an operator of its own: **to be designed** | |
| A field of a user-defined type | `{!tuple}c.n:v` | a nested path: `{"c.n": v}` | 1 |

## What DSE Search does beyond the benchmark

| Pattern | DSE Search | JSON index | Phase |
| :--- | :--- | :--- | :--- |
| Wildcards: suffix, infix, single character | `c:*abc`, `c:a?c` | `$wildcard`, on the whole string. Without a literal start it can read every distinct string of the path, at most `max_wildcard_terms` per shard and request; cheap with a wildcard index ([section 5.6](03-CQL.md)) | 1; 3 for the index |
| Wildcards that ignore case | a pattern on a `LowerCaseStrField` | **a gap**: case counts in `$wildcard`, and `$match` with a `lowercase` filter takes no pattern. Not designed: **waits for a decision of the owner**. It would not change the format | |
| Deep paging | `cursorMark`, driver paging | token paging for filters; the cursor of sorted queries | 1; 4 |
| Count | `count(*)`, `numFound` | `count(*)` bounded by `count_max_rows`; `json_index_count` | 1; 4 |
| Range facets, statistics | `facet.range`, `stats` | histogram, date histogram and metric aggregations | 5 |
| Relevance ranking | score of the query | BM25 on `$lexical` ([section 14](07-SEARCH.md)) | 6 |
| Fuzzy match | `c:word~1` | **to be designed** | |
| Regular expression | `c:/ab.*c/` | **a gap**, not designed: **waits for a decision of the owner**. An error today ([section 5.2](03-CQL.md)) | |
| Proximity: words within a distance | `"w1 w2"~3` | **to be designed**, with phrases | |
| Boosts in a query, function queries | `c:v^2`, `{!func}` | **to be designed** or left out | |
| Pivot facets | `facet.pivot` | nested aggregations: **to be designed** | |
| Highlighting | `hl` | **to be designed** or left out | |
| Geospatial: distance, bounding box, shapes | spatial field types, `{!geofilt}` | **to be designed** | |
| Joins between tables of a partition | `{!join}` | **to be designed** or left out | |
| The query text itself | Lucene query syntax in `q` and `fq` | JSON operators only; a translation of `solr_query` is **to be decided** | |

## Differences that a comparison must state

- **One row per partition.** The benchmark table has a clustering column; for the JSON index its rows become one
  partition each.
- **One JSON column.** The typed columns of the benchmark become members of the document. Numbers are `long` or
  `double`; a uuid and a date are written in their extended forms.
- **Visibility.** DSE Search and the JSON index both make a write searchable after a delay
  ([section 6.4](04-WRITE-PATH.md)); `"refresh": "wait_for"` asks for an acknowledged write to be seen.
- **Consistency.** A filter of the JSON index runs at any consistency level and is checked on the rows; DSE Search
  answers from one replica per range.
