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

package org.apache.cassandra.index.json.lifecycle;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.query.IdFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class IndexOptionsTest
{
    private static final String CLASS_NAME = "org.apache.cassandra.index.json.JsonIndex";
    private static final String NONCE = "0123456789abcdef0123456789abcdef";
    private static final DocumentLimits DEFAULTS = DocumentLimits.builder().build();
    private static final int MAX_DEDICATED_PATHS = 256;

    private static Map<String, String> complete(Map<String, String> options, DocumentLimits limits)
    {
        return IndexOptions.complete(options, limits, MAX_DEDICATED_PATHS);
    }

    private static Map<String, String> options(String... namesAndValues)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", CLASS_NAME);
        for (int i = 0; i < namesAndValues.length; i += 2)
            options.put(namesAndValues[i], namesAndValues[i + 1]);
        return options;
    }

    @Test
    public void testDocumentIndexIsCompletedWithItsDefaults()
    {
        Map<String, String> completed = complete(options("dedicated_paths", " b , a&.x"), DEFAULTS);

        assertThat(completed.get("class_name")).isEqualTo(CLASS_NAME);
        assertThat(completed.get("nonce")).matches("[0-9a-f]{32}");
        assertThat(completed.get("dedicated_paths")).isEqualTo("b, a&.x");
        assertThat(completed).containsEntry("max_paths", "200")
                             .containsEntry("max_exact_bytes", "1024")
                             .containsEntry("sort_key_bytes", "256")
                             .containsEntry("max_document_bytes", "4000000")
                             .containsEntry("max_depth", "16")
                             .containsEntry("max_properties", "2000")
                             .containsEntry("max_array_length", "1000")
                             .containsEntry("max_path_length", "1000")
                             .containsEntry("max_number_length", "100")
                             .containsEntry("max_indexed_values", "10000")
                             .containsEntry("max_parsed_values", "100000")
                             .containsEntry("max_analyzed_tokens", "10000")
                             .doesNotContainKey("sort_paths")
                             .doesNotContainKey("target");
        assertThat(completed).hasSize(15);

        // two indexes get two nonces
        assertThat(complete(options(), DEFAULTS).get("nonce"))
        .isNotEqualTo(complete(options(), DEFAULTS).get("nonce"));

        // the completed options are valid and are completed to themselves, but for a new nonce
        Map<String, String> again = complete(completed, DEFAULTS);
        assertThat(again.get("nonce")).isNotEqualTo(completed.get("nonce"));
        again.put("nonce", completed.get("nonce"));
        assertThat(again).isEqualTo(completed);
        IndexOptions parsed = IndexOptions.validate(completed);
        assertThat(parsed.nonce()).isEqualTo(completed.get("nonce"));
        assertThat(parsed.isDocumentIndex()).isTrue();
        assertThat(parsed.limits().maxDocumentBytes).isEqualTo(4_000_000);
        assertThat(parsed.number("max_paths")).isEqualTo(200);
        assertThat(parsed.laterFeature()).isNull();
    }

    @Test
    public void testGivenNonceIsReplaced()
    {
        // the output of DESCRIBE has the nonce of the index it describes
        String nonce = complete(options("nonce", NONCE), DEFAULTS).get("nonce");
        assertThat(nonce).matches("[0-9a-f]{32}").isNotEqualTo(NONCE);
        assertThat(complete(options("nonce", "not a nonce"), DEFAULTS).get("nonce")).matches("[0-9a-f]{32}");

        // the schema must have a well-formed one
        assertThat(IndexOptions.validate(options("nonce", NONCE)).nonce()).isEqualTo(NONCE);
        String malformed = "The option nonce must be 32 lower-case hexadecimal digits";
        assertThatThrownBy(() -> IndexOptions.validate(options("nonce", NONCE.toUpperCase())))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(malformed);
        assertThatThrownBy(() -> IndexOptions.validate(options("nonce", NONCE + '0')))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(malformed);
        assertThatThrownBy(() -> IndexOptions.validate(options()))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("A JSON index must have the option nonce");
        // a definition without one is never given a nonce of its own
        assertThatThrownBy(() -> IndexOptions.read(options()))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("A JSON index must have the option nonce");
    }

    @Test
    public void testRanges()
    {
        assertRange("max_paths", 0, 1_000);
        assertRange("max_exact_bytes", 64, 8_192);
        assertRange("sort_key_bytes", 16, 1_024);
        assertRange("max_document_bytes", 1_000, 16_000_000);
        assertRange("max_depth", 1, 100);
        assertRange("max_properties", 1, 100_000);
        assertRange("max_path_length", 1, 4_000);
        assertRange("max_number_length", 25, 1_000);
        assertRange("max_parsed_values", 1_000, 250_000, "max_indexed_values", "100", "max_array_length", "1");
        assertRange("max_indexed_values", 100, 250_000, "max_parsed_values", "250000");
        assertRange("max_array_length", 1, 250_000, "max_parsed_values", "250000");
        assertRange("max_analyzed_tokens", 100, 1_000_000);
        assertRefused(options("max_depth", "x"), "The option max_depth must be an integer, but is 'x'");

        // these two count the values that max_parsed_values counts
        complete(options("max_parsed_values", "250000", "max_indexed_values", "250000",
                                      "max_array_length", "250000"), DEFAULTS);
        complete(options("max_indexed_values", "100", "max_array_length", "1"), DEFAULTS);
        assertRefused(options("max_indexed_values", "100001"),
                      "The option max_indexed_values (100001) must be at most max_parsed_values (100000), which " +
                      "counts the same values");
        complete(options("max_parsed_values", "1000", "max_indexed_values", "1000"), DEFAULTS);
        assertRefused(options("max_parsed_values", "1000", "max_indexed_values", "1000", "max_array_length", "1001"),
                      "The option max_array_length (1001) must be at most max_parsed_values (1000), which counts " +
                      "the same values");
    }

    private static void assertRange(String name, int min, int max, String... others)
    {
        complete(with(options(others), name, min), DEFAULTS);
        complete(with(options(others), name, max), DEFAULTS);
        String message = String.format("The option %s must be from %d to %d, but is ", name, min, max);
        assertRefused(with(options(others), name, min - 1), message + (min - 1));
        assertRefused(with(options(others), name, max + 1), message + (max + 1));
    }

    private static Map<String, String> with(Map<String, String> options, String name, int value)
    {
        options.put(name, String.valueOf(value));
        return options;
    }

    @Test
    public void testPathLists()
    {
        assertRefused(options("sort_paths", "a", "dedicated_paths", "b, a"),
                      "The path 'a' is in both sort_paths and dedicated_paths: a sort path is already dedicated");
        assertRefused(options("sort_paths", paths(65)), "The option sort_paths has 65 paths, more than 64");
        assertRefused(options("dedicated_paths", paths(257)),
                      "The option dedicated_paths has 257 paths, more than 256, the value of the system property " +
                      "cassandra.json_index.max_dedicated_paths");
        complete(options("sort_paths", paths(64), "dedicated_paths", paths(256).replace('p', 'q')), DEFAULTS);

        assertRefused(options("value_paths", paths(33)), "The option value_paths has 33 paths, more than 32");
        // a value path may be in the other lists too
        complete(options("sort_paths", "p0", "dedicated_paths", "p1", "value_paths", paths(32)), DEFAULTS);
        assertRefused(options("value_paths", "a.0"),
                      "The option value_paths accepts no all-digit segment, but has 'a.0'");
        assertRefused(options("value_paths", "_id"), "The option value_paths accepts no path of _id, but has '_id'");
        assertRefused(options("path", "a", "sortable", "true", "value_paths", "b"),
                      "The option value_paths is an option of the document index, not of a path index");
        Map<String, String> objects = complete(options("value_paths", " b , a&.x"), DEFAULTS);
        assertThat(objects.get("value_paths")).isEqualTo("b, a&.x");
        assertThat(IndexOptions.read(objects).valuePaths().escaped()).containsExactly("b", "a&.x");
        assertThat(IndexOptions.sameDefinition(objects, complete(options("value_paths", "a&.x,b"), DEFAULTS))).isTrue();
        assertThat(IndexOptions.sameDefinition(objects, complete(options("value_paths", "b"), DEFAULTS))).isFalse();

        // the ceiling of dedicated_paths is given
        IndexOptions.complete(options("dedicated_paths", paths(10)), DEFAULTS, 10);
        assertThatThrownBy(() -> IndexOptions.complete(options("dedicated_paths", paths(11)), DEFAULTS, 10))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("The option dedicated_paths has 11 paths, more than 10, the value of the system property " +
                    "cassandra.json_index.max_dedicated_paths");
        // and the schema is never checked against it
        Map<String, String> many = IndexOptions.complete(options("dedicated_paths", paths(300)), DEFAULTS, 300);
        assertThat(IndexOptions.validate(many).dedicatedPaths().size()).isEqualTo(300);

        // the limits of the paths are those of the options
        complete(options("dedicated_paths", "a.b.c", "max_depth", "3"), DEFAULTS);
        assertRefused(options("dedicated_paths", "a.b.c", "max_depth", "2"),
                      "The option dedicated_paths has the path 'a.b.c' of 3 segments, more than max_depth (2)");
        assertRefused(options("dedicated_paths", "abc", "max_path_length", "2"),
                      "The option dedicated_paths has the path 'abc' of 3 characters, more than max_path_length (2)");

        IndexOptions sorted = IndexOptions.validate(complete(options("sort_paths", "b, a"), DEFAULTS));
        assertThat(sorted.sortPaths().normalized()).containsExactly("b", "a");
        assertThat(sorted.laterFeature()).isNull();
    }

    private static String paths(int count)
    {
        StringJoiner joiner = new StringJoiner(", ");
        for (int i = 0; i < count; i++)
            joiner.add("p" + Integer.toString(i, 26).replace('0', 'z'));
        return joiner.toString();
    }

    @Test
    public void testUnknownAndMisplacedOptions()
    {
        assertRefused(options("max_documents_bytes", "1000"), "Unknown option of a JSON index: max_documents_bytes");
        assertRefused(options("sortable", "true"), "The option sortable needs the option path");
        assertRefused(options("dimension", "3"), "The option dimension needs the option path");
        assertRefused(options("path", "a", "sortable", "true", "max_depth", "3"),
                      "The option max_depth is an option of the document index, not of a path index");
        assertRefused(options("path", "a", "sortable", "true", "dedicated_paths", "b"),
                      "The option dedicated_paths is an option of the document index, not of a path index");
    }

    @Test
    public void testPathIndexes()
    {
        Map<String, String> sortable = complete(options("path", " a.b ", "sortable", "true"), DEFAULTS);
        assertThat(sortable).containsEntry("path", "a.b").containsEntry("sortable", "true").hasSize(4);
        IndexOptions parsed = IndexOptions.validate(sortable);
        assertThat(parsed.isDocumentIndex()).isFalse();
        assertThat(parsed.isSortable()).isTrue();
        assertThat(parsed.laterFeature()).isNull();
        assertThatThrownBy(parsed::limits).isInstanceOf(IllegalStateException.class);

        Map<String, String> analyzer = complete(options("path", "a.*", "index_analyzer", "standard",
                                                                     "query_analyzer", "standard"),
                                                             DEFAULTS);
        IndexOptions analyzed = IndexOptions.validate(analyzer);
        assertThat(analyzed.hasAnalyzer()).isTrue();
        assertThat(analyzed.laterFeature()).isNull();
        complete(options("path", "$lexical", "index_analyzer", "standard"), DEFAULTS);

        Map<String, String> vector = complete(options("path", "$vector", "dimension", "3",
                                                                   "similarity_function", "cosine",
                                                                   "traversal_codes", "disk",
                                                                   "maximum_node_connections", "16",
                                                                   "construction_beam_width", "100",
                                                                   "code_bytes", "8",
                                                                   "source_model", "ada002"),
                                                           DEFAULTS);
        assertThat(vector).containsEntry("dimension", "3").containsEntry("source_model", "ada002");
        // the numbers are kept in a normal form
        Map<String, String> padded = complete(options("path", "$vector", "dimension", "03",
                                                      "similarity_function", "cosine",
                                                      "traversal_codes", "disk",
                                                      "maximum_node_connections", "016",
                                                      "construction_beam_width", "0100",
                                                      "code_bytes", "08",
                                                      "source_model", "ada002"),
                                              DEFAULTS);
        padded.remove("nonce");
        Map<String, String> plain = new HashMap<>(vector);
        plain.remove("nonce");
        assertThat(padded).isEqualTo(plain);
        IndexOptions vectorIndex = IndexOptions.validate(vector);
        assertThat(vectorIndex.isVectorIndex()).isTrue();
        assertThat(vectorIndex.laterFeature()).isEqualTo("vector indexes");

        String oneOfThree = "A path index binds an analyzer, makes its path sortable or is a vector index: it does " +
                            "one of the three";
        assertRefused(options("path", "a"), oneOfThree);
        assertRefused(options("path", "a", "sortable", "false"), oneOfThree);
        assertRefused(options("path", "a", "sortable", "true", "dimension", "3"), oneOfThree);
        assertRefused(options("path", "a", "index_analyzer", "standard", "sortable", "true"), oneOfThree);
        assertRefused(options("path", "a", "sortable", "yes"),
                      "The option sortable must be true or false, but is 'yes'");
        assertRefused(options("path", "a", "query_analyzer", "standard"),
                      "The option query_analyzer needs the option index_analyzer");
        assertRefused(options("path", "a", "index_analyzer", " "), "The option index_analyzer cannot be empty");
        assertRefused(options("path", "a.*", "sortable", "true"),
                      "Only a path index with an analyzer accepts a wildcard in its path");

        // a path index with an analyzer may have several paths, the others one
        Map<String, String> several = complete(options("path", "comments.*.text, labels.*",
                                                       "index_analyzer", "standard"),
                                               DEFAULTS);
        assertThat(several).containsEntry("path", "comments.*.text, labels.*");
        assertThat(IndexOptions.validate(several).path().normalized()).containsExactly("comments.*.text", "labels.*");
        assertRefused(options("path", "a, b", "sortable", "true"),
                      "A sortable path index or a vector index has one path, but the option path has 2");
        assertRefused(options("path", "a, b", "dimension", "3"),
                      "A sortable path index or a vector index has one path, but the option path has 2");
        assertRefused(options("path", "$lexical, a", "index_analyzer", "standard"),
                      "The option path accepts $lexical only as its only path");
        assertRefused(options("path", "$lexical", "sortable", "true"),
                      "The path $lexical is for a path index with an analyzer");
        assertRefused(options("path", "$vector", "index_analyzer", "standard"),
                      "The path $vector is for a vector index");
        assertRefused(options("path", "a", "similarity_function", "cosine"),
                      "The option similarity_function needs the option dimension");
        assertRefused(options("path", "a", "dimension", "0"), "The option dimension must be from 1 to");
        assertRefused(options("path", "a", "dimension", "3", "similarity_function", "manhattan"),
                      "The option similarity_function must be one of [cosine, dot_product, euclidean], but is " +
                      "'manhattan'");
        assertRefused(options("path", "a", "dimension", "3", "traversal_codes", "ram"),
                      "The option traversal_codes must be one of [disk, memory], but is 'ram'");
        assertRefused(options("path", "a", "dimension", "3", "code_bytes", "0"),
                      "The option code_bytes must be from 1 to");
        assertRefused(options("path", "a", "dimension", "3", "pq_code_bytes", "8"),
                      "Unknown option of a JSON index: pq_code_bytes");
        assertRefused(options("path", "a", "dimension", "3", "source_model", ""),
                      "The option source_model cannot be empty");

        // the path follows the limits of the document index
        DocumentLimits shallow = DocumentLimits.builder().maxDepth(1).build();
        assertThatThrownBy(() -> complete(options("path", "a.b", "sortable", "true"), shallow))
        .hasMessageContaining("more than max_depth (1)");
    }

    @Test
    public void testAnalyzersAreChecked()
    {
        assertRefused(options("path", "a", "index_analyzer", "nothing"),
                      "The option index_analyzer is not valid: Neither the name of an analyzer nor a JSON object");
        assertRefused(options("path", "a", "index_analyzer", "standard", "query_analyzer", "{}"),
                      "The option query_analyzer is not valid: An analyzer needs a tokenizer, a filter");
        String graph = "{\"tokenizer\":{\"name\":\"whitespace\"},\"filters\":[{\"name\":" +
                       "\"wordDelimiterGraph\",\"args\":{\"catenateAll\":\"1\"}}]}";
        assertRefused(options("path", "a", "index_analyzer", graph),
                      "The option index_analyzer is not valid: The filter wordDelimiterGraph of an index " +
                      "analyzer must be followed by the filter flattenGraph");
        assertRefused(options("path", "a", "index_analyzer", graph.replace("wordDelimiterGraph", "synonymGraph")),
                      "The option index_analyzer is not valid: The filter 'synonymGraph' is not one that a JSON " +
                      "index supports");
        // those of a query are refused for the texts that give a graph only
        complete(options("path", "a", "index_analyzer", "standard", "query_analyzer", graph), DEFAULTS);
    }

    @Test
    public void testOverlapsInAList()
    {
        assertRefused(options("path", "a, b.*, b.c", "index_analyzer", "standard"),
                      "The option path has the paths 'b.*' and 'b.c', which overlap: a value cannot be analyzed twice");
        assertRefused(options("path", "labels.*, labels", "index_analyzer", "standard"),
                      "The option path has the paths 'labels.*' and 'labels', which overlap");
        complete(options("path", "a, a.b.*, c.*.d", "index_analyzer", "standard"), DEFAULTS);
    }

    @Test
    public void testIdFormat()
    {
        Map<String, String> completed = complete(options(), DEFAULTS);
        assertThat(completed).doesNotContainKey("id_format");
        assertThat(IndexOptions.validate(completed).idFormat()).isEqualTo(IdFormat.CQL);

        completed = complete(options("id_format", "data_api"), DEFAULTS);
        assertThat(completed).containsEntry("id_format", "data_api");
        assertThat(IndexOptions.validate(completed).idFormat()).isEqualTo(IdFormat.DATA_API);

        for (String value : new String[]{ "", "cql", "DATA_API" })
            assertThatThrownBy(() -> complete(options("id_format", value), DEFAULTS))
            .isInstanceOf(InvalidRequestException.class).hasMessageContaining("id_format");
        assertThatThrownBy(() -> complete(options("path", "a", "id_format", "data_api"), DEFAULTS))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("id_format");
    }

    @Test
    public void testIndexedAndExcludedPaths()
    {
        Map<String, String> none = complete(options(), DEFAULTS);
        assertThat(none).doesNotContainKeys("indexed_paths", "excluded_paths");
        assertThat(IndexOptions.validate(none).indexedPaths()).isSameAs(IndexedPaths.EVERYTHING);
        // the default, in the form of the Data API
        Map<String, String> every = complete(options("indexed_paths", "*"), DEFAULTS);
        assertThat(every).doesNotContainKeys("indexed_paths", "excluded_paths");
        assertThat(IndexOptions.sameDefinition(none, every)).isTrue();

        Map<String, String> some = complete(options("indexed_paths", "_id,b.c, a", "sort_paths", "b.c.d",
                                                    "dedicated_paths", "a.x"), DEFAULTS);
        assertThat(some).containsEntry("indexed_paths", "_id, b.c, a");
        assertThat(isIndexed(some, "b.c.d")).isTrue();
        assertThat(isIndexed(some, "b")).isFalse();
        assertThat(IndexOptions.sameDefinition(some, none)).isFalse();
        assertThat(IndexOptions.sameDefinition(some, complete(options("indexed_paths", "a, b.c, _id", "sort_paths",
                                                                      "b.c.d", "dedicated_paths", "a.x"), DEFAULTS)))
        .isTrue();

        // a sort path may have excluded members
        Map<String, String> others = complete(options("excluded_paths", "b.c, a", "sort_paths", "b"), DEFAULTS);
        assertThat(others).containsEntry("excluded_paths", "b.c, a");
        assertThat(isIndexed(others, "b.c.d")).isFalse();
        assertThat(isIndexed(others, "b")).isTrue();
        assertThat(IndexOptions.sameDefinition(complete(options("excluded_paths", "a"), DEFAULTS),
                                               complete(options("indexed_paths", "a"), DEFAULTS))).isFalse();

        Map<String, String> nothing = complete(options("excluded_paths", "*"), DEFAULTS);
        assertThat(nothing).containsEntry("excluded_paths", "*");
        assertThat(isIndexed(nothing, "a")).isFalse();
        assertThat(isIndexed(nothing, "_id")).isTrue();
        assertThat(isIndexed(nothing, "$vector")).isTrue();

        assertRefused(options("indexed_paths", "a", "excluded_paths", "b"),
                      "An index has the option indexed_paths or the option excluded_paths, not both");
        assertRefused(options("indexed_paths", "*", "excluded_paths", "b"),
                      "An index has the option indexed_paths or the option excluded_paths, not both");
        for (String option : List.of("indexed_paths", "excluded_paths"))
        {
            for (String empty : List.of("", "  "))
                assertRefused(options(option, empty),
                              "The option " + option + " is empty, which is ambiguous: omit it to index " +
                              "every path, or use 'excluded_paths': '*' to index none");
            assertRefused(options(option, "a,"), "The option " + option + " has an empty entry");
        }
        assertRefused(options("excluded_paths", "a", "sort_paths", "b, a.c"),
                      "The option sort_paths has the path 'a.c', which the option excluded_paths leaves out of the " +
                      "index");
        assertRefused(options("indexed_paths", "a.b", "dedicated_paths", "a"),
                      "The option dedicated_paths has the path 'a', which the option indexed_paths leaves out of the " +
                      "index");
        assertRefused(options("excluded_paths", "a", "value_paths", "b, a.c"),
                      "The option value_paths has the path 'a.c', which the option excluded_paths leaves out of the " +
                      "index");
        assertRefused(options("indexed_paths", "a.b", "value_paths", "a"),
                      "The option value_paths has the path 'a', which the option indexed_paths leaves out of the " +
                      "index");
        complete(options("excluded_paths", "a.b", "value_paths", "a, c"), DEFAULTS);
        complete(options("indexed_paths", "a", "value_paths", "a.b"), DEFAULTS);
        assertRefused(options("path", "a", "sortable", "true", "excluded_paths", "b"),
                      "The option excluded_paths is an option of the document index, not of a path index");
    }

    private static boolean isIndexed(Map<String, String> options, String path)
    {
        return !IndexOptions.validate(options).indexedPaths().find(EscapedPaths.split(path)).isEmpty();
    }

    @Test
    public void testSameDefinition()
    {
        Map<String, String> first = complete(options("dedicated_paths", "a, b"), DEFAULTS);
        first.put("target", "doc");
        Map<String, String> second = complete(options("dedicated_paths", "b,a", "max_paths", "200"),
                                                           DEFAULTS);
        second.put("target", "doc");
        assertThat(first.get("nonce")).isNotEqualTo(second.get("nonce"));
        assertThat(IndexOptions.sameDefinition(first, second)).isTrue();

        Map<String, String> otherTarget = new HashMap<>(second);
        otherTarget.put("target", "other");
        assertThat(IndexOptions.sameDefinition(first, otherTarget)).isFalse();

        Map<String, String> otherLimit = complete(options("dedicated_paths", "a, b", "max_paths", "100"),
                                                               DEFAULTS);
        otherLimit.put("target", "doc");
        assertThat(IndexOptions.sameDefinition(first, otherLimit)).isFalse();

        Map<String, String> otherFormat = complete(options("dedicated_paths", "a, b", "id_format", "data_api"),
                                                   DEFAULTS);
        otherFormat.put("target", "doc");
        assertThat(IndexOptions.sameDefinition(first, otherFormat)).isFalse();
        assertThat(IndexOptions.sameDefinition(otherFormat, new HashMap<>(otherFormat))).isTrue();

        Map<String, String> path = complete(options("path", "a", "sortable", "true"), DEFAULTS);
        path.put("target", "doc");
        assertThat(IndexOptions.sameDefinition(first, path)).isFalse();
    }

    @Test
    public void testReadIgnoresWhatALaterReleaseAdds()
    {
        Map<String, String> options = complete(options(), DEFAULTS);
        options.put("max_something_new", "12");
        options.put("max_paths", "5000");
        IndexOptions read = IndexOptions.read(options);
        assertThat(read.number("max_paths")).isEqualTo(5000);
        // a later statement accepts them too, but not a new index
        assertThat(IndexOptions.validate(options).number("max_paths")).isEqualTo(5000);
        assertThatThrownBy(() -> complete(options, DEFAULTS))
        .hasMessage("Unknown option of a JSON index: max_something_new");
    }

    @Test
    public void testCodeType()
    {
        Map<String, String> absent = complete(options("path", "a", "dimension", "3"), DEFAULTS);
        assertThat(absent).doesNotContainKey("code_type");
        assertThat(IndexOptions.validate(absent).isVectorIndex()).isTrue();

        Map<String, String> pq = complete(options("path", "a", "dimension", "3", "code_type", "pq"), DEFAULTS);
        assertThat(pq).containsEntry("code_type", "pq");
        assertThat(IndexOptions.validate(pq).isVectorIndex()).isTrue();

        for (String other : new String[]{ "ash", "PQ", "" })
        {
            assertRefused(options("path", "a", "dimension", "3", "code_type", other),
                          "The option code_type must be one of [pq], but is '" + other + '\'');
        }
        assertRefused(options("path", "a", "sortable", "true", "code_type", "pq"),
                      "The option code_type needs the option dimension");
        assertRefused(options("code_type", "pq"), "The option code_type needs the option path");
    }

    private static void assertRefused(Map<String, String> options, String message)
    {
        assertThatThrownBy(() -> complete(options, DEFAULTS))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith(message);
    }
}
