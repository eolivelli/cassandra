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

import java.security.SecureRandom;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.engine.TextAnalyzer;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.utils.Hex;

import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_MAX_DEDICATED_PATHS;

/**
 * The options of a JSON index, frozen in the schema at {@code CREATE INDEX}: those that shape documents or
 * validation, on which every node must agree. An index without {@link #PATH} is the document index of its table;
 * one with it is a path index, which binds an analyzer to a path, makes a path sortable or is a vector index.
 * <p>
 * The default of an option never changes and its range never narrows: an option absent from the schema reads as its
 * default.
 */
public final class IndexOptions
{
    /** The creation nonce of the index: 32 lower-case hexadecimal digits, written at creation. */
    public static final String NONCE = "nonce";

    public static final String SORT_PATHS = "sort_paths";
    public static final String DEDICATED_PATHS = "dedicated_paths";
    /** The only paths that are indexed, or the only ones that are not: every path is without them. */
    public static final String INDEXED_PATHS = "indexed_paths";
    public static final String EXCLUDED_PATHS = "excluded_paths";
    /** What the partition key holds: absent for a value of its type, else {@link #DATA_API_IDS}. */
    public static final String ID_FORMAT = "id_format";
    private static final String DATA_API_IDS = "data_api";
    public static final String VALUE_PATHS = "value_paths";
    public static final String MAX_PATHS = "max_paths";
    public static final String MAX_EXACT_BYTES = "max_exact_bytes";
    public static final String SORT_KEY_BYTES = "sort_key_bytes";
    public static final String MAX_DOCUMENT_BYTES = "max_document_bytes";
    public static final String MAX_DEPTH = "max_depth";
    public static final String MAX_PROPERTIES = "max_properties";
    public static final String MAX_ARRAY_LENGTH = "max_array_length";
    public static final String MAX_PATH_LENGTH = "max_path_length";
    public static final String MAX_NUMBER_LENGTH = "max_number_length";
    public static final String MAX_INDEXED_VALUES = "max_indexed_values";
    public static final String MAX_PARSED_VALUES = "max_parsed_values";
    public static final String MAX_ANALYZED_TOKENS = "max_analyzed_tokens";

    public static final String PATH = "path";
    public static final String INDEX_ANALYZER = "index_analyzer";
    public static final String QUERY_ANALYZER = "query_analyzer";
    public static final String SORTABLE = "sortable";

    public static final String DIMENSION = "dimension";
    public static final String SIMILARITY_FUNCTION = "similarity_function";
    public static final String SOURCE_MODEL = "source_model";
    public static final String MAXIMUM_NODE_CONNECTIONS = "maximum_node_connections";
    public static final String CONSTRUCTION_BEAM_WIDTH = "construction_beam_width";
    public static final String CODE_TYPE = "code_type";
    public static final String CODE_BYTES = "code_bytes";
    public static final String TRAVERSAL_CODES = "traversal_codes";

    /** A table has at most this many sort paths, those of path indexes included. */
    public static final int MAX_SORT_PATHS = 64;
    public static final int MAX_VALUE_PATHS = 32;

    /** The options that the schema adds to every index, which the index class does not read. */
    private static final Set<String> SCHEMA_OPTIONS = Set.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME,
                                                             IndexTarget.TARGET_OPTION_NAME);

    /** The options of the document index that hold a number, with their defaults and ranges, in the order written. */
    private static final Map<String, Range> DOCUMENT_NUMBERS = documentNumbers();

    private static final Set<String> PATH_INDEX_OPTIONS = Set.of(PATH, INDEX_ANALYZER, QUERY_ANALYZER, SORTABLE,
                                                                 DIMENSION, SIMILARITY_FUNCTION, SOURCE_MODEL,
                                                                 MAXIMUM_NODE_CONNECTIONS, CONSTRUCTION_BEAM_WIDTH,
                                                                 CODE_TYPE, CODE_BYTES, TRAVERSAL_CODES);
    private static final Set<String> VECTOR_OPTIONS = Set.of(SIMILARITY_FUNCTION, SOURCE_MODEL,
                                                             MAXIMUM_NODE_CONNECTIONS, CONSTRUCTION_BEAM_WIDTH,
                                                             CODE_TYPE, CODE_BYTES, TRAVERSAL_CODES);
    private static final Set<String> SIMILARITY_FUNCTIONS = Set.of("cosine", "dot_product", "euclidean");
    private static final Set<String> CODE_TYPES = Set.of("pq");
    private static final Set<String> TRAVERSAL_CODES_VALUES = Set.of("memory", "disk");

    private static final SecureRandom NONCES = new SecureRandom();
    private static final int NONCE_BYTES = 16;

    private final String nonce;
    @Nullable
    private final PathList path;
    private final PathList sortPaths;
    private final PathList dedicatedPaths;
    private final PathList valuePaths;
    /** Of the lists of indexed and of excluded paths one at least is empty. */
    private final PathList indexedList;
    private final PathList excludedList;
    private final IndexedPaths indexedPaths;
    private final IdFormat idFormat;
    /** The numbers of {@link #DOCUMENT_NUMBERS}, all of them. */
    private final Map<String, Integer> numbers;
    @Nullable
    private final String indexAnalyzer;
    @Nullable
    private final String queryAnalyzer;
    private final boolean sortable;
    /** The vector options that are set, {@link #DIMENSION} included. */
    private final Map<String, String> vector;

    private IndexOptions(String nonce,
                         @Nullable PathList path,
                         PathList sortPaths,
                         PathList dedicatedPaths,
                         PathList valuePaths,
                         PathList indexedList,
                         PathList excludedList,
                         IdFormat idFormat,
                         Map<String, Integer> numbers,
                         @Nullable String indexAnalyzer,
                         @Nullable String queryAnalyzer,
                         boolean sortable,
                         Map<String, String> vector)
    {
        this.nonce = nonce;
        this.path = path;
        this.sortPaths = sortPaths;
        this.dedicatedPaths = dedicatedPaths;
        this.valuePaths = valuePaths;
        this.indexedList = indexedList;
        this.excludedList = excludedList;
        this.indexedPaths = indexedPaths(indexedList, excludedList);
        this.idFormat = idFormat;
        this.numbers = numbers;
        this.indexAnalyzer = indexAnalyzer;
        this.queryAnalyzer = queryAnalyzer;
        this.sortable = sortable;
        this.vector = vector;
    }

    private static IndexedPaths indexedPaths(PathList indexed, PathList excluded)
    {
        if (!indexed.isEmpty())
            return IndexedPaths.only(indexed.escaped());
        if (excluded.isEveryPath())
            return IndexedPaths.only(List.of());
        return excluded.isEmpty() ? IndexedPaths.EVERYTHING : IndexedPaths.allBut(excluded.escaped());
    }

    private static Map<String, Range> documentNumbers()
    {
        Map<String, Range> numbers = new LinkedHashMap<>();
        numbers.put(MAX_PATHS, new Range(200, 0, 1_000));
        numbers.put(MAX_EXACT_BYTES, new Range(1024, 64, 8_192));
        numbers.put(SORT_KEY_BYTES, new Range(256, 16, 1_024));
        numbers.put(MAX_DOCUMENT_BYTES, new Range(4_000_000, 1_000, 16_000_000));
        numbers.put(MAX_DEPTH, new Range(16, 1, 100));
        numbers.put(MAX_PROPERTIES, new Range(2_000, 1, 100_000));
        numbers.put(MAX_ARRAY_LENGTH, new Range(1_000, 1, 250_000));
        numbers.put(MAX_PATH_LENGTH, new Range(1_000, 1, 4_000));
        numbers.put(MAX_NUMBER_LENGTH, new Range(100, 25, 1_000));
        numbers.put(MAX_INDEXED_VALUES, new Range(10_000, 100, 250_000));
        numbers.put(MAX_PARSED_VALUES, new Range(100_000, 1_000, 250_000));
        numbers.put(MAX_ANALYZED_TOKENS, new Range(10_000, 100, 1_000_000));
        return Collections.unmodifiableMap(numbers);
    }

    /**
     * Validates the options of a {@code CREATE INDEX} statement and completes them: the defaults of the frozen options
     * of a document index, normalized path lists and numbers, and a new creation nonce, which replaces one given by
     * the statement (the output of {@code DESCRIBE} replayed after a drop must not name the files of the dropped
     * index).
     *
     * @param options the options of the statement, {@code class_name} included, which is returned unchanged
     * @param documentLimits the limits of the document index of the table, for a path index; the defaults if the
     * table has none
     * @param maxDedicatedPaths the most entries that {@link #DEDICATED_PATHS} may have
     * @throws InvalidRequestException if an option is unknown, malformed, out of its range or not accepted beside
     * another
     */
    public static Map<String, String> complete(Map<String, String> options,
                                               DocumentLimits documentLimits,
                                               int maxDedicatedPaths)
    {
        Map<String, String> withNewNonce = new HashMap<>(options);
        withNewNonce.put(NONCE, Hex.bytesToHex(newNonce()));
        IndexOptions parsed = parse(withNewNonce, documentLimits, true);
        if (parsed.dedicatedPaths.size() > maxDedicatedPaths)
        {
            String property = JSON_INDEX_MAX_DEDICATED_PATHS.getKey();
            throw new InvalidRequestException(String.format("The option %s has %d paths, more than %d, the value of " +
                                                            "the system property %s", DEDICATED_PATHS,
                                                            parsed.dedicatedPaths.size(), maxDedicatedPaths, property));
        }
        Map<String, String> completed = new TreeMap<>();
        for (String name : SCHEMA_OPTIONS)
        {
            if (options.containsKey(name))
                completed.put(name, options.get(name));
        }
        completed.putAll(parsed.toOptions());
        return completed;
    }

    /**
     * Parses the options of an index as the schema has them, when a later statement checks the schema: as
     * {@link #read} does, so that the options of a later release are accepted. The ranges and limits were checked
     * when the index was created and never narrow.
     *
     * @throws InvalidRequestException if a known option is malformed, or if the nonce is missing
     */
    public static IndexOptions validate(Map<String, String> options)
    {
        return read(options);
    }

    /**
     * Parses the options of an index found in the schema, which may have been created by a later release: options
     * unknown to this one are ignored, and ranges and limits are not checked.
     *
     * @throws InvalidRequestException if a known option is malformed, or if the nonce is missing
     */
    public static IndexOptions read(Map<String, String> options)
    {
        return parse(options, null, false);
    }

    /**
     * Tells whether an existing index and the one being created define the same index: their options but the nonce
     * are equal once completed, path lists compared as sets.
     */
    public static boolean sameDefinition(Map<String, String> existing, Map<String, String> created)
    {
        if (!Objects.equals(existing.get(IndexTarget.TARGET_OPTION_NAME), created.get(IndexTarget.TARGET_OPTION_NAME)))
            return false;
        try
        {
            return read(existing).sameDefinition(read(created));
        }
        catch (InvalidRequestException e)
        {
            return false;
        }
    }

    private boolean sameDefinition(IndexOptions other)
    {
        return Objects.equals(path, other.path)
               && sortPaths.equals(other.sortPaths)
               && dedicatedPaths.equals(other.dedicatedPaths)
               && valuePaths.equals(other.valuePaths)
               && indexedList.equals(other.indexedList)
               && excludedList.equals(other.excludedList)
               && idFormat == other.idFormat
               && numbers.equals(other.numbers)
               && Objects.equals(indexAnalyzer, other.indexAnalyzer)
               && Objects.equals(queryAnalyzer, other.queryAnalyzer)
               && sortable == other.sortable
               && vector.equals(other.vector);
    }

    private static IndexOptions parse(Map<String, String> options,
                                      @Nullable DocumentLimits documentLimits,
                                      boolean strict)
    {
        if (strict)
        {
            for (String name : options.keySet())
            {
                if (!SCHEMA_OPTIONS.contains(name) && !name.equals(NONCE) && !DOCUMENT_NUMBERS.containsKey(name)
                    && !name.equals(SORT_PATHS) && !name.equals(DEDICATED_PATHS) && !name.equals(VALUE_PATHS)
                    && !name.equals(INDEXED_PATHS) && !name.equals(EXCLUDED_PATHS) && !name.equals(ID_FORMAT)
                    && !PATH_INDEX_OPTIONS.contains(name))
                    throw new InvalidRequestException("Unknown option of a JSON index: " + name);
            }
        }

        // only complete writes a nonce: a definition without one would name no files of its own
        String nonce = options.get(NONCE);
        if (nonce == null)
            throw new InvalidRequestException("A JSON index must have the option " + NONCE);
        if (!isNonce(nonce))
            throw new InvalidRequestException("The option " + NONCE + " must be 32 lower-case hexadecimal digits");

        boolean pathIndex = options.containsKey(PATH);
        return pathIndex ? parsePathIndex(options, nonce, documentLimits, strict)
                         : parseDocumentIndex(options, nonce, strict);
    }

    private static IndexOptions parseDocumentIndex(Map<String, String> options, String nonce, boolean strict)
    {
        for (String name : PATH_INDEX_OPTIONS)
        {
            if (options.containsKey(name))
                throw new InvalidRequestException("The option " + name + " needs the option " + PATH);
        }

        Map<String, Integer> numbers = new LinkedHashMap<>();
        for (Map.Entry<String, Range> entry : DOCUMENT_NUMBERS.entrySet())
        {
            String name = entry.getKey();
            Range range = entry.getValue();
            String value = options.get(name);
            numbers.put(name, value == null ? range.defaultValue : parseInt(name, value, strict ? range : null));
        }
        if (strict)
        {
            int maxParsedValues = numbers.get(MAX_PARSED_VALUES);
            checkAtMostParsedValues(MAX_INDEXED_VALUES, numbers.get(MAX_INDEXED_VALUES), maxParsedValues);
            checkAtMostParsedValues(MAX_ARRAY_LENGTH, numbers.get(MAX_ARRAY_LENGTH), maxParsedValues);
        }

        int maxPathLength = strict ? numbers.get(MAX_PATH_LENGTH) : Integer.MAX_VALUE;
        int maxDepth = strict ? numbers.get(MAX_DEPTH) : Integer.MAX_VALUE;
        PathList sortPaths = pathList(options, SORT_PATHS, PathList.Kind.DECLARED, maxPathLength, maxDepth);
        PathList dedicatedPaths = pathList(options, DEDICATED_PATHS, PathList.Kind.DECLARED, maxPathLength, maxDepth);
        PathList valuePaths = pathList(options, VALUE_PATHS, PathList.Kind.DECLARED, maxPathLength, maxDepth);
        if (options.containsKey(INDEXED_PATHS) && options.containsKey(EXCLUDED_PATHS))
            throw new InvalidRequestException("An index has the option " + INDEXED_PATHS + " or the option " +
                                              EXCLUDED_PATHS + ", not both");
        PathList indexedList = pathList(options, INDEXED_PATHS, PathList.Kind.SCOPE, maxPathLength, maxDepth);
        // what an index without the option has
        if (indexedList.isEveryPath())
            indexedList = PathList.EMPTY;
        PathList excludedList = pathList(options, EXCLUDED_PATHS, PathList.Kind.SCOPE, maxPathLength, maxDepth);
        if (strict)
        {
            if (sortPaths.size() > MAX_SORT_PATHS)
                throw new InvalidRequestException("The option " + SORT_PATHS + " has " + sortPaths.size() +
                                                  " paths, more than " + MAX_SORT_PATHS);
            if (valuePaths.size() > MAX_VALUE_PATHS)
                throw new InvalidRequestException("The option " + VALUE_PATHS + " has " + valuePaths.size() +
                                                  " paths, more than " + MAX_VALUE_PATHS);
            for (String path : sortPaths.normalized())
            {
                if (dedicatedPaths.normalized().contains(path))
                    throw new InvalidRequestException("The path '" + path + "' is in both " + SORT_PATHS + " and " +
                                                      DEDICATED_PATHS + ": a sort path is already dedicated");
            }
        }
        IndexOptions parsed = new IndexOptions(nonce, null, sortPaths, dedicatedPaths, valuePaths, indexedList,
                                               excludedList, idFormat(options.get(ID_FORMAT)),
                                               Collections.unmodifiableMap(numbers), null, null, false,
                                               Collections.emptyMap());
        if (strict)
        {
            parsed.checkIndexed(SORT_PATHS, sortPaths);
            parsed.checkIndexed(DEDICATED_PATHS, dedicatedPaths);
            parsed.checkIndexed(VALUE_PATHS, valuePaths);
        }
        return parsed;
    }

    private static IndexOptions parsePathIndex(Map<String, String> options,
                                               String nonce,
                                               @Nullable DocumentLimits documentLimits,
                                               boolean strict)
    {
        for (String name : DOCUMENT_NUMBERS.keySet())
        {
            if (options.containsKey(name))
                throw new InvalidRequestException("The option " + name + " is an option of the document index, " +
                                                  "not of a path index");
        }
        for (String name : new String[]{ SORT_PATHS, DEDICATED_PATHS, VALUE_PATHS, INDEXED_PATHS, EXCLUDED_PATHS,
                                         ID_FORMAT })
        {
            if (options.containsKey(name))
                throw new InvalidRequestException("The option " + name + " is an option of the document index, " +
                                                  "not of a path index");
        }

        int maxPathLength = strict && documentLimits != null ? documentLimits.maxPathLength : Integer.MAX_VALUE;
        int maxDepth = strict && documentLimits != null ? documentLimits.maxDepth : Integer.MAX_VALUE;
        PathList path = PathList.parse(PATH, options.get(PATH), PathList.Kind.PATH_INDEX, maxPathLength, maxDepth);

        String indexAnalyzer = nonEmpty(options, INDEX_ANALYZER);
        String queryAnalyzer = nonEmpty(options, QUERY_ANALYZER);
        boolean sortable = parseBoolean(SORTABLE, options.get(SORTABLE));
        Map<String, String> vector = new TreeMap<>();
        if (options.containsKey(DIMENSION))
        {
            Range range = strict ? new Range(0, 1, Integer.MAX_VALUE) : null;
            int dimension = parseInt(DIMENSION, options.get(DIMENSION), range);
            vector.put(DIMENSION, String.valueOf(dimension));
        }
        for (String name : VECTOR_OPTIONS)
        {
            String value = options.get(name);
            if (value == null)
                continue;
            if (!vector.containsKey(DIMENSION))
                throw new InvalidRequestException("The option " + name + " needs the option " + DIMENSION);
            vector.put(name, vectorOption(name, value));
        }

        boolean analyzer = indexAnalyzer != null || queryAnalyzer != null;
        int kinds = (analyzer ? 1 : 0) + (sortable ? 1 : 0) + (vector.isEmpty() ? 0 : 1);
        if (kinds != 1)
            throw new InvalidRequestException("A path index binds an analyzer, makes its path sortable or is a " +
                                              "vector index: it does one of the three");
        if (queryAnalyzer != null && indexAnalyzer == null)
            throw new InvalidRequestException("The option " + QUERY_ANALYZER + " needs the option " + INDEX_ANALYZER);
        if (!analyzer && path.size() != 1)
            throw new InvalidRequestException("A sortable path index or a vector index has one path, but the " +
                                              "option " + PATH + " has " + path.size());
        if (path.escaped().contains(null) && !analyzer)
            throw new InvalidRequestException("Only a path index with an analyzer accepts a wildcard in its path");
        if (path.normalized().contains("$lexical") && !analyzer)
            throw new InvalidRequestException("The path $lexical is for a path index with an analyzer");
        if (path.normalized().contains("$vector") && vector.isEmpty())
            throw new InvalidRequestException("The path $vector is for a vector index");
        IndexOptions parsed = new IndexOptions(nonce, path, PathList.EMPTY, PathList.EMPTY, PathList.EMPTY,
                                               PathList.EMPTY, PathList.EMPTY, IdFormat.CQL, Collections.emptyMap(),
                                               indexAnalyzer, queryAnalyzer, sortable,
                                               Collections.unmodifiableMap(vector));
        if (strict && analyzer)
        {
            checkNoOverlap(path.entries());
            parsed.textIndex(path.toOption());
        }
        return parsed;
    }

    /**
     * No string of a document may be analyzed twice.
     */
    private static void checkNoOverlap(List<PathPattern> paths)
    {
        for (int i = 0; i < paths.size(); i++)
        {
            for (int j = i + 1; j < paths.size(); j++)
            {
                if (paths.get(i).overlaps(paths.get(j)))
                    throw new InvalidRequestException("The option " + PATH + " has the paths " +
                                                      EscapedPaths.quote(paths.get(i).normalized()) + " and " +
                                                      EscapedPaths.quote(paths.get(j).normalized()) + ", which " +
                                                      "overlap: a value cannot be analyzed twice");
            }
        }
    }

    /**
     * @return the value of a vector option in the form the schema keeps
     */
    private static String vectorOption(String name, String value)
    {
        switch (name)
        {
            case SIMILARITY_FUNCTION:
                checkOneOf(name, value, SIMILARITY_FUNCTIONS);
                return value;
            case CODE_TYPE:
                checkOneOf(name, value, CODE_TYPES);
                return value;
            case TRAVERSAL_CODES:
                checkOneOf(name, value, TRAVERSAL_CODES_VALUES);
                return value;
            case MAXIMUM_NODE_CONNECTIONS:
            case CONSTRUCTION_BEAM_WIDTH:
            case CODE_BYTES:
                return String.valueOf(parseInt(name, value, new Range(0, 1, Integer.MAX_VALUE)));
            default:
                if (value.isEmpty())
                    throw new InvalidRequestException("The option " + name + " cannot be empty");
                return value;
        }
    }

    private static void checkOneOf(String name, String value, Set<String> values)
    {
        if (!values.contains(value))
            throw new InvalidRequestException("The option " + name + " must be one of " + new TreeSet<>(values) +
                                              ", but is '" + value + '\'');
    }

    private static IdFormat idFormat(@Nullable String value)
    {
        if (value == null)
            return IdFormat.CQL;
        checkOneOf(ID_FORMAT, value, Set.of(DATA_API_IDS));
        return IdFormat.DATA_API;
    }

    private static PathList pathList(Map<String, String> options,
                                     String name,
                                     PathList.Kind kind,
                                     int maxPathLength,
                                     int maxDepth)
    {
        String value = options.get(name);
        return value == null ? PathList.EMPTY
                             : PathList.parse(name, value, kind, maxPathLength, maxDepth);
    }

    @Nullable
    private static String nonEmpty(Map<String, String> options, String name)
    {
        String value = options.get(name);
        if (value != null && value.trim().isEmpty())
            throw new InvalidRequestException("The option " + name + " cannot be empty");
        return value;
    }

    private static boolean parseBoolean(String name, @Nullable String value)
    {
        if (value == null || value.equals("false"))
            return false;
        if (value.equals("true"))
            return true;
        throw new InvalidRequestException("The option " + name + " must be true or false, but is '" + value + '\'');
    }

    private static int parseInt(String name, String value, @Nullable Range range)
    {
        int number;
        try
        {
            number = Integer.parseInt(value);
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException("The option " + name + " must be an integer, but is '" + value + '\'');
        }
        if (range != null && (number < range.min || number > range.max))
            throw new InvalidRequestException(String.format("The option %s must be from %d to %d, but is %d",
                                                            name, range.min, range.max, number));
        return number;
    }

    private static void checkAtMostParsedValues(String name, int value, int maxParsedValues)
    {
        if (value > maxParsedValues)
            throw new InvalidRequestException(String.format("The option %s (%d) must be at most %s (%d), which " +
                                                            "counts the same values", name, value, MAX_PARSED_VALUES,
                                                            maxParsedValues));
    }

    /**
     * @return whether the value has the form of a creation nonce
     */
    public static boolean isNonce(String value)
    {
        if (value.length() != 2 * NONCE_BYTES)
            return false;
        for (int i = 0; i < value.length(); i++)
        {
            char c = value.charAt(i);
            if ((c < '0' || c > '9') && (c < 'a' || c > 'f'))
                return false;
        }
        return true;
    }

    private static byte[] newNonce()
    {
        byte[] nonce = new byte[NONCE_BYTES];
        NONCES.nextBytes(nonce);
        return nonce;
    }

    /**
     * @return the options as the schema keeps them, without {@code class_name} and {@code target}: the nonce, the
     * frozen options of a document index with their defaults, and normalized path lists
     */
    private Map<String, String> toOptions()
    {
        Map<String, String> options = new TreeMap<>();
        options.put(NONCE, nonce);
        if (path == null)
        {
            for (Map.Entry<String, Integer> number : numbers.entrySet())
                options.put(number.getKey(), String.valueOf(number.getValue()));
            if (!sortPaths.isEmpty())
                options.put(SORT_PATHS, sortPaths.toOption());
            if (!dedicatedPaths.isEmpty())
                options.put(DEDICATED_PATHS, dedicatedPaths.toOption());
            if (!valuePaths.isEmpty())
                options.put(VALUE_PATHS, valuePaths.toOption());
            if (!indexedList.isEmpty())
                options.put(INDEXED_PATHS, indexedList.toOption());
            if (!excludedList.isEmpty())
                options.put(EXCLUDED_PATHS, excludedList.toOption());
            if (idFormat == IdFormat.DATA_API)
                options.put(ID_FORMAT, DATA_API_IDS);
            return options;
        }
        options.put(PATH, path.toOption());
        if (indexAnalyzer != null)
            options.put(INDEX_ANALYZER, indexAnalyzer);
        if (queryAnalyzer != null)
            options.put(QUERY_ANALYZER, queryAnalyzer);
        if (sortable)
            options.put(SORTABLE, "true");
        options.putAll(vector);
        return options;
    }

    public String nonce()
    {
        return nonce;
    }

    public boolean isDocumentIndex()
    {
        return path == null;
    }

    /**
     * @return the path of a path index, null for the document index
     */
    @Nullable
    public PathList path()
    {
        return path;
    }

    public PathList sortPaths()
    {
        return sortPaths;
    }

    public PathList dedicatedPaths()
    {
        return dedicatedPaths;
    }

    /**
     * @return the paths of the objects whose members can be found by their values alone
     */
    public PathList valuePaths()
    {
        return valuePaths;
    }

    /**
     * @return the paths of the documents that a document index has
     */
    public IndexedPaths indexedPaths()
    {
        return indexedPaths;
    }

    /**
     * Checks that a document index has the paths that another of its options, or a path index, needs.
     *
     * @param option the name of the option with the paths, for the message
     * @throws InvalidRequestException if the index does not have one of them, or nothing of one with wildcards
     */
    void checkIndexed(String option, PathList paths)
    {
        for (PathPattern path : paths.entries())
        {
            boolean isLeftOut = path.hasWildcard()
                                ? indexedPaths.coverage(path) == IndexedPaths.Coverage.NOTHING
                                : indexedPaths.find(EscapedPaths.split(path.escaped())).isEmpty();
            if (isLeftOut)
                throw new InvalidRequestException("The option " + option + " has the path " +
                                                  EscapedPaths.quote(path.hasWildcard() ? path.normalized()
                                                                                        : path.escaped()) +
                                                  ", which the option " + scopeOption() + " leaves out of the index");
        }
    }

    /**
     * @return the first path with wildcards of which a document index has only a part, null for none
     */
    @Nullable
    String partlyIndexed(PathList paths)
    {
        for (PathPattern path : paths.entries())
        {
            if (path.hasWildcard() && indexedPaths.coverage(path) == IndexedPaths.Coverage.PART)
                return path.normalized();
        }
        return null;
    }

    /** @return the option that leaves paths out of a document index */
    String scopeOption()
    {
        return indexedList.isEmpty() ? EXCLUDED_PATHS : INDEXED_PATHS;
    }

    public IdFormat idFormat()
    {
        return idFormat;
    }

    public boolean isSortable()
    {
        return sortable;
    }

    public boolean isVectorIndex()
    {
        return !vector.isEmpty();
    }

    public boolean hasAnalyzer()
    {
        return indexAnalyzer != null;
    }

    /**
     * Makes the analyzers of a path index that has them.
     *
     * @param name as for {@link TextIndex}
     * @throws InvalidRequestException if this release cannot
     */
    TextIndex textIndex(String name)
    {
        TextAnalyzer forDocuments = analyzer(INDEX_ANALYZER, indexAnalyzer);
        TextAnalyzer forQueries = queryAnalyzer == null ? forDocuments : analyzer(QUERY_ANALYZER, queryAnalyzer);
        return new TextIndex(name, nonce, path.entries(), forDocuments, forQueries);
    }

    private static TextAnalyzer analyzer(String option, String definition)
    {
        try
        {
            return option.equals(INDEX_ANALYZER) ? LuceneTextAnalyzer.forIndex(definition)
                                                 : LuceneTextAnalyzer.forQueries(definition);
        }
        catch (InvalidRequestException e)
        {
            throw new InvalidRequestException("The option " + option + " is not valid: " + e.getMessage(), e);
        }
    }

    /**
     * @return the limits on the documents of a document index
     * @throws IllegalStateException for a path index
     */
    public DocumentLimits limits()
    {
        checkDocumentIndex();
        return DocumentLimits.builder()
                             .maxDocumentBytes(numbers.get(MAX_DOCUMENT_BYTES))
                             .maxDepth(numbers.get(MAX_DEPTH))
                             .maxProperties(numbers.get(MAX_PROPERTIES))
                             .maxArrayLength(numbers.get(MAX_ARRAY_LENGTH))
                             .maxPathLength(numbers.get(MAX_PATH_LENGTH))
                             .maxNumberLength(numbers.get(MAX_NUMBER_LENGTH))
                             .maxIndexedValues(numbers.get(MAX_INDEXED_VALUES))
                             .maxParsedValues(numbers.get(MAX_PARSED_VALUES))
                             .build();
    }

    /**
     * @return the value of one of the numeric options of a document index, its default when it is not set
     */
    public int number(String name)
    {
        checkDocumentIndex();
        Integer value = numbers.get(name);
        if (value == null)
            throw new IllegalArgumentException("Not a numeric option: " + name);
        return value;
    }

    /**
     * @return the feature of a later release that the options use, or null if the first release has them all
     */
    @Nullable
    public String laterFeature()
    {
        return isVectorIndex() ? "vector indexes" : null;
    }

    private void checkDocumentIndex()
    {
        if (path != null)
            throw new IllegalStateException("A path index has no options of the document index");
    }

    private static final class Range
    {
        private final int defaultValue;
        private final int min;
        private final int max;

        private Range(int defaultValue, int min, int max)
        {
            this.defaultValue = defaultValue;
            this.min = min;
            this.max = max;
        }
    }
}
