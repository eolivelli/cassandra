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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.engine.AnalyzerKind;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.space.ParseBounds;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.JsonIndexVerbs;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * The rules of {@code CREATE INDEX}, {@code ALTER TABLE ... WITH} and {@code CREATE MATERIALIZED VIEW} that depend on
 * the node, the cluster or another object of the schema. They run on the coordinator of the statement only, under the
 * lock of the schema: they read the schema, the settings of this node and the releases that gossip knows, and wait
 * for nothing.
 */
public final class StatementRules
{
    /** Above this, the heap that indexing a document of {@code max_document_bytes} may take is worth a warning. */
    static final long LARGE_DOCUMENT_BOUND = 256_000_000L;
    /** Above {@code max_document_bytes}, in the share of {@code queue_space} that each indexed table is guaranteed. */
    public static final long QUEUE_SHARE_MARGIN = 128L << 10;
    /** The first major version of {@code storage_compatibility_mode} in which an index can be created. */
    private static final int MIN_STORAGE_MAJOR = 5;
    /**
     * The first release with the JSON index, which has its verbs too. It is the release of this branch until the first
     * release that ships the index, which fixes it for good. Every HCD 2 build gossips the same release, so the check
     * refuses older releases but cannot detect an HCD 2 build without the index: {@code json_index.allow_create} stays
     * false until every node has it.
     */
    @VisibleForTesting
    static final CassandraVersion FIRST_RELEASE = JsonIndexVerbs.FIRST_RELEASE;

    private StatementRules()
    {
    }

    /**
     * Checks a JSON index that {@code CREATE INDEX} is about to add, after the search for an equal index.
     *
     * @param index the new index, with its completed options
     * @throws InvalidRequestException if a rule refuses it
     */
    public static void validateCreateIndex(KeyspaceMetadata keyspace,
                                           TableMetadata table,
                                           IndexMetadata index,
                                           @Nullable ClientState state)
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        checkCluster(settings);

        // what this release can never accept is refused first
        IndexOptions options = IndexOptions.read(index.options);
        String feature = options.laterFeature();
        if (feature != null)
            throw new InvalidRequestException("This release of the JSON index does not support " + feature);
        checkAnalyzers(index, settings);

        if (keyspace.views.forTable(table.id).iterator().hasNext())
            throw new InvalidRequestException("A JSON index needs a table without materialized views");
        String memtable = TableRules.refusedMemtable(table);
        if (memtable != null)
            throw new InvalidRequestException(memtable);

        checkIndexesOfTable(table, index);

        if (options.isDocumentIndex())
            checkIndexedTables(table, options, settings);

        long definitions = TableIndexes.with(table, index).definitionsBytes();
        if (definitions > TableIndexes.MAX_DEFINITIONS_BYTES)
            throw new InvalidRequestException(String.format("The definitions of the JSON indexes of the table would " +
                                                            "take %d bytes, more than %d: use shorter names or " +
                                                            "options", definitions,
                                                            TableIndexes.MAX_DEFINITIONS_BYTES));

        if (options.isDocumentIndex())
        {
            warnOfGcGrace(table.params.gcGraceSeconds, table);
            warnOfLargeDocuments(TableIndexes.with(table, index), options);
        }
        else if (options.hasAnalyzer())
        {
            TableIndexes all = TableIndexes.with(table, index);
            IndexOptions documentIndex = all.options(all.documentIndex());
            warnOfPathsLeftOut(index, options, documentIndex);
            warnOfLargeDocuments(all, documentIndex);
        }
    }

    /**
     * Checks that {@code DROP INDEX} does not drop the document index of a table that has path indexes.
     *
     * @throws InvalidRequestException if it does
     */
    public static void validateDropIndex(TableMetadata table, IndexMetadata index)
    {
        TableIndexes indexes = TableIndexes.of(table);
        List<IndexMetadata> pathIndexes = indexes.pathIndexes();
        if (!index.equals(indexes.documentIndex()) || pathIndexes.isEmpty())
            return;
        List<String> names = new ArrayList<>(pathIndexes.size());
        for (IndexMetadata pathIndex : pathIndexes)
            names.add(pathIndex.name);
        throw new InvalidRequestException("The document index " + index.name + " cannot be dropped before the path " +
                                          "indexes of its table: " + String.join(", ", names));
    }

    /**
     * Checks a new index against the other JSON indexes of its table: one document index, the column, the number
     * and the paths of the path indexes, the sort and vector paths. {@link #validateCreateIndex} refuses the features
     * of later releases before it gets here.
     *
     * @throws InvalidRequestException if a rule refuses the index
     */
    @VisibleForTesting
    public static void checkIndexesOfTable(TableMetadata table, IndexMetadata index)
    {
        IndexOptions options = IndexOptions.read(index.options);
        TableIndexes existing = TableIndexes.of(table);
        if (options.isDocumentIndex())
        {
            if (existing.hasDocumentIndex())
                throw new InvalidRequestException("The table has the document index " + existing.documentIndex().name +
                                                  " already: a table has one document index, and path indexes");
        }
        else
        {
            checkPathIndex(table, index, existing, DatabaseDescriptor.getRawConfig().json_index);
        }
        checkSortAndVectorPaths(options, existing, TableIndexes.with(table, index));
    }

    private static void checkCluster(JsonIndexOptions settings)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (mode.isBefore(MIN_STORAGE_MAJOR))
            throw new InvalidRequestException("A JSON index cannot be created while storage_compatibility_mode is " +
                                              mode + ": move the cluster to UPGRADING or NONE first");

        CassandraVersion minimum = Gossiper.instance.getMinVersion();
        // also for a time after gossip has the release of every node, counted from the first question
        if (minimum == null || minimum.equals(CassandraVersion.NULL_VERSION))
            minimum = minimumRelease();
        if (!hasJsonIndex(minimum))
            throw new InvalidRequestException("A JSON index cannot be created while a node runs the release " +
                                              minimum + ": the first release with the JSON index is " + FIRST_RELEASE);

        if (!settings.allow_create)
            throw new InvalidRequestException("A JSON index can be created only once json_index.allow_create is " +
                                              "true on the coordinator of the statement");

        if (CassandraRelevantProperties.CUSTOM_INDEX_BUILD_DECIDER.getString() != null)
            throw new InvalidRequestException("A JSON index cannot be created with a custom index build decider (" +
                                              CassandraRelevantProperties.CUSTOM_INDEX_BUILD_DECIDER.getKey() + ')');
    }

    /**
     * Checks that the settings of this node allow the names in the analyzers of a new index. Nothing looks at them for
     * an index that exists.
     */
    private static void checkAnalyzers(IndexMetadata index, JsonIndexOptions settings)
    {
        for (String option : new String[]{ IndexOptions.INDEX_ANALYZER, IndexOptions.QUERY_ANALYZER })
        {
            String definition = index.options.get(option);
            if (definition == null)
                continue;
            Map<AnalyzerKind, List<String>> names = LuceneTextAnalyzer.names(definition);
            checkAnalyzerNames(option, names, AnalyzerKind.ANALYZER, settings.allowed_analyzers);
            checkAnalyzerNames(option, names, AnalyzerKind.TOKENIZER, settings.allowed_tokenizers);
            checkAnalyzerNames(option, names, AnalyzerKind.TOKEN_FILTER, settings.allowed_token_filters);
            checkAnalyzerNames(option, names, AnalyzerKind.CHAR_FILTER, settings.allowed_char_filters);
        }
    }

    private static void checkAnalyzerNames(String option,
                                           Map<AnalyzerKind, List<String>> names,
                                           AnalyzerKind kind,
                                           String setting)
    {
        Set<String> allowed = AnalyzerKind.names(setting);
        for (String name : names.getOrDefault(kind, List.of()))
        {
            if (!allowed.contains(name))
                throw new InvalidRequestException("The " + kind.description() + " '" + name + "' of the option " +
                                                  option + " is not allowed: json_index." + kind.setting() +
                                                  " on the coordinator of the statement has " +
                                                  (allowed.isEmpty() ? "no name" : String.join(", ", allowed)));
        }
    }

    /**
     * @return the oldest release that gossip knows of the nodes of the cluster, those that are down included
     * @throws InvalidRequestException if it does not know that of a node
     */
    private static CassandraVersion minimumRelease()
    {
        Gossiper gossiper = Gossiper.instance;
        CassandraVersion minimum = SystemKeyspace.CURRENT_VERSION;
        Set<InetAddressAndPort> nodes = new HashSet<>(gossiper.getEndpoints());
        // a member of the ring that gossip has not heard of
        nodes.addAll(StorageService.instance.getTokenMetadata().getAllMembers());
        nodes.remove(FBUtilities.getBroadcastAddressAndPort());
        for (InetAddressAndPort node : nodes)
        {
            EndpointState state = gossiper.getEndpointStateForEndpoint(node);
            // it has left or was removed
            if (state != null && gossiper.isDeadState(state))
                continue;
            CassandraVersion release = state == null ? null : gossiper.getReleaseVersion(node);
            if (release == null)
                throw new InvalidRequestException("A JSON index cannot be created now: gossip does not know the " +
                                                  "release of the node " + node + ": retry once this node has heard " +
                                                  "of it, or run the statement on another node");
            if (release.compareTo(minimum) < 0)
                minimum = release;
        }
        return minimum;
    }

    /**
     * @param release the lowest one of the cluster. A node of Apache Cassandra with a higher number is not seen: a
     * cluster of both is not supported
     * @return whether a node of this release has the JSON index; a pre-release of the first release has it, a release
     * of Apache Cassandra does not
     */
    @VisibleForTesting
    static boolean hasJsonIndex(CassandraVersion release)
    {
        return JsonIndexVerbs.areInRelease(release);
    }

    private static void checkPathIndex(TableMetadata table,
                                       IndexMetadata index,
                                       TableIndexes existing,
                                       JsonIndexOptions settings)
    {
        IndexMetadata document = existing.documentIndex();
        if (document == null)
            throw new InvalidRequestException("A path index needs the document index of the table, which must be " +
                                              "created first");
        if (!document.options.get("target").equals(index.options.get("target")))
            throw new InvalidRequestException("A path index must be on the column of the document index " +
                                              document.name);
        IndexOptions options = IndexOptions.read(index.options);
        existing.options(document).checkIndexed(IndexOptions.PATH, options.path());
        IndexMetadata overlapping = options.hasAnalyzer() ? existing.withPathOf(options.path()) : null;
        if (overlapping != null)
            throw new InvalidRequestException("The index " + overlapping.name + " analyzes the values at '" +
                                              overlapping.options.get(IndexOptions.PATH) + "', which overlap '" +
                                              options.path().toOption() + "': a value cannot be analyzed twice");
        int pathIndexes = existing.pathIndexes().size();
        if (pathIndexes + 1 > settings.max_path_indexes_per_table)
            throw new InvalidRequestException(String.format("The table has %d path indexes: " +
                                                            "json_index.max_path_indexes_per_table (%d) allows no more",
                                                            pathIndexes, settings.max_path_indexes_per_table));
    }

    /**
     * Checks that the index makes no path both a sort path and the path of a vector index, whichever comes first, nor
     * declares a sort path twice, and that the table keeps at most {@link IndexOptions#MAX_SORT_PATHS} sort paths.
     */
    private static void checkSortAndVectorPaths(IndexOptions options, TableIndexes existing, TableIndexes all)
    {
        List<String> sortPaths = new ArrayList<>(options.sortPaths().normalized());
        if (options.isSortable())
            sortPaths.add(options.path().normalized().iterator().next());
        for (String path : sortPaths)
        {
            if (existing.vectorPaths().containsKey(path))
                throw new InvalidRequestException("The path '" + path + "' is the path of the vector index " +
                                                  existing.vectorPaths().get(path).name + ": it cannot be a sort path");
            if (existing.sortPaths().containsKey(path))
                throw new InvalidRequestException("The path '" + path + "' is a sort path already, of the index " +
                                                  existing.sortPaths().get(path).name);
        }
        if (options.isVectorIndex())
        {
            String path = options.path().normalized().iterator().next();
            if (existing.sortPaths().containsKey(path))
                throw new InvalidRequestException("The path '" + path + "' is a sort path of the index " +
                                                  existing.sortPaths().get(path).name + ": it cannot be the path of " +
                                                  "a vector index");
        }
        if (all.sortPaths().size() > IndexOptions.MAX_SORT_PATHS)
            throw new InvalidRequestException(String.format("The table would have %d sort paths, more than %d",
                                                            all.sortPaths().size(), IndexOptions.MAX_SORT_PATHS));
    }

    /**
     * Checks {@code max_indexed_tables}, and that the shares of {@code queue_space} that the indexed tables are
     * guaranteed fit in half of it.
     */
    private static void checkIndexedTables(TableMetadata table, IndexOptions options, JsonIndexOptions settings)
    {
        List<Long> guaranteed = new ArrayList<>();
        for (KeyspaceMetadata keyspace : Schema.instance.distributedKeyspaces())
        {
            for (TableMetadata other : keyspace.tables)
            {
                TableIndexes indexes = TableIndexes.of(other);
                if (!other.id.equals(table.id) && indexes.hasDocumentIndex())
                    guaranteed.add(indexes.documentLimits().maxDocumentBytes + QUEUE_SHARE_MARGIN);
            }
        }
        if (guaranteed.size() + 1 > settings.max_indexed_tables)
            throw new InvalidRequestException(String.format("The cluster has %d tables with a JSON index: " +
                                                            "json_index.max_indexed_tables (%d) allows no more",
                                                            guaranteed.size(), settings.max_indexed_tables));

        guaranteed.add(options.limits().maxDocumentBytes + QUEUE_SHARE_MARGIN);
        long half = settings.queue_space.toBytes() / 2;
        long equalShare = half / guaranteed.size();
        long total = 0;
        for (long floor : guaranteed)
            total += Math.max(equalShare, floor);
        if (total > half)
            throw new InvalidRequestException(String.format("The %d tables with a JSON index would be guaranteed %d " +
                                                            "bytes of json_index.queue_space, more than half of it " +
                                                            "(%d): raise queue_space or lower max_document_bytes",
                                                            guaranteed.size(), total, half));
    }

    /**
     * Checks that {@code CREATE MATERIALIZED VIEW} does not add a view to a table with a JSON index.
     */
    public static void validateCreateView(TableMetadata table)
    {
        throw new InvalidRequestException("The table " + table + " has a JSON index: it cannot have a materialized " +
                                          "view");
    }

    /**
     * Checks the options that {@code ALTER TABLE ... WITH} changes: it refuses a memtable type or an encrypting
     * compressor that the index does not admit, but only when the statement changes them, and warns when it lowers
     * {@code gc_grace_seconds} below the hint window.
     *
     * @param warn whether to give the warnings, which one index of the table gives
     */
    public static void validateAlterTable(TableMetadata current, TableMetadata updated, boolean warn)
    {
        if (!current.params.memtable.equals(updated.params.memtable))
        {
            String memtable = TableRules.refusedMemtable(updated);
            if (memtable != null)
                throw new InvalidRequestException(memtable);
        }
        if (!current.params.compression.equals(updated.params.compression))
        {
            String compressor = TableRules.encryptingCompressor(updated);
            if (compressor != null)
                throw new InvalidRequestException(TableRules.encrypted(compressor));
        }
        if (warn && updated.params.gcGraceSeconds < current.params.gcGraceSeconds)
            warnOfGcGrace(updated.params.gcGraceSeconds, updated);
    }

    private static void warnOfGcGrace(int gcGraceSeconds, TableMetadata table)
    {
        long hintWindowMillis = DatabaseDescriptor.getMaxHintWindow();
        if (gcGraceSeconds * 1000L < hintWindowMillis)
            ClientWarn.instance.warn(String.format("gc_grace_seconds of %s (%d s) is below max_hint_window (%d s): " +
                                                   "a hint older than it is not applied, so a write that a replica " +
                                                   "missed may stay missing there, in the table and in its JSON " +
                                                   "index, until read repair or repair",
                                                   table, gcGraceSeconds,
                                                   TimeUnit.MILLISECONDS.toSeconds(hintWindowMillis)));
    }

    private static void warnOfPathsLeftOut(IndexMetadata index, IndexOptions options, IndexOptions documentIndex)
    {
        String path = documentIndex.partlyIndexed(options.path());
        if (path != null)
            ClientWarn.instance.warn("The index " + index.name + " has only a part of the values at '" + path +
                                     "': the option " + documentIndex.scopeOption() + " of the document index " +
                                     "leaves out the others, which $match does not find");
    }

    private static void warnOfLargeDocuments(TableIndexes indexes, IndexOptions options)
    {
        int documentBytes = options.number(IndexOptions.MAX_DOCUMENT_BYTES);
        int parsedValues = options.number(IndexOptions.MAX_PARSED_VALUES);
        int indexedValues = options.number(IndexOptions.MAX_INDEXED_VALUES);
        List<TextIndex> analyzers = new ArrayList<>();
        for (IndexMetadata index : indexes.textIndexes())
            analyzers.add(indexes.options(index).textIndex(index.name));
        long bound = ParseBounds.NODE.tree(documentBytes, parsedValues)
                     + ParseBounds.NODE.description(documentBytes, indexedValues, parsedValues,
                                                    IndexOptions.MAX_SORT_PATHS)
                     + DocumentSettings.analysisBound(documentBytes, analyzers,
                                                      options.number(IndexOptions.MAX_ANALYZED_TOKENS));
        if (bound <= LARGE_DOCUMENT_BOUND)
            return;
        String others = analyzers.isEmpty() ? " or max_indexed_values" : ", max_indexed_values or max_analyzed_tokens";
        ClientWarn.instance.warn(String.format("With these limits indexing one document can take up to %d MiB of " +
                                               "heap; lower max_document_bytes, max_parsed_values%s to reduce it",
                                               bound >> 20, others));
    }
}
