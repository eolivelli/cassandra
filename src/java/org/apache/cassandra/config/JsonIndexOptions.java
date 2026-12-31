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

package org.apache.cassandra.config;

import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;

import com.google.common.math.LongMath;
import com.google.common.primitives.Ints;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.json.engine.AnalyzerKind;
import org.yaml.snakeyaml.introspector.Property;

/**
 * The node-wide settings of the JSON index, section {@code json_index} of {@code cassandra.yaml}.
 * <p>
 * The {@code volatile} settings can change at runtime, the others are read at startup. A setting that is {@code null}
 * until {@link #applyDefaults} runs has a default that depends on the node. The settings whose names end with
 * {@code _bytes} or {@code _ms} are plain numbers in that unit; percentages are whole numbers.
 */
public class JsonIndexOptions
{
    private static final Logger logger = LoggerFactory.getLogger(JsonIndexOptions.class);

    private static final long KIB = 1L << 10;
    private static final long MIB = 1L << 20;
    private static final long GIB = 1L << 30;

    private static final long MIN_FLUSH_WAIT_TIMEOUT_MS = 15_000;

    /** The values at {@link #keepStartValues}, by the name of the setting. */
    private Map<String, Object> startValues = Map.of();

    // ---- shards and write path ----

    /** Consent of the operator to {@code CREATE INDEX}, read by the coordinator of the statement only. */
    public volatile boolean allow_create = false;

    /** Starts the node with every JSON index disabled. */
    public boolean disabled_on_startup = false;

    /** Skips the validation of the documents, and the refusals under pressure, of the writes this node coordinates. */
    public volatile boolean skip_validation = false;

    public volatile DataStorageSpec.LongBytesBound shard_target_size = new DataStorageSpec.LongBytesBound("64GiB");
    public volatile long shard_target_documents = 200_000_000;

    /** Imbalance between data directories, in percent, above which a shard is relocated. */
    public volatile int shard_relocation_imbalance = 30;

    /** Default: one per 256 MiB of heap. */
    @Nullable
    public Integer max_shards_per_node;

    /** Default: half of {@link #queue_space} divided by 4 MiB, at most 32. */
    @Nullable
    public volatile Integer max_indexed_tables;
    public volatile int max_path_indexes_per_table = 32;

    /**
     * The names that the analyzers of a new index can have, with commas between them, in any case: built-in analyzers,
     * then the parts of a chain. Each is one of {@link AnalyzerKind#supported}, or the node does not start. Read by the
     * coordinator of {@code CREATE INDEX} only: an index keeps an analyzer whose name leaves the list.
     */
    public volatile String allowed_analyzers = "standard, simple, whitespace, stop, lowercase, keyword, english";
    public volatile String allowed_tokenizers = "standard, whitespace, keyword";
    public volatile String allowed_token_filters = "lowercase, stop, porterstem, asciifolding";
    public volatile String allowed_char_filters = "";

    /** Default: half of the cores, at least 2 and at most 32. */
    @Nullable
    public Integer indexer_threads;

    /** Default: the larger of twice the data directories and a quarter of the cores, at most 16. */
    @Nullable
    public Integer commit_threads;

    /** Memory of the live writes waiting for the indexer threads. Default: 1/32 of the heap, at most 2 GiB. */
    @Nullable
    public DataStorageSpec.LongBytesBound queue_space;

    /**
     * Heap of the parsed trees of the documents and of their descriptions, with the Lucene fields made of them, that
     * the indexer threads hold at once; the validation on the coordinator has as much of its own, for its trees.
     * Default: 30/1024 of the heap, at least 120 MiB.
     */
    @Nullable
    public DataStorageSpec.LongBytesBound parse_space;

    /** Pressure of a shard, in percent, above which a replica counts as overloaded. */
    public volatile int admission_high_mark = 60;

    /** How long a coordinator remembers the pressure that a replica reported. */
    public volatile DurationSpec.LongMillisecondsBound admission_pressure_ttl = new DurationSpec.LongMillisecondsBound("1s");

    /** Default: 1/128 of the heap. */
    @Nullable
    public DataStorageSpec.LongBytesBound refresh_queue_space;

    /** Percentage of the indexer time for refresh entries while live writes wait. */
    public volatile int refresh_share = 10;

    /** Shortest time between two flushes requested to close a gap. */
    public volatile DurationSpec.LongMillisecondsBound gap_flush_min_interval = new DurationSpec.LongMillisecondsBound("1m");

    /** Memory of the builds waiting for the indexer threads. Default: 1/32 of the heap. */
    @Nullable
    public DataStorageSpec.LongBytesBound build_queue_space;

    /** Percentage of the indexer time guaranteed to builds. */
    public volatile int build_share = 20;

    /** Indexing buffers of all the shards. Default: 1/16 of the heap. */
    @Nullable
    public DataStorageSpec.LongBytesBound indexing_buffer_space;

    /** Default: 1/64 of the heap. */
    @Nullable
    public DataStorageSpec.LongBytesBound version_map_space;

    /** Longest time a memtable flush waits for the index; at least 15 seconds. */
    public volatile DurationSpec.LongMillisecondsBound flush_wait_timeout = new DurationSpec.LongMillisecondsBound("30s");

    /** Time without progress after which a shard is failed. */
    public volatile DurationSpec.LongMillisecondsBound shard_stall_timeout = new DurationSpec.LongMillisecondsBound("120s");

    public volatile int shard_rebuild_max_attempts = 3;

    /** Wait before the first retry of the rebuild of a shard. */
    public volatile DurationSpec.LongMillisecondsBound shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("1m");

    /** Percentage of the table pending when the index is enabled above which the shards are rebuilt. */
    public volatile int enable_rebuild_percent = 50;

    /** Placeholders per shard above which the shard is rebuilt at startup. */
    public int max_startup_placeholders = 5_000_000;

    /**
     * Free space to keep in each data directory. {@link #applyDefaults} raises it to {@link #max_segment_size} times
     * {@link #merge_threads} when it is lower.
     * {@code null}: 5% of the disk of each directory but at most 100 GiB, and never less than that minimum.
     */
    @Nullable
    public volatile DataStorageSpec.LongBytesBound min_free_space;

    public DataStorageSpec.LongBytesBound journal_file_size = new DataStorageSpec.LongBytesBound("16MiB");

    /** How long the directories that the journal does not name are kept. */
    public volatile DurationSpec.LongMillisecondsBound orphan_retention = new DurationSpec.LongMillisecondsBound("1d");

    /** Percentage of {@code vm.max_map_count} that the index may use. */
    public volatile int max_mapped_files_percent = 80;

    /** Percentage of the node's token span not built yet above which the indexes of a table are not queryable. */
    public volatile int max_unindexed_percent = 25;

    public volatile int refresh_interval_ms = 1000;
    /** The changes of a shard, in bytes, below which it is refreshed after {@link #refresh_max_interval_ms} only. */
    public volatile long refresh_min_bytes = 0;
    public volatile int refresh_max_interval_ms = 5000;

    /**
     * How long after a request starts to wait for a refresh the shards that it waits for are refreshed. Default: 50, at
     * most {@link #refresh_interval_ms}.
     */
    @Nullable
    public volatile Integer refresh_wait_delay_ms;

    /** Requests that may wait for a refresh at once. */
    public volatile int refresh_wait_max_requests = 1024;

    /** How long the index keeps deletions, unless the {@code gc_grace_seconds} of the table is lower. */
    public volatile DurationSpec.LongSecondsBound index_gc_grace = new DurationSpec.LongSecondsBound("3h");

    public volatile DurationSpec.LongMillisecondsBound truncate_marker_timeout = new DurationSpec.LongMillisecondsBound("1h");

    // ---- merges, builds, purge ----

    /** Default: a quarter of the cores, at least 2 and at most 16. */
    @Nullable
    public Integer merge_threads;

    /**
     * Rate of the merges of each data directory. Default: 400 MiB/s, or 100 MiB/s when
     * {@link Config#disk_optimization_strategy} is {@code spinning}.
     */
    @Nullable
    public volatile DataRateSpec.LongBytesPerSecondBound merge_throughput;

    /** Percentage of {@link #merge_throughput} guaranteed to the merges of live indexing. */
    public volatile int merge_live_share = 60;

    /** Segments of a shard waiting for a merge above which builds, then writes, are slowed down; at least 30. */
    public volatile int max_merge_backlog_segments = 100;

    /** Default: 5 GiB, or 1 GiB when the heap is below 8 GiB. */
    @Nullable
    public DataStorageSpec.LongBytesBound max_segment_size;

    /** Percentage of deleted documents that a shard may keep, 5 to 50. */
    public volatile int deletes_percent_allowed = 20;

    /** Threads that scan the base table. Default: a quarter of the cores, at least 2 and at most 16. */
    @Nullable
    public Integer build_threads;

    /** Data scanned between two commits of a build. */
    public volatile long build_window_bytes = 2 * GIB;

    /** Longest time a first bootstrap waits for its index before the node joins; 0 is no wait. */
    public DurationSpec.LongSecondsBound bootstrap_index_wait = new DurationSpec.LongSecondsBound("0s");

    /**
     * Percentage of keys added by imports above which a range is not indexed until it is built. Up to 1024 keys never
     * make it so, unless those added are above the percentage in the whole table.
     */
    public volatile int large_import_percent = 1;

    /** As {@link #large_import_percent}, for the keys added by repairs. */
    public volatile int large_repair_percent = 10;

    public volatile DurationSpec.LongMillisecondsBound purge_interval = new DurationSpec.LongMillisecondsBound("10m");
    public volatile DurationSpec.LongMillisecondsBound purge_full_interval = new DurationSpec.LongMillisecondsBound("1d");

    /** Purgeable percentage of a segment that makes it a candidate for a merge. */
    public volatile int purge_merge_threshold_percent = 10;

    /** Jump of the clock above which the purge is suspended. */
    public volatile DurationSpec.LongMillisecondsBound purge_max_clock_jump = new DurationSpec.LongMillisecondsBound("10m");

    /** Reports the indexes as building during {@code nodetool rebuild}. */
    public volatile boolean rebuild_marks_index_building = false;

    // ---- queries ----

    /** At most 1,000. */
    public volatile int max_in_values = 100;

    /** At most 100. */
    public volatile int max_filter_properties = 64;

    /** At most 1,000. */
    public volatile int max_filter_objects = 256;
    public volatile int max_filter_depth = 16;

    /** Operators with a pattern in one filter: at most 16. */
    public volatile int max_filter_patterns = 4;

    /** Length of one pattern: at most 1,000. */
    public volatile int max_pattern_bytes = 256;

    /** Terms that the patterns of one request to a replica read in one shard: from 1 million to 100 million. */
    public volatile long max_pattern_terms = 10_000_000;

    /** Length above which an expression is cut in the audit log and in the table of the running queries. */
    public volatile int logged_expression_max_bytes = 1024;

    /** Range reads with a JSON filter that run at once. Default: half of {@link Config#concurrent_reads}. */
    @Nullable
    public volatile Integer filter_max_concurrent;

    /** Heap that one range read with a JSON filter keeps on a shard. Default: 64 MiB, at most 1/256 of the heap. */
    @Nullable
    public volatile DataStorageSpec.LongBytesBound filter_read_space;

    /** Documents visited by one request to a replica. */
    public volatile long max_docs_visited = 10_000_000;

    /** Candidates rejected by one request to a replica. */
    public volatile int max_rejected_candidates = 10_000;

    /** Rows that one request to a replica reads again from the base table. */
    public volatile int max_recheck_rows = 1000;

    /** Size of the documents that one request of a sort or a count to a replica reads again from the base table. */
    public volatile DataStorageSpec.LongBytesBound max_recheck_bytes = bytes(64 * MIB);

    /** Matching rows read by an aggregate. */
    public volatile int count_max_rows = 1000;

    /** Replicas that owe an answer to a query, up to which the ranges of a slow one are moved to others. */
    public volatile int search_max_moved = 2;

    /**
     * After how long a replica that was asked for some ranges first is slow while none has answered the statement: at
     * most a third of its timeout.
     */
    public volatile DurationSpec.LongMillisecondsBound search_move_after = new DurationSpec.LongMillisecondsBound("3s");

    /**
     * How long sorts and counts search other replicas than this node, when they can, after it was down and until its
     * hints are delivered. 0 searches it at once.
     */
    public volatile DurationSpec.LongMillisecondsBound search_returning_node_after =
        new DurationSpec.LongMillisecondsBound("1h");

    /** Largest number of keys read in one batch of completion reads. */
    public volatile int fetch_window = 128;

    /**
     * Memory of all the requests this node coordinates, and of the entries of the sorted searches it runs for any
     * coordinator. Default: 1/32 of the heap.
     */
    @Nullable
    public DataStorageSpec.LongBytesBound search_space;

    /** Memory of one coordinated request. Default: 64 MiB, at most a quarter of {@link #search_space}. */
    @Nullable
    public DataStorageSpec.LongBytesBound search_merge_space;

    /**
     * How long a query waits for its first reservation in {@link #search_space}, or a request of a sorted query for a
     * thread and a slot, before it is refused.
     */
    public volatile DurationSpec.LongMillisecondsBound search_queue_timeout =
        new DurationSpec.LongMillisecondsBound("250ms");

    /** Threads that run the requests of sorted queries. Default: half of the cores, at least 2 and at most 32. */
    @Nullable
    public Integer search_threads;

    /**
     * Requests for all the ranges of this node that run at once; one for a part of them counts as that part, at least
     * 1/8. Others wait for {@link #search_queue_timeout} at most. Default: twice {@link #search_threads}.
     */
    @Nullable
    public Integer search_max_concurrent;

    /** Largest sum of the {@code LIMIT} and the {@code skip} of a sorted query, and largest request to a replica. */
    public volatile int search_max_limit = 10_000;

    /**
     * Most words of the text of a sort by score, repeated ones included, as its analyzer gives them; the time of the
     * search grows with them. The value of the coordinator counts: the replicas accept 512, the most that it can be,
     * for which the memory of a search is planned.
     */
    public volatile int search_max_sort_words = 64;

    /**
     * Sorted queries that this node coordinates at once; each holds a thread of the client requests. Default: a quarter
     * of {@link Config#native_transport_max_threads}. With {@link #aggregation_max_statements} at most half of them.
     */
    @Nullable
    public volatile Integer search_max_statements;

    /**
     * Searches for a sorted query as many replicas of each row as its consistency level reads, for about that many
     * times the work. When false one is searched: a query at a quorum level can then miss a row that was acknowledged
     * at quorum until that replica has it indexed, also when it waits for a refresh.
     */
    public volatile boolean sort_searches_quorum = false;

    /**
     * Time that a {@code json_index_count} can take, in place of the timeout of a range read. That of the driver must
     * be as long.
     */
    public volatile DurationSpec.LongMillisecondsBound aggregation_timeout =
        new DurationSpec.LongMillisecondsBound("60s");

    /**
     * Statements with {@code json_index_count} that this node coordinates at once; each holds a thread of the client
     * requests. Default: 8, at most an eighth of {@link Config#native_transport_max_threads}. With
     * {@link #search_max_statements} at most half of these threads.
     */
    @Nullable
    public volatile Integer aggregation_max_statements;

    /** Requests of {@code json_index_count} that run at once, apart from {@link #search_max_concurrent}. */
    public volatile int aggregation_max_concurrent = 1;

    /** Requests of {@code json_index_count} that wait for {@link #aggregation_max_concurrent}; more are refused. */
    public volatile int aggregation_max_queued = 16;

    /** Serves filters from the replicas left when too few of them have a range indexed. */
    public volatile boolean degraded_index_reads = false;

    /** How long a coordinator remembers a range reported as not indexed or incomplete. */
    public volatile DurationSpec.LongMillisecondsBound range_status_ttl = new DurationSpec.LongMillisecondsBound("10s");

    /**
     * Size of the gossiped statuses of the indexes above which creating a JSON index is refused, and creating another
     * index gives a warning. The maximum is the longest value that nodes can gossip, see
     * {@link org.apache.cassandra.index.IndexStatusFormat}.
     */
    public volatile int gossip_status_max_bytes = (int) (24 * KIB);

    /**
     * Sets the settings that have no value to their defaults on this node, except {@link #min_free_space}, whose
     * default is different for each data directory. A lower {@link #min_free_space} than the node needs is raised.
     *
     * @param conf the configuration of the node, with its data directories set; a client has none
     * @param heap the maximum size of the heap in bytes
     * @param cores the number of processors
     */
    void applyDefaults(Config conf, long heap, int cores)
    {
        if (max_shards_per_node == null)
            max_shards_per_node = Ints.saturatedCast(heap / (256 * MIB));

        if (indexer_threads == null)
            indexer_threads = clamp(cores / 2, 2, 32);
        if (commit_threads == null)
            commit_threads = Math.min(16, Math.max(Math.max(1, conf.data_file_directories.length) * 2, cores / 4));
        if (merge_threads == null)
            merge_threads = clamp(cores / 4, 2, 16);
        if (build_threads == null)
            build_threads = clamp(cores / 4, 2, 16);

        if (queue_space == null)
            queue_space = bytes(Math.min(2 * GIB, heap / 32));
        if (parse_space == null)
            parse_space = bytes(Math.max(120 * MIB, heap / 1024 * 30));
        if (refresh_queue_space == null)
            refresh_queue_space = bytes(heap / 128);
        if (build_queue_space == null)
            build_queue_space = bytes(heap / 32);
        if (indexing_buffer_space == null)
            indexing_buffer_space = bytes(heap / 16);
        if (version_map_space == null)
            version_map_space = bytes(heap / 64);
        if (search_space == null)
            search_space = bytes(heap / 32);
        if (search_merge_space == null)
            search_merge_space = bytes(Math.min(64 * MIB, search_space.toBytes() / 4));

        if (refresh_wait_delay_ms == null)
            refresh_wait_delay_ms = Math.min(50, refresh_interval_ms);
        if (max_indexed_tables == null)
            max_indexed_tables = (int) Math.min(32, queue_space.toBytes() / 2 / (4 * MIB));

        if (max_segment_size == null)
            max_segment_size = bytes(heap < 8 * GIB ? GIB : 5 * GIB);
        if (merge_throughput == null)
            merge_throughput = new DataRateSpec.LongBytesPerSecondBound(conf.disk_optimization_strategy == Config.DiskOptimizationStrategy.spinning ? "100MiB/s" : "400MiB/s");

        if (search_threads == null)
            search_threads = clamp(cores / 2, 2, 32);
        if (search_max_concurrent == null)
            search_max_concurrent = Ints.saturatedCast(2L * search_threads);

        if (search_max_statements == null)
            search_max_statements = Math.max(1, conf.native_transport_max_threads / 4);
        if (aggregation_max_statements == null)
            aggregation_max_statements = clamp(conf.native_transport_max_threads / 8, 1, 8);
        lowerMaxStatements(conf.native_transport_max_threads);

        if (filter_max_concurrent == null)
            filter_max_concurrent = conf.concurrent_reads / 2;
        if (filter_read_space == null)
            filter_read_space = bytes(Math.min(64 * MIB, heap / 256));

        raiseMinFreeSpace();
    }

    /**
     * Keeps the values in force as those that the node started with. Not for a client, which has no use for them.
     */
    void keepStartValues()
    {
        startValues = values();
    }

    /**
     * @return the value that the node started with, {@code null} when the setting had none
     */
    @Nullable
    Object startValue(String name)
    {
        return startValues.get(name);
    }

    /**
     * @return the settings, by name
     */
    static Map<String, Property> properties()
    {
        return Properties.defaultLoader().getProperties(JsonIndexOptions.class);
    }

    /**
     * @return a copy of the values in force
     */
    JsonIndexOptions copy()
    {
        JsonIndexOptions copy = new JsonIndexOptions();
        for (Property property : properties().values())
            set(property, copy, property.get(this));
        return copy;
    }

    /**
     * Changes a setting while the node runs.
     */
    void set(Property property, @Nullable Object value)
    {
        set(property, this, value);
    }

    private static void set(Property property, JsonIndexOptions options, @Nullable Object value)
    {
        try
        {
            property.set(options, value);
        }
        catch (Exception e)
        {
            throw new IllegalStateException("json_index." + property.getName() + " cannot be changed", e);
        }
    }

    /**
     * Checks the values with one that was changed while the node runs. What {@link #applyDefaults} would correct at the
     * start is refused, when the change makes it so.
     *
     * @param name of the setting that was changed
     * @param before the values in force
     * @param threads {@link Config#native_transport_max_threads}
     */
    void validateChange(String name, JsonIndexOptions before, int threads)
    {
        validate();
        if (name.equals("min_free_space") && min_free_space != null && min_free_space.toBytes() < leastFreeSpace())
            throw invalid(name, "at least max_segment_size * merge_threads (" + bytes(leastFreeSpace()) + ')',
                          min_free_space);
        if ((search_max_statements > before.search_max_statements
             || aggregation_max_statements > before.aggregation_max_statements) && hasTooManyStatements(threads))
            throw invalid("search_max_statements", "with aggregation_max_statements at most half of " +
                                                   "native_transport_max_threads (" + threads + ')',
                          search_max_statements + " and " + aggregation_max_statements);
    }

    /**
     * Checks the values. {@link #applyDefaults} must have run.
     */
    void validate()
    {
        checkPositive("shard_target_size", shard_target_size);
        checkRange("shard_target_documents", shard_target_documents, 1, Long.MAX_VALUE);
        checkPercent("shard_relocation_imbalance", shard_relocation_imbalance);
        checkRange("max_shards_per_node", max_shards_per_node, 0, Integer.MAX_VALUE);
        checkRange("max_indexed_tables", max_indexed_tables, 0, Integer.MAX_VALUE);
        checkRange("max_path_indexes_per_table", max_path_indexes_per_table, 0, Integer.MAX_VALUE);
        checkNames(AnalyzerKind.ANALYZER, allowed_analyzers);
        checkNames(AnalyzerKind.TOKENIZER, allowed_tokenizers);
        checkNames(AnalyzerKind.TOKEN_FILTER, allowed_token_filters);
        checkNames(AnalyzerKind.CHAR_FILTER, allowed_char_filters);
        checkRange("indexer_threads", indexer_threads, 1, Integer.MAX_VALUE);
        checkRange("commit_threads", commit_threads, 1, Integer.MAX_VALUE);
        checkPositive("queue_space", queue_space);
        checkPositive("parse_space", parse_space);
        checkRange("admission_high_mark", admission_high_mark, 1, 100);
        checkPositive("refresh_queue_space", refresh_queue_space);
        checkPercent("refresh_share", refresh_share);
        checkPositive("build_queue_space", build_queue_space);
        checkPercent("build_share", build_share);
        checkPositive("indexing_buffer_space", indexing_buffer_space);
        checkPositive("version_map_space", version_map_space);
        if (flush_wait_timeout.toMilliseconds() < MIN_FLUSH_WAIT_TIMEOUT_MS)
            throw invalid("flush_wait_timeout", "at least 15s", flush_wait_timeout);
        checkPositive("shard_stall_timeout", shard_stall_timeout);
        checkRange("shard_rebuild_max_attempts", shard_rebuild_max_attempts, 0, Integer.MAX_VALUE);
        checkPercent("enable_rebuild_percent", enable_rebuild_percent);
        checkRange("max_startup_placeholders", max_startup_placeholders, 0, Integer.MAX_VALUE);
        checkPositive("journal_file_size", journal_file_size);
        checkPercent("max_mapped_files_percent", max_mapped_files_percent);
        checkPercent("max_unindexed_percent", max_unindexed_percent);
        checkRange("refresh_interval_ms", refresh_interval_ms, 1, Integer.MAX_VALUE);
        checkRange("refresh_min_bytes", refresh_min_bytes, 0, Long.MAX_VALUE);
        if (refresh_max_interval_ms < refresh_interval_ms)
            throw invalid("refresh_max_interval_ms", "at least refresh_interval_ms (" + refresh_interval_ms + ')', refresh_max_interval_ms);
        checkRange("refresh_wait_delay_ms", refresh_wait_delay_ms, 0, refresh_interval_ms);
        checkRange("refresh_wait_max_requests", refresh_wait_max_requests, 0, Integer.MAX_VALUE);

        checkRange("merge_threads", merge_threads, 1, Integer.MAX_VALUE);
        if (merge_throughput.toBytesPerSecond() <= 0)
            throw invalid("merge_throughput", "positive", merge_throughput);
        checkPercent("merge_live_share", merge_live_share);
        checkRange("max_merge_backlog_segments", max_merge_backlog_segments, 30, Integer.MAX_VALUE);
        checkPositive("max_segment_size", max_segment_size);
        checkRange("deletes_percent_allowed", deletes_percent_allowed, 5, 50);
        checkRange("build_threads", build_threads, 1, Integer.MAX_VALUE);
        checkRange("build_window_bytes", build_window_bytes, 1, Long.MAX_VALUE);
        checkPercent("large_import_percent", large_import_percent);
        checkPercent("large_repair_percent", large_repair_percent);
        checkPositive("purge_interval", purge_interval);
        checkPositive("purge_full_interval", purge_full_interval);
        checkPercent("purge_merge_threshold_percent", purge_merge_threshold_percent);
        checkPositive("purge_max_clock_jump", purge_max_clock_jump);

        checkRange("max_in_values", max_in_values, 1, 1000);
        checkRange("max_filter_properties", max_filter_properties, 1, 100);
        checkRange("max_filter_objects", max_filter_objects, 1, 1000);
        checkRange("max_filter_depth", max_filter_depth, 1, Integer.MAX_VALUE);
        checkRange("max_filter_patterns", max_filter_patterns, 1, 16);
        checkRange("max_pattern_bytes", max_pattern_bytes, 1, 1000);
        checkRange("max_pattern_terms", max_pattern_terms, 1_000_000, 100_000_000);
        checkRange("logged_expression_max_bytes", logged_expression_max_bytes, 0, Integer.MAX_VALUE);
        checkRange("filter_max_concurrent", filter_max_concurrent, 1, Integer.MAX_VALUE);
        checkPositive("filter_read_space", filter_read_space);
        checkRange("max_docs_visited", max_docs_visited, 1, Long.MAX_VALUE);
        checkRange("max_rejected_candidates", max_rejected_candidates, 1, Integer.MAX_VALUE);
        checkRange("max_recheck_rows", max_recheck_rows, 0, Integer.MAX_VALUE);
        checkPositive("max_recheck_bytes", max_recheck_bytes);
        checkRange("count_max_rows", count_max_rows, 1, Integer.MAX_VALUE);
        checkRange("search_max_moved", search_max_moved, 0, Integer.MAX_VALUE);
        checkPositive("search_move_after", search_move_after);
        checkRange("fetch_window", fetch_window, 1, Integer.MAX_VALUE);
        // the least that a read reserves
        if (search_space.toBytes() < 64 * 1024)
            throw invalid("search_space", "at least 64KiB", search_space);
        checkPositive("search_merge_space", search_merge_space);
        checkRange("search_threads", search_threads, 1, Integer.MAX_VALUE);
        checkRange("search_max_concurrent", search_max_concurrent, 1, Integer.MAX_VALUE);
        checkRange("search_max_limit", search_max_limit, 1, Integer.MAX_VALUE);
        checkRange("search_max_sort_words", search_max_sort_words, 1, 512);
        checkRange("search_max_statements", search_max_statements, 1, Integer.MAX_VALUE);
        checkPositive("aggregation_timeout", aggregation_timeout);
        checkRange("aggregation_max_statements", aggregation_max_statements, 1, Integer.MAX_VALUE);
        checkRange("aggregation_max_concurrent", aggregation_max_concurrent, 1, Integer.MAX_VALUE);
        checkRange("aggregation_max_queued", aggregation_max_queued, 0, Integer.MAX_VALUE);
        checkRange("gossip_status_max_bytes", gossip_status_max_bytes, 0, Short.MAX_VALUE);
    }

    /**
     * @return the settings that have a value
     */
    @Override
    public String toString()
    {
        return values().toString();
    }

    private Map<String, Object> values()
    {
        Map<String, Object> values = new TreeMap<>();
        for (Map.Entry<String, Property> entry : properties().entrySet())
        {
            Object value = entry.getValue().get(this);
            if (value != null)
                values.put(entry.getKey(), value);
        }
        return values;
    }

    /**
     * The minimum depends on the heap and the cores, so a value that is valid on one node must not stop another one.
     */
    private void raiseMinFreeSpace()
    {
        if (min_free_space == null)
            return;

        long minimum = leastFreeSpace();
        if (min_free_space.toBytes() >= minimum)
            return;

        DataStorageSpec.LongBytesBound raised = bytes(minimum);
        logger.warn("json_index.min_free_space of {} is lower than max_segment_size * merge_threads, using {}", min_free_space, raised);
        min_free_space = raised;
    }

    private long leastFreeSpace()
    {
        // a storage size is lower than Long.MAX_VALUE
        return Math.min(Long.MAX_VALUE - 1, LongMath.saturatedMultiply(max_segment_size.toBytes(), merge_threads));
    }

    /**
     * Each statement holds one of the threads, and half of them are for the other requests.
     */
    private void lowerMaxStatements(int threads)
    {
        if (!hasTooManyStatements(threads))
            return;
        // not below 1, though both are too many on a node with few threads
        int aggregations = Math.min(aggregation_max_statements, Math.max(1, threads / 8));
        int searches = Math.min(search_max_statements, Math.max(1, threads / 2 - aggregations));
        logger.warn("json_index.search_max_statements of {} and aggregation_max_statements of {} are more than half " +
                    "of native_transport_max_threads ({}), using {} and {}",
                    search_max_statements, aggregation_max_statements, threads, searches, aggregations);
        search_max_statements = searches;
        aggregation_max_statements = aggregations;
    }

    private boolean hasTooManyStatements(int threads)
    {
        return (long) search_max_statements + aggregation_max_statements > threads / 2;
    }

    private static int clamp(int value, int min, int max)
    {
        return Math.max(min, Math.min(max, value));
    }

    private static DataStorageSpec.LongBytesBound bytes(long bytes)
    {
        return new DataStorageSpec.LongBytesBound(bytes);
    }

    private static void checkNames(AnalyzerKind kind, String list)
    {
        for (String name : AnalyzerKind.names(list))
        {
            if (!kind.supported().contains(name))
                throw new ConfigurationException(String.format("json_index.%s has the name '%s', but a JSON index " +
                                                               "supports only %s", kind.setting(), name,
                                                               String.join(", ", kind.supported())), false);
        }
    }

    private static void checkPercent(String name, int value)
    {
        checkRange(name, value, 0, 100);
    }

    private static void checkPositive(String name, DataStorageSpec.LongBytesBound value)
    {
        if (value.toBytes() <= 0)
            throw invalid(name, "positive", value);
    }

    private static void checkPositive(String name, DurationSpec.LongMillisecondsBound value)
    {
        if (value.toMilliseconds() <= 0)
            throw invalid(name, "at least 1ms", value);
    }

    private static void checkRange(String name, long value, long min, long max)
    {
        if (value >= min && value <= max)
            return;

        boolean unbounded = max == Integer.MAX_VALUE || max == Long.MAX_VALUE;
        throw invalid(name, unbounded ? "at least " + min : "between " + min + " and " + max, value);
    }

    private static ConfigurationException invalid(String name, String expected, Object value)
    {
        return new ConfigurationException(String.format("json_index.%s must be %s, but was %s", name, expected, value), false);
    }
}
