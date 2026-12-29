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

package org.apache.cassandra.index.json.status;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.virtual.AbstractVirtualTable;
import org.apache.cassandra.db.virtual.SimpleDataSet;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.BuildProgress;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.lifecycle.LiveShards;
import org.apache.cassandra.index.json.read.AwaitedHints;
import org.apache.cassandra.index.json.read.UnbuiltTokens;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The virtual table {@code json_index_status}: whether each JSON index can be queried on this node and why not, and
 * what this node knows of the others. It reads only what the node has in memory.
 */
public final class IndexStatusTable extends AbstractVirtualTable
{
    public static final String NAME = "json_index_status";

    private static final String KEYSPACE_NAME = "keyspace_name";
    private static final String TABLE_NAME = "table_name";
    private static final String INDEX_NAME = "index_name";
    private static final String KIND = "kind";
    private static final String PATH = "path";
    private static final String OPTIONS = "options";
    private static final String STATE = "state";
    private static final String REASON = "reason";
    private static final String QUERYABLE = "queryable";
    private static final String PROGRESS = "progress";
    private static final String PENDING_RANGES = "pending_ranges";
    private static final String INCOMPLETE_RANGES = "incomplete_ranges";
    private static final String PLACEHOLDERS = "placeholders";
    private static final String NODES = "nodes";

    private static final String BUILT = "built";
    private static final String BUILDING = "building";
    private static final String FAILED = "failed";
    private static final String STOPPED = "stopped";
    private static final String READS_DISABLED = "reads disabled";
    private static final String UNKNOWN = "unknown";
    private static final String DOWN = "down";

    public IndexStatusTable(String keyspace)
    {
        super(TableMetadata.builder(keyspace, NAME)
                           .comment("JSON indexes: their state on this node, and on the others as this one knows it")
                           .kind(TableMetadata.Kind.VIRTUAL)
                           .partitioner(new LocalPartitioner(CompositeType.getInstance(UTF8Type.instance,
                                                                                       UTF8Type.instance)))
                           .addPartitionKeyColumn(KEYSPACE_NAME, UTF8Type.instance)
                           .addPartitionKeyColumn(TABLE_NAME, UTF8Type.instance)
                           .addClusteringColumn(INDEX_NAME, UTF8Type.instance)
                           .addRegularColumn(KIND, UTF8Type.instance)
                           .addRegularColumn(PATH, UTF8Type.instance)
                           .addRegularColumn(OPTIONS, MapType.getInstance(UTF8Type.instance, UTF8Type.instance, false))
                           .addRegularColumn(STATE, UTF8Type.instance)
                           .addRegularColumn(REASON, UTF8Type.instance)
                           .addRegularColumn(QUERYABLE, BooleanType.instance)
                           .addRegularColumn(PROGRESS, Int32Type.instance)
                           .addRegularColumn(PENDING_RANGES, Int32Type.instance)
                           .addRegularColumn(INCOMPLETE_RANGES, Int32Type.instance)
                           .addRegularColumn(PLACEHOLDERS, LongType.instance)
                           .addRegularColumn(NODES, MapType.getInstance(UTF8Type.instance, UTF8Type.instance, false))
                           .build());
    }

    @Override
    public DataSet data()
    {
        SimpleDataSet rows = new SimpleDataSet(metadata());
        for (String name : Schema.instance.getUserKeyspaces())
        {
            Keyspace keyspace = Schema.instance.getKeyspaceInstance(name);
            // null when it is dropped meanwhile
            if (keyspace == null)
                continue;
            for (ColumnFamilyStore table : keyspace.getColumnFamilyStores())
                addIndexes(rows, table);
        }
        return rows;
    }

    @Override
    public DataSet data(DecoratedKey partitionKey)
    {
        SimpleDataSet rows = new SimpleDataSet(metadata());
        ByteBuffer[] names = ((CompositeType) metadata().partitionKeyType).split(partitionKey.getKey());
        TableMetadata table = Schema.instance.getTableMetadata(UTF8Type.instance.compose(names[0]),
                                                               UTF8Type.instance.compose(names[1]));
        ColumnFamilyStore store = table == null ? null : ColumnFamilyStore.getIfExists(table.id);
        if (store != null)
            addIndexes(rows, store);
        return rows;
    }

    private static void addIndexes(SimpleDataSet rows, ColumnFamilyStore table)
    {
        for (Map<String, Object> index : indexes(table))
        {
            rows.row(table.getKeyspaceName(), table.name, index.remove(INDEX_NAME));
            index.forEach(rows::column);
        }
    }

    /**
     * @return the name and the regular columns of each JSON index of the table, in the order of the columns
     */
    static List<Map<String, Object>> indexes(ColumnFamilyStore table)
    {
        List<Map<String, Object>> indexes = new ArrayList<>();
        JsonIndex documents = null;
        for (Index index : table.indexManager.listIndexes())
        {
            if (index instanceof JsonIndex && ((JsonIndex) index).lifecycle().view().handlesDocuments())
                documents = (JsonIndex) index;
        }
        for (Index index : table.indexManager.listIndexes())
        {
            if (index instanceof JsonIndex)
                indexes.add(columns(table, (JsonIndex) index, documents));
        }
        return indexes;
    }

    /**
     * @param index the document index of the table
     * @return its state on this node, with the reason if there is one; null when it can be queried
     */
    @Nullable
    static String whyNotQueryable(ColumnFamilyStore table, JsonIndex index)
    {
        Map<String, Object> columns = columns(table, index, index);
        if ((Boolean) columns.get(QUERYABLE))
            return null;
        Object reason = columns.get(REASON);
        return reason == null ? (String) columns.get(STATE) : columns.get(STATE) + ": " + reason;
    }

    /**
     * @param documents the document index of the table, null when it has none
     */
    private static Map<String, Object> columns(ColumnFamilyStore table, JsonIndex index, @Nullable JsonIndex documents)
    {
        String name = index.getIndexMetadata().name;
        Map<String, String> options = new HashMap<>(index.getIndexMetadata().options);
        options.remove(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
        options.remove(IndexTarget.TARGET_OPTION_NAME);
        String path = options.get(IndexOptions.PATH);
        // the shards of the table are not those of an index that is not its document index
        boolean hasShards = documents != null && (path != null || index == documents);
        LiveShards shards = hasShards ? documents.lifecycle().shards() : null;
        BuildProgress builds = null;
        if (shards != null)
            builds = path == null ? shards.builds().progress() : shards.pathBuilds();

        // read before the reasons: what a status that changes meanwhile leaves is a reason too many, not one too few
        boolean built = table.indexManager.isIndexQueryable(index);
        boolean queryable = built && documents != null && table.indexManager.isIndexQueryable(documents);
        String failure = index.status().failure();
        String readsDisabled = index.status().readsDisabled();
        IndexOptions known = index.lifecycle().view().options();
        String laterFeature = known == null ? null : known.laterFeature();
        String state;
        String reason = null;
        if (built)
            state = BUILT;
        else if (failure != null)
            state = FAILED;
        else if (readsDisabled != null)
            state = READS_DISABLED;
        else if (builds != null && builds.isStopped())
            state = STOPPED;
        else if (builds != null && builds.failure() != null)
            state = FAILED;
        else
            state = BUILDING;

        // a build of what a node has received can fail beside an index that is built
        if (!built && failure != null)
            reason = failure;
        else if (laterFeature != null)
            reason = "This release does not support " + laterFeature + ", and never builds the index";
        else if (path != null && built && !queryable)
            reason = "The document index of the table cannot be queried";
        else if (path != null && built)
            reason = null;
        else if (builds != null && builds.isStopped())
            reason = "The build was stopped: nodetool rebuild_index starts it again";
        else if (builds != null && builds.failure() != null)
            reason = "The last build failed, and is tried again before any other, so rows received since wait too: " +
                     builds.failure();
        else if ((built || path == null && readsDisabled != null) && shards != null && shards.lossesReason() != null)
            reason = shards.lossesReason();
        else if (built && shards != null && shards.hasRangesWithoutABuild())
            reason = "No build of some of the rows received runs or is asked for now, as after a stream or an " +
                     "import that failed: nodetool rebuild_index builds them";
        // with what else keeps it from serving, once they are enabled
        if (!built && readsDisabled != null)
        {
            if (failure != null)
                reason = failure + "; " + readsDisabled;
            else
                reason = reason == null ? readsDisabled : readsDisabled + ". " + reason;
        }

        Long awaitsHintsSince = AwaitedHints.ofNodeSince(table.keyspace);
        if (reason == null && queryable && awaitsHintsSince != null)
            reason = "Awaits hints since " + Instant.ofEpochMilli(awaitsHintsSince) + ": sorts and counts search " +
                     "other replicas, if any, until they are delivered, for " +
                     "json_index.search_returning_node_after at most" + undeliveredHints();

        UnbuiltTokens unbuilt = shards == null ? null : shards.unbuilt();
        Map<String, Object> columns = new LinkedHashMap<>();
        columns.put(INDEX_NAME, name);
        columns.put(KIND, path == null ? "document" : "path");
        columns.put(PATH, path);
        columns.put(OPTIONS, options);
        columns.put(STATE, state);
        columns.put(REASON, reason);
        columns.put(QUERYABLE, queryable);
        columns.put(PROGRESS, builds == null || path != null && built ? null : builds.percent());
        columns.put(PENDING_RANGES, unbuilt == null ? null : unbuilt.notIndexed().intervals().size());
        columns.put(INCOMPLETE_RANGES, unbuilt == null ? null : unbuilt.incomplete().intervals().size());
        columns.put(PLACEHOLDERS, shards == null ? null : shards.placeholders());
        columns.put(NODES, nodes(table.getKeyspaceName(), name));
        return columns;
    }

    private static String undeliveredHints()
    {
        Set<InetAddressAndPort> paused = AwaitedHints.pausedHolders();
        Set<InetAddressAndPort> down = AwaitedHints.downHolders();
        return (paused.isEmpty() ? "" : ". The delivery is paused, until nodetool resumehandoff, on " + paused) +
               (down.isEmpty() ? "" : ". These nodes can hold some and are down: " + down);
    }

    /**
     * @return the state of the index on each node of the ring, as they tell it in gossip
     */
    private static Map<String, String> nodes(String keyspace, String index)
    {
        Map<String, String> states = new TreeMap<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        for (InetAddressAndPort node : StorageService.instance.getTokenMetadata().getAllEndpoints())
        {
            if (!node.equals(local))
                states.put(node.getHostAddressAndPort(), isAlive(node) ? state(node, keyspace, index) : DOWN);
        }
        states.put(local.getHostAddressAndPort(), state(local, keyspace, index));
        return states;
    }

    private static boolean isAlive(InetAddressAndPort node)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(node);
        return state != null && state.isAlive();
    }

    private static String state(InetAddressAndPort node, String keyspace, String index)
    {
        switch (IndexStatusManager.instance.getIndexStatus(node, keyspace, index))
        {
            case BUILD_SUCCEEDED:
                return BUILT;
            case FULL_REBUILD_STARTED:
                return BUILDING;
            case BUILD_FAILED:
                return FAILED;
            default:
                return UNKNOWN;
        }
    }
}
