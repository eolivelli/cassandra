/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * Handles the status of an index across the ring, updating the status per index and endpoint
 * in a per-endpoint map.
 * <p>
 * Peer status changes are recieved via the {@link StorageService} {@link org.apache.cassandra.gms.IEndpointStateChangeSubscriber}.
 * <p>
 * Local status changes are propagated to the {@link Gossiper} using an async executor.
 */
public class IndexStatusManager
{
    private static final Logger logger = LoggerFactory.getLogger(IndexStatusManager.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1L, TimeUnit.HOURS);

    /** The status with the longest name. */
    private static final Index.Status LONGEST_STATUS = Index.Status.FULL_REBUILD_STARTED;

    public static final IndexStatusManager instance = new IndexStatusManager();

    // executes index status propagation task asynchronously to avoid potential deadlock on SIM
    private final ExecutorPlus statusPropagationExecutor = executorFactory().withJmxInternal()
                                                                            .sequential("StatusPropagationExecutor");

    /**
     * A map of per-endpoint index statuses: the key of inner map is the identifier "keyspace.index"
     */
    public final Map<InetAddressAndPort, Map<String, Index.Status>> peerIndexStatus = new HashMap<>();

    /**
     * The identifiers "keyspace.index" of the local indexes that reported their status. The status map has only names,
     * and the indexes cannot be looked up while publishing, which happens also while the keyspaces are being opened.
     */
    private final Set<String> selfReported = new HashSet<>();

    private volatile int omittedStatuses;

    private volatile boolean statusSent = true;

    /** The last value submitted to the gossiper. */
    @Nullable
    private String lastSubmitted;

    /**
     * The next {@link #checkStatusSize}, or null when the last statuses serialized for gossip were complete, or when no
     * local index manages its own build status.
     */
    @Nullable
    private ScheduledFuture<?> sizeCheck;

    private IndexStatusManager() {}

    /**
     * Remove endpoints whose indexes are not queryable for the specified {@link Index.QueryPlan}.
     *
     * @param liveEndpoints current live endpoints where non-queryable endpoints will be removed
     * @param keyspace to be queried
     * @param indexQueryPlan index query plan used in the read command
     * @param level consistency level of read command
     */
    public <E extends Endpoints<E>> E filterForQuery(E liveEndpoints, Keyspace keyspace, Index.QueryPlan indexQueryPlan, ConsistencyLevel level)
    {
        // UNKNOWN states are rare: transient ones, of a few replicas at any time (see CASSANDRA-19400), and those of
        // indexes left out of the statuses of a node because these are too long to be gossiped
        Set<Replica> queryableNonSucceeded = new HashSet<>(4);

        Map<InetAddressAndPort, Index.Status> indexStatusMap = new HashMap<>();

        E queryableEndpoints = liveEndpoints.filter(replica -> {

            boolean allBuilt = true;
            for (Index index : indexQueryPlan.getIndexes())
            {
                Index.Status status = getIndexStatus(replica.endpoint(), keyspace.getName(), index.getIndexMetadata().name);
                if (!index.isQueryable(status))
                {
                    indexStatusMap.put(replica.endpoint(), status);
                    return false;
                }

                if (status != Index.Status.BUILD_SUCCEEDED)
                    allBuilt = false;
            }

            if (!allBuilt)
                queryableNonSucceeded.add(replica);

            return true;
        });

        // deprioritize replicas with queryable but non-succeeded indexes
        if (!queryableNonSucceeded.isEmpty() && queryableNonSucceeded.size() != queryableEndpoints.size())
            queryableEndpoints = queryableEndpoints.sorted(Comparator.comparingInt(e -> queryableNonSucceeded.contains(e) ? 1 : -1));

        int initial = liveEndpoints.size();
        int filtered = queryableEndpoints.size();

        // Throw ReadFailureException if read request cannot satisfy Consistency Level due to non-queryable indexes.
        // It is to provide a better UX, compared to throwing UnavailableException when the nodes are actually alive.
        if (initial != filtered)
        {
            int required = level.blockFor(keyspace.getReplicationStrategy());
            if (required <= initial && required > filtered)
            {
                Map<InetAddressAndPort, RequestFailureReason> failureReasons = new HashMap<>();
                liveEndpoints.without(queryableEndpoints.endpoints())
//                             .forEach(replica -> failureReasons.put(replica.endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE));
                             .forEach(replica -> {
                                 Index.Status status = indexStatusMap.get(replica.endpoint());
                                 if (status == Index.Status.FULL_REBUILD_STARTED)
                                     failureReasons.put(replica.endpoint(), RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
                                 else
                                     failureReasons.put(replica.endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE);
                             });

                throw new ReadFailureException(level, filtered, required, false, failureReasons);
            }
        }

        return queryableEndpoints;
    }

    /**
     * Recieve a new index status map from a peer. This will include the status for all the indexes on the peer.
     *
     * @param endpoint the {@link InetAddressAndPort} the index status map is coming from
     * @param versionedValue the {@link VersionedValue} containing the index status map
     */
    public synchronized void receivePeerIndexStatus(InetAddressAndPort endpoint, VersionedValue versionedValue)
    {
        try
        {
            if (versionedValue == null)
                return;
            if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
                return;

            Map<String, Index.Status> indexStatusMap = IndexStatusFormat.fromSerializedFormat(versionedValue.value);

            Map<String, Index.Status> oldStatus = peerIndexStatus.put(endpoint, indexStatusMap);
            Map<String, Index.Status> updated = updatedIndexStatuses(oldStatus, indexStatusMap);
            Set<String> removed = removedIndexStatuses(oldStatus, indexStatusMap);
            if (!updated.isEmpty() || !removed.isEmpty())
                logger.debug("Received index status for peer {}:\n    Updated: {}\n    Removed: {}",
                             endpoint, updated, removed);
        }
        catch (Exception e)
        {
            logger.error("Unable to parse index status: {}", e.getMessage());
        }
    }

    /**
     * {@linkplain #propagateLocalIndexStatus Propagates} the status of an index that
     * {@linkplain Index#managesOwnBuildStatus() manages its own build status}. While the statuses of this node are too
     * long to be gossiped, the entries of such indexes that are built are left out.
     */
    synchronized void propagateReportedIndexStatus(String keyspace, String index, Index.Status status)
    {
        selfReported.add(identifier(keyspace, index));
        propagateLocalIndexStatus(keyspace, index, status);
    }

    /**
     * Propagate a new index status to the ring. The new index status is added to the current index status map
     * and the whole map is sent to the ring as a {@link VersionedValue}.
     *
     * @param keyspace the keyspace name for the index
     * @param index the index name
     * @param status the new {@link Index.Status}
     */
    public synchronized void propagateLocalIndexStatus(String keyspace, String index, Index.Status status)
    {
        Map<String, Index.Status> statusMap = peerIndexStatus.computeIfAbsent(FBUtilities.getBroadcastAddressAndPort(),
                                                                              k -> new HashMap<>());
        String keyspaceIndex = identifier(keyspace, index);

        if (status == Index.Status.DROPPED)
        {
            statusMap.remove(keyspaceIndex);
            selfReported.remove(keyspaceIndex);
        }
        else
        {
            statusMap.put(keyspaceIndex, status);
        }

        publish(statusMap, false);
    }

    /**
     * The statuses of the local indexes for the gossip state that this node starts with, so that the peers replace
     * those of before the restart in the same step in which they see it restarted. The minimum version of the cluster
     * is not known yet, so the value is in the legacy format, unless the compact one is forced.
     *
     * @return null if no index of this node {@linkplain Index#managesOwnBuildStatus() manages its own build status},
     * or if the value cannot be computed or is too long to be gossiped also without the built indexes that do
     */
    @Nullable
    public VersionedValue initialLocalIndexStatus()
    {
        try
        {
            if (!hasIndexWithOwnBuildStatus())
                return null;

            String serialized;
            synchronized (this)
            {
                serialized = serializeForGossip(null, localIndexStatus());
            }
            return serialized == null ? null : StorageService.instance.valueFactory.indexStatus(serialized);
        }
        catch (Exception e)
        {
            logger.warn("The first gossip state has no index status", e);
            return null;
        }
    }

    /**
     * Sends the statuses of the local indexes to the ring, for the changes made while the gossiper was not enabled.
     * Does nothing if no index of this node {@linkplain Index#managesOwnBuildStatus() manages its own build status},
     * also when the last one was dropped meanwhile: the peers keep the status of the dropped index until the next
     * change. A value too long to be gossiped is not sent.
     */
    public void publishLocalIndexStatus()
    {
        try
        {
            boolean needed = hasIndexWithOwnBuildStatus();
            synchronized (this)
            {
                if (needed)
                    publish(localIndexStatus(), true);
                else if (selfReported.isEmpty())
                    resetSizeState();
            }
        }
        catch (Exception e)
        {
            logger.warn("Unable to publish the index status", e);
        }
    }

    private Map<String, Index.Status> localIndexStatus()
    {
        return peerIndexStatus.getOrDefault(FBUtilities.getBroadcastAddressAndPort(), Collections.emptyMap());
    }

    /**
     * Publishes again the statuses of the local indexes, if what fits has changed: the compact format is used only once
     * the minimum version of the cluster is known, a minute after the start. Runs every minute, only while the statuses
     * are not sent, or not all of them.
     */
    @VisibleForTesting
    void checkStatusSize()
    {
        boolean needed = true;
        try
        {
            needed = hasIndexWithOwnBuildStatus();
        }
        catch (Exception e)
        {
            logger.warn("Unable to look for the indexes that manage their own build status", e);
        }

        synchronized (this)
        {
            // there may be a newer one, if this one started while it was cancelled
            cancelSizeCheck();
            // an index can be created, and report its status, after the search above
            if (!needed && selfReported.isEmpty() || !Gossiper.instance.isEnabled())
                return;

            try
            {
                String serialized = serializeForGossip(Gossiper.instance.getMinVersion(), localIndexStatus());
                if (serialized != null && !serialized.equals(lastSubmitted))
                    submit(serialized);
            }
            catch (Exception e)
            {
                logger.warn("Unable to check the size of the index status", e);
            }
            finally
            {
                scheduleSizeCheck();
            }
        }
    }

    private void scheduleSizeCheck()
    {
        if (statusSent && omittedStatuses == 0)
            cancelSizeCheck();
        else if (sizeCheck == null && !ScheduledExecutors.optionalTasks.isShutdown())
            sizeCheck = ScheduledExecutors.optionalTasks.schedule(this::checkStatusSize, 1, TimeUnit.MINUTES);
    }

    /**
     * Called when gossip stops. {@link #publishLocalIndexStatus()} schedules the check again when it starts.
     */
    public synchronized void cancelSizeCheck()
    {
        if (sizeCheck != null)
            sizeCheck.cancel(false);
        sizeCheck = null;
    }

    @VisibleForTesting
    @Nullable
    public synchronized ScheduledFuture<?> sizeCheck()
    {
        return sizeCheck;
    }

    private static boolean hasIndexWithOwnBuildStatus()
    {
        for (String name : Schema.instance.getKeyspaces())
        {
            // opens nothing: the keyspace may be dropped meanwhile
            Keyspace keyspace = Schema.instance.getKeyspaceInstance(name);
            if (keyspace == null)
                continue;

            for (ColumnFamilyStore cfs : keyspace.getColumnFamilyStores())
            {
                for (Index index : cfs.indexManager.listIndexes())
                {
                    if (index.managesOwnBuildStatus())
                        return true;
                }
            }
        }
        return false;
    }

    /**
     * @param onlyIfItFits whether not to send a value too long to be gossiped, also when no index reported its status
     */
    private void publish(Map<String, Index.Status> statusMap, boolean onlyIfItFits)
    {
        try
        {
            // Don't try and propagate if the gossiper isn't enabled. This is primarily for tests where the
            // Gossiper has not been started. If we attempt to propagate when not started an exception is
            // logged and this causes a number of dtests to fail.
            if (Gossiper.instance.isEnabled())
            {
                CassandraVersion minVersion = Gossiper.instance.getMinVersion();
                if (onlyIfItFits || !selfReported.isEmpty())
                {
                    String serialized = serializeForGossip(minVersion, statusMap);
                    if (serialized != null)
                        submit(serialized);
                    scheduleSizeCheck();
                }
                else
                {
                    resetSizeState();
                    submit(IndexStatusFormat.toSerializedFormat(minVersion, statusMap));
                }
            }
        }
        catch (Exception e)
        {
            logger.warn("Unable to propagate index status: {}", e.getMessage());
        }
    }

    private void resetSizeState()
    {
        omittedStatuses = 0;
        statusSent = true;
        cancelSizeCheck();
    }

    private void submit(String serialized)
    {
        lastSubmitted = serialized;
        statusPropagationExecutor.submit(() -> {
            // schedule gossiper update asynchronously to avoid potential deadlock when another thread is holding
            // gossiper taskLock.
            VersionedValue value = StorageService.instance.valueFactory.indexStatus(serialized);
            Gossiper.instance.addLocalApplicationState(ApplicationState.INDEX_STATUS, value);
        });
    }

    /**
     * Serializes the statuses of the local indexes. If they are too long to be gossiped, entries of built indexes that
     * report their own status are left out, in the order of their names: the peers read a missing entry as
     * {@link Index.Status#UNKNOWN}, which such an index accepts by default, and prefer the other replicas.
     *
     * @return null if the statuses are too long also without these entries
     */
    @Nullable
    private String serializeForGossip(@Nullable CassandraVersion minVersion, Map<String, Index.Status> statusMap)
    {
        String complete = IndexStatusFormat.toSerializedFormat(minVersion, statusMap);
        if (IndexStatusFormat.fitsInGossip(complete))
        {
            omittedStatuses = 0;
            statusSent = true;
            return complete;
        }

        List<String> built = new ArrayList<>();
        for (String index : selfReported)
        {
            if (statusMap.get(index) == Index.Status.BUILD_SUCCEEDED)
                built.add(index);
        }
        Collections.sort(built);

        String shortest = IndexStatusFormat.toSerializedFormat(minVersion, without(built, statusMap));
        if (!IndexStatusFormat.fitsInGossip(shortest))
        {
            statusSent = false;
            noSpamLogger.error("The index status is too long to be gossiped: {} bytes, {} without the {} built " +
                               "indexes that can be left out, and the limit is {}. It is not sent, and the other " +
                               "nodes keep the last one they received until this node sends one that fits. Drop " +
                               "unused indexes.",
                               TypeSizes.encodedUTF8Length(complete), TypeSizes.encodedUTF8Length(shortest),
                               built.size(), IndexStatusFormat.MAX_GOSSIP_VALUE_LENGTH);
            return null;
        }

        // the value is too long without the first tooFew entries, and fits without the first omitted ones
        int tooFew = 0;
        int omitted = built.size();
        while (omitted - tooFew > 1)
        {
            int middle = (tooFew + omitted) >>> 1;
            Map<String, Index.Status> kept = without(built.subList(0, middle), statusMap);
            if (IndexStatusFormat.fitsInGossip(IndexStatusFormat.toSerializedFormat(minVersion, kept)))
                omitted = middle;
            else
                tooFew = middle;
        }

        omittedStatuses = omitted;
        statusSent = true;
        noSpamLogger.warn("The index status is too long to be gossiped: {} bytes, and the limit is {}. It is sent " +
                          "without {} built indexes, and the other nodes prefer other replicas to query them. Drop " +
                          "unused indexes.",
                          TypeSizes.encodedUTF8Length(complete), IndexStatusFormat.MAX_GOSSIP_VALUE_LENGTH, omitted);
        return IndexStatusFormat.toSerializedFormat(minVersion, without(built.subList(0, omitted), statusMap));
    }

    private static Map<String, Index.Status> without(List<String> indexes, Map<String, Index.Status> statusMap)
    {
        Map<String, Index.Status> kept = new HashMap<>(statusMap);
        for (String index : indexes)
            kept.remove(index);
        return kept;
    }

    /**
     * @return how many built indexes are left out of the last gossiped statuses of this node, because of their size. It
     * does not change while the statuses are not sent at all, see {@link #isStatusSent()}
     */
    public int getOmittedStatuses()
    {
        return omittedStatuses;
    }

    /**
     * @return false while the statuses of this node are too long to be sent also without the entries that can be left
     * out, so that the other nodes have older ones, or none
     */
    public boolean isStatusSent()
    {
        return statusSent;
    }

    /**
     * @return the most bytes that the gossiped statuses of the indexes of the schema can take: in the legacy format,
     * with the longest status
     */
    public static int maxStatusBytes()
    {
        return maxStatusBytes(new HashMap<>());
    }

    /**
     * @return the same as {@link #maxStatusBytes()} once the schema also has the given index
     */
    public static int maxStatusBytes(String keyspace, String createdIndex)
    {
        Map<String, Index.Status> statusMap = new HashMap<>();
        statusMap.put(identifier(keyspace, createdIndex), LONGEST_STATUS);
        return maxStatusBytes(statusMap);
    }

    private static int maxStatusBytes(Map<String, Index.Status> statusMap)
    {
        addIndexes(Schema.instance.distributedKeyspacesWithLocalStrategy(), statusMap);
        addIndexes(Schema.instance.getLocalKeyspaces(), statusMap);
        return TypeSizes.encodedUTF8Length(IndexStatusFormat.toLegacySerializedFormat(statusMap));
    }

    private static void addIndexes(Keyspaces keyspaces, Map<String, Index.Status> statusMap)
    {
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            for (TableMetadata table : keyspace.tables)
            {
                for (IndexMetadata index : table.indexes)
                    statusMap.put(identifier(keyspace.name, index.name), LONGEST_STATUS);
            }
        }
    }

    @VisibleForTesting
    public synchronized Index.Status getIndexStatus(InetAddressAndPort peer, String keyspace, String index)
    {
        return peerIndexStatus.getOrDefault(peer, Collections.emptyMap())
                              .getOrDefault(identifier(keyspace, index), Index.Status.UNKNOWN);
    }

    /**
     * Returns the names of indexes that are present in oldStatus but absent in newStatus.
     */
    private @Nonnull Set<String> removedIndexStatuses(@Nullable Map<String, Index.Status> oldStatus,
                                                      @Nonnull Map<String, Index.Status> newStatus)
    {
        if (oldStatus == null)
            return Collections.emptySet();
        Set<String> result = new HashSet<>(oldStatus.keySet());
        result.removeAll(newStatus.keySet());
        return result;
    }

    /**
     * Returns a new map containing only the entries from newStatus that differ from corresponding entries in oldStatus.
     */
    private @Nonnull Map<String, Index.Status> updatedIndexStatuses(@Nullable Map<String, Index.Status> oldStatus,
                                                                    @Nonnull Map<String, Index.Status> newStatus)
    {
        Map<String, Index.Status> delta = new HashMap<>();
        for (Map.Entry<String, Index.Status> e : newStatus.entrySet())
        {
            if (oldStatus == null || e.getValue() != oldStatus.get(e.getKey()))
                delta.put(e.getKey(), e.getValue());
        }
        return delta;
    }

    private static String identifier(String keyspace, String index)
    {
        return keyspace + '.' + index;
    }
}
