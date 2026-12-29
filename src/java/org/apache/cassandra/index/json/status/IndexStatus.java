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

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;

/**
 * The build status of a JSON index, which the index reports itself: building from its registration, built when its
 * shards hold every row of its table, failed with a reason when it cannot serve. While an operator has the reads of an
 * index disabled, it is building for the other nodes. The status is sent to the other nodes; the reason stays on this
 * node. An inert index reports nothing. Whether a status can be queried is for {@code IndexLifecycle#isQueryable}.
 */
public final class IndexStatus
{
    private static final Logger logger = LoggerFactory.getLogger(IndexStatus.class);

    private final Index index;
    @Nullable
    private final SecondaryIndexManager manager;
    @Nullable
    private volatile String failure;
    @Nullable
    private volatile String readsDisabled;

    /**
     * @param manager the index manager of the table, null for an inert index
     */
    public IndexStatus(Index index, @Nullable SecondaryIndexManager manager)
    {
        this.index = index;
        this.manager = manager;
    }

    /** @see Index#managesOwnBuildStatus() */
    public boolean managesOwnBuildStatus()
    {
        return true;
    }

    /**
     * @return {@code gossip_status_max_bytes}, read when an index of another class is created
     * @see Index#gossipStatusMaxBytes()
     */
    public int gossipStatusMaxBytes()
    {
        return DatabaseDescriptor.getRawConfig().json_index.gossip_status_max_bytes;
    }

    /**
     * Reports that the index is building.
     */
    public void building()
    {
        failure = null;
        readsDisabled = null;
        if (manager != null)
            manager.reportIndexBuilding(index);
    }

    /**
     * Reports that the index takes the writes and refuses the reads, and since when. The other nodes are told that it
     * is building: they ask other replicas, and count this one by its pressure when they admit writes, which they
     * would not do for a failed one.
     */
    public void readsDisabled(String reason)
    {
        failure = null;
        readsDisabled = reason;
        if (manager != null)
            manager.reportIndexBuilding(index);
    }

    /**
     * Reports that the index is built, and so can be queried.
     */
    public void built()
    {
        failure = null;
        readsDisabled = null;
        if (manager != null)
            manager.reportIndexBuilt(index);
    }

    /**
     * Reports that the index cannot serve, and why.
     *
     * @param readsDisabled since when an operator has the reads disabled as well, null when they are not
     */
    public void failed(String reason, @Nullable String readsDisabled)
    {
        if (manager == null)
            return;
        if (!reason.equals(failure))
            logger.warn("JSON index {} cannot serve: {}", index.getIndexMetadata().name, reason);
        failure = reason;
        this.readsDisabled = readsDisabled;
        manager.reportIndexFailed(index);
    }

    /**
     * @return why the index cannot serve, or null if it can
     */
    @Nullable
    public String failure()
    {
        return failure;
    }

    /**
     * @return since when an operator has the reads disabled, null when they are not
     */
    @Nullable
    public String readsDisabled()
    {
        return readsDisabled;
    }
}
