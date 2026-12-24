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

package org.apache.cassandra.index.json.builds;

import java.util.Collection;
import java.util.Collections;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

/**
 * The builds of a JSON index. Nothing is built yet. The index is not attached to sstables: it adds no component to
 * them and observes no flush.
 */
public final class IndexBuilds
{
    /** @see Index#getBuildTaskSupport() */
    public Index.IndexBuildingSupport getBuildTaskSupport()
    {
        return Index.INDEX_BUILDER_SUPPORT;
    }

    /** @see Index#getRecoveryTaskSupport() */
    public Index.IndexBuildingSupport getRecoveryTaskSupport()
    {
        return Index.INDEX_BUILDER_SUPPORT;
    }

    /** @see Index#getSupportedLoadTypeOnFailure(boolean) */
    public Index.LoadType getSupportedLoadTypeOnFailure(boolean isInitialBuild)
    {
        return isInitialBuild ? Index.LoadType.WRITE : Index.LoadType.ALL;
    }

    /** @see Index#getFlushPeriodInMs() */
    public int getFlushPeriodInMs()
    {
        return -1;
    }

    /** @see Index#shouldBuildBlocking() */
    public boolean shouldBuildBlocking()
    {
        return false;
    }

    /** @see Index#rebuild() */
    public Future<?> rebuild()
    {
        return ImmediateFuture.success(null);
    }

    /** @see Index#onRebuildStarted() */
    public void onRebuildStarted()
    {
    }

    /** @see Index#onRebuildFinished() */
    public void onRebuildFinished()
    {
    }

    /** @see Index#isSSTableAttached() */
    public boolean isSSTableAttached()
    {
        return false;
    }

    /** @see Index#getFlushObserver(Descriptor, LifecycleNewTracker) */
    @Nullable
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker)
    {
        return null;
    }

    /** @see Index.Group#getFlushObserver(Descriptor, LifecycleNewTracker, TableMetadata, long) */
    @Nullable
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor,
                                                 LifecycleNewTracker tracker,
                                                 TableMetadata table,
                                                 long keyCount)
    {
        return null;
    }

    /** @see Index#getComponents() */
    public Set<Component> getComponents()
    {
        return Collections.emptySet();
    }

    /** @see Index.Group#componentsForNewSSTable() */
    public Set<Component> componentsForNewSSTable()
    {
        return Collections.emptySet();
    }

    /** @see Index.Group#activeComponents(SSTableReader) */
    public Set<Component> activeComponents(SSTableReader sstable)
    {
        return Collections.emptySet();
    }

    /** @see Index.Group#supportsL0Shards() */
    public boolean supportsL0Shards()
    {
        return true;
    }

    /** @see Index.Group#validateSSTableAttachedIndexes(Collection, boolean, boolean) */
    public boolean validateSSTableAttachedIndexes(Collection<SSTableReader> sstables,
                                                  boolean throwOnIncomplete,
                                                  boolean validateChecksum)
    {
        return true;
    }
}
