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
package org.apache.cassandra.index.json.shard;

import java.io.IOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.index.json.shard.DirectoryView.ServingShard;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.RefCounted;

/**
 * Publishes the {@link DirectoryView}s of one data directory of a table, one after the other: a refresh of a shard and
 * each change of the shards that serve give a new one, in one swap under one lock. Two shards refreshed at once are so
 * both in the last view.
 * <p>
 * Thread-safe. The lock is not held during a refresh, a commit or a merge, nor while a view is released;
 * only the readers acquired for a view that then cannot be published are closed with it.
 */
public final class DirectoryViews implements AutoCloseable
{
    private final LongSupplier ids;
    /** The reference of this publisher to the last view. Written under this. */
    @Nullable
    private volatile Ref<DirectoryView> current;
    /** Guarded by this. */
    private boolean closed;

    /**
     * @param ids shared by the data directories of the table, see {@link DirectoryView#ids}
     */
    public DirectoryViews(LongSupplier ids)
    {
        this.ids = ids;
    }

    /**
     * Never waits.
     *
     * @return a reference to the last view, which the caller releases; null before the first shard serves and once
     * this is closed
     */
    @Nullable
    public Ref<DirectoryView> acquire()
    {
        while (true)
        {
            Ref<DirectoryView> last = current;
            if (last == null)
                return null;
            Ref<DirectoryView> view = last.tryRef();
            // null when the next view was published and this one released in between
            if (view != null)
                return view;
        }
    }

    /**
     * Publishes a view with the last refresh of the shard. To be called after each refresh, before anything counts what
     * it shows as visible. Does nothing for a shard that does not serve here, or not any more.
     *
     * @throws IOException when no reader of the shard can be acquired, as other exceptions of its engine: the last view
     * stays
     */
    public void refreshed(IndexShard shard) throws IOException
    {
        Ref<DirectoryView> previous;
        synchronized (this)
        {
            previous = current;
            if (previous == null || previous.get().reader(shard) == null)
                return;
            List<IndexShard> refreshed = List.of(shard);
            swap(refreshed, refreshed);
        }
        previous.release();
    }

    /**
     * Publishes a view after a change of the shards that serve.
     *
     * @param removed serve here no more; the caller closes them
     * @param added serve here from now on, each with its last refresh
     * @throws IOException as {@link #refreshed}
     * @throws IllegalStateException once this is closed
     */
    public void replace(Collection<IndexShard> removed, Collection<IndexShard> added) throws IOException
    {
        Ref<DirectoryView> previous;
        synchronized (this)
        {
            Preconditions.checkState(!closed, "The views are closed");
            previous = current;
            swap(removed, added);
        }
        if (previous != null)
            previous.release();
    }

    /**
     * The only place where a view is published. The caller releases the previous one.
     * <p>
     * Extension point for the vector stores of the directory: their segments and the version of their live bits belong
     * in the view that is made here, so that they change in one swap with the readers. The bits that a refresh changes
     * are computed from the keys written since the last one, which its caller still has, and from the new reader.
     * <p>
     * Guarded by this.
     */
    private void swap(Collection<IndexShard> removed, Collection<IndexShard> added) throws IOException
    {
        Map<Long, ServingShard> shards = new HashMap<>();
        try
        {
            if (current != null)
            {
                for (Map.Entry<Long, ServingShard> serving : current.get().shards().entrySet())
                {
                    if (!removed.contains(serving.getValue().shard))
                        shards.put(serving.getKey(), serving.getValue().share());
                }
            }
            for (IndexShard shard : added)
            {
                long id = DirectoryView.idOf(shard);
                Preconditions.checkState(!shards.containsKey(id), "The shard %s serves already", shard);
                // under the lock, so that no refresh of the shard can be missed; it waits for nothing
                shards.put(id, new ServingShard(shard, shard.engine().acquireReader()));
            }
            long id = ids.getAsLong();
            current = new Ref<>(new DirectoryView(id, shards), new Release(id, shards.values()));
        }
        catch (Throwable t)
        {
            Throwables.close(t, shards.values());
            throw t;
        }
    }

    /**
     * Publishes nothing more and gives the last view back. The readers of a view that a search still holds stay open
     * until it releases it. Closing twice has no effect.
     */
    @Override
    public void close()
    {
        Ref<DirectoryView> last;
        synchronized (this)
        {
            closed = true;
            last = current;
            current = null;
        }
        if (last != null)
            last.release();
    }

    /**
     * Gives the readers of a view back, once nobody holds it. It must not reach the view.
     */
    private static final class Release implements RefCounted.Tidy
    {
        private final long id;
        private final Collection<ServingShard> shards;

        private Release(long id, Collection<ServingShard> shards)
        {
            this.id = id;
            this.shards = shards;
        }

        @Override
        public void tidy()
        {
            Throwables.maybeFail(Throwables.close(null, shards));
        }

        @Override
        public String name()
        {
            return "view " + id + " of a data directory of a JSON index";
        }
    }
}
