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
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.vector.VectorView;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.RefCounted;

/**
 * Publishes the {@link DirectoryView}s of one data directory of a table, one after the other: a refresh of a shard and
 * each change of the shards that serve or of a vector store give a new one, in one swap under one lock. Two shards
 * refreshed at once are so both in the last view.
 * <p>
 * Thread-safe. The lock is not held during a refresh, a commit or a merge, nor while a view is released;
 * only the readers acquired for a view that then cannot be published are closed with it.
 */
public final class DirectoryViews implements AutoCloseable, VectorStore.Publisher
{
    /** How often a change is prepared again outside the lock, before it is under it. */
    private static final int MAX_PREPARATIONS = 3;

    private final LongSupplier ids;
    /** The vector stores of the directory by the nonce of their index. */
    private final Map<String, VectorStore> stores;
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
        this(ids, Map.of());
    }

    /**
     * @param stores the vector stores of the directory by the nonce of their index, which publish their changes here from
     * now on. The caller closes them, after this
     */
    public DirectoryViews(LongSupplier ids, Map<String, VectorStore> stores)
    {
        this.ids = ids;
        this.stores = Map.copyOf(stores);
        for (VectorStore store : stores.values())
            store.publishBy(this);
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
        refreshed(shard, Map.of());
    }

    /**
     * As {@link #refreshed(IndexShard)}, with the live vectors that the refresh changes. For a shard that does not serve
     * here nothing changes: what its documents name is found when it enters a view.
     *
     * @param updates of the vector stores, whose live bits are changed in the same view; they never wait
     * @return whether the shard serves here, and a view shows the refresh
     */
    public boolean refreshed(IndexShard shard, Map<VectorStore, VectorStore.Update> updates) throws IOException
    {
        for (int tries = 1; ; tries++)
        {
            for (VectorStore.Update update : updates.values())
                update.prepare();
            Ref<DirectoryView> previous;
            synchronized (this)
            {
                previous = current;
                if (previous == null || previous.get().reader(shard) == null)
                    return false;
                if (tries < MAX_PREPARATIONS && !arePrepared(updates.values()))
                    continue;
                List<IndexShard> refreshed = List.of(shard);
                swap(refreshed, refreshed, updates);
            }
            previous.release();
            return true;
        }
    }

    private static boolean arePrepared(Collection<VectorStore.Update> updates)
    {
        for (VectorStore.Update update : updates)
        {
            if (!update.isPrepared())
                return false;
        }
        return true;
    }

    /** @return the vector stores of the directory */
    public Collection<VectorStore> stores()
    {
        return stores.values();
    }

    /**
     * Publishes a view after a change of a vector store alone.
     */
    @Override
    public void publish(VectorStore store, VectorStore.Update update) throws IOException
    {
        // its store changes no files meanwhile, so what it prepares is still right under the lock
        update.prepare();
        Ref<DirectoryView> previous;
        synchronized (this)
        {
            previous = current;
            if (previous == null)
            {
                // no shard serves: the next view has it
                store.replace(store.next(update));
                return;
            }
            swap(List.of(), List.of(), Map.of(store, update));
        }
        previous.release();
    }

    /**
     * Publishes a view after a change of the shards that serve.
     *
     * @param removed serve here no more; the caller closes them
     * @param added serve here from now on, each with its last refresh. For its vectors to be live, a liveness pass runs over
     * it after this, or before and the shard does not refresh from then on until this returns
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
            // the shards that come show the documents of those that go, or those of a liveness pass that has run
            swap(removed, added, Map.of());
        }
        if (previous != null)
            previous.release();
    }

    /**
     * The only place where a view is published while a shard serves. The caller releases the previous one.
     * <p>
     * Guarded by this.
     *
     * @param updates of the vector stores: the others stay as they are
     */
    private void swap(Collection<IndexShard> removed, Collection<IndexShard> added,
                      Map<VectorStore, VectorStore.Update> updates) throws IOException
    {
        Map<Long, ServingShard> shards = new HashMap<>();
        Map<String, VectorView> vectors = new HashMap<>();
        Map<VectorStore, VectorView> updated = new HashMap<>();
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
            for (Map.Entry<String, VectorStore> entry : stores.entrySet())
            {
                VectorStore store = entry.getValue();
                VectorStore.Update update = updates.get(store);
                if (update == null)
                {
                    vectors.put(entry.getKey(), store.acquire());
                    continue;
                }
                VectorView next = store.next(update);
                // one reference for the store, and one for the view
                updated.put(store, next);
                next.tryAcquire();
                vectors.put(entry.getKey(), next);
            }
            long id = ids.getAsLong();
            current = new Ref<>(new DirectoryView(id, shards, vectors), new Release(id, shards.values(), vectors.values()));
        }
        catch (Throwable t)
        {
            for (VectorView view : vectors.values())
                view.release();
            for (VectorView view : updated.values())
                view.release();
            Throwables.close(t, shards.values());
            throw t;
        }
        for (Map.Entry<VectorStore, VectorView> entry : updated.entrySet())
            entry.getKey().replace(entry.getValue());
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
     * Gives the readers and the vectors of a view back, once nobody holds it. It must not reach the view.
     */
    private static final class Release implements RefCounted.Tidy
    {
        private final long id;
        private final Collection<ServingShard> shards;
        private final Collection<VectorView> vectors;

        private Release(long id, Collection<ServingShard> shards, Collection<VectorView> vectors)
        {
            this.id = id;
            this.shards = shards;
            this.vectors = vectors;
        }

        @Override
        public void tidy()
        {
            for (VectorView view : vectors)
                view.release();
            Throwables.maybeFail(Throwables.close(null, shards));
        }

        @Override
        public String name()
        {
            return "view " + id + " of a data directory of a JSON index";
        }
    }
}
