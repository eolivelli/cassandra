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
package org.apache.cassandra.index.json.write;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongConsumer;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.agrona.collections.LongArrayList;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.document.VectorPath;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.vector.LiveChange;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.utils.ObjectSizes;

/**
 * The vectors that one shard writes for one vector index, into the store of its data directory: which id the document of
 * each key names, and which live bits a refresh of the shard changes.
 * <p>
 * It remembers the keys whose document can differ from the one that the last view shows: each from before its document
 * is applied until a view shows the last one. A key that it does not have names the same vector in both.
 * <p>
 * Thread-safe; one thread at a time writes a key, and one refreshes.
 */
public final class ShardVectors implements VectorStore.Writer
{
    private static final VectorTypeSupport TYPES = VectorizationProvider.getInstance().getVectorTypeSupport();

    /** The heap of a key in {@link #keys}, beside its state and the {@link DocumentKey}, which the version map counts. */
    private static final long NODE_BYTES = mapNodeBytes();
    /** The stamp of a document that is not applied yet. */
    private static final long RUNNING = Long.MAX_VALUE;

    /** @return the heap of a node of the map and of its slots, at the fullest: just past a resize of its table */
    private static long mapNodeBytes()
    {
        int nodes = 769;
        Map<Object, Object> map = new HashMap<>();
        Object value = new Object();
        for (int i = 0; i < nodes; i++)
            map.put(new Object(), value);
        return (ObjectSizes.measureDeep(map) - (nodes + 1) * ObjectSizes.measure(value) + nodes - 1) / nodes;
    }

    /** Finds the vector of a document that was written before the index was created, in what its build recorded. */
    public interface EarlierVectors
    {
        EarlierVectors NONE = document -> null;

        /** @return {@code null} when nothing is recorded for the version of the document */
        @Nullable
        NamedVector find(StoredDocument document) throws IOException;
    }

    /** A vector as a document names it. */
    public static final class NamedVector
    {
        final long id;
        final long hash;

        public NamedVector(long id, long hash)
        {
            this.id = id;
            this.hash = hash;
        }
    }

    private static final class Key
    {
        private static final long BYTES = ObjectSizes.measure(new Key()) + ObjectSizes.sizeOfArray(new long[0]);

        /** The id that the document of the last view names. */
        long shown;
        /** The id that the last document applied names. */
        long applied;
        /** {@link #refreshes} when the last document was applied, {@link #RUNNING} before. */
        long stamp;
        /** The ids that a later view can show, each followed by the stamp of its document: no freeze leaves them out. */
        long[] waiting = new long[0];
        int count;

        long id(int index)
        {
            return waiting[2 * index];
        }

        long stamp(int index)
        {
            return waiting[2 * index + 1];
        }

        void setStamp(int index, long stamp)
        {
            waiting[2 * index + 1] = stamp;
        }

        void addNamed(long id)
        {
            if (count == 0 || id(count - 1) != id)
            {
                if (2 * count == waiting.length)
                    waiting = Arrays.copyOf(waiting, Math.max(2, 2 * waiting.length));
                waiting[2 * count++] = id;
            }
            setStamp(count - 1, RUNNING);
        }

        /** Forgets the ids of documents that a refresh has shown, or passed over. */
        void forgetBefore(long refresh)
        {
            long[] kept = new long[waiting.length];
            int left = 0;
            for (int i = 0; i < count; i++)
            {
                if (stamp(i) < refresh)
                    continue;
                kept[2 * left] = id(i);
                kept[2 * left++ + 1] = stamp(i);
            }
            count = left;
            waiting = Arrays.copyOf(kept, 2 * left);
        }

        long bytes()
        {
            return BYTES + NODE_BYTES + (long) waiting.length * Long.BYTES;
        }
    }

    /** What a refresh shows of a key. */
    private static final class Decided
    {
        final DocumentKey key;
        final Key state;
        long named;
        boolean isCertain;

        Decided(DocumentKey key, Key state)
        {
            this.key = key;
            this.state = state;
        }
    }

    private final VectorPath path;
    private final VectorStore store;
    private final EarlierVectors earlier;
    private final FieldDescription idField;
    private final FieldDescription hashField;
    /** Called when the store has room again. */
    private volatile Runnable goOn = () -> {};

    // guarded by this
    private final Map<DocumentKey, Key> keys = new HashMap<>();
    private long bytes;
    /** The refreshes that have started. */
    private long refreshes;
    /** The tokens deleted since the last view, each with the highest id allocated then. */
    private final List<TokenIntervals> deletedTokens = new ArrayList<>();
    private final LongArrayList highestIds = new LongArrayList();
    /** By the refresh that runs. */
    private List<Decided> decided = List.of();

    /**
     * @param store of the data directory of the shard; it asks this object for the ids that wait, until {@link #close}
     */
    public ShardVectors(VectorPath path, VectorStore store, EarlierVectors earlier)
    {
        this.path = path;
        this.store = store;
        this.earlier = earlier;
        this.idField = FieldDescription.vectorId(path.nonce());
        this.hashField = FieldDescription.vectorHash(path.nonce());
        store.addWriter(this);
    }

    /** To be called once other shards have taken the documents over, and a view shows them. */
    public void close()
    {
        store.removeWriter(this);
    }

    VectorStore store()
    {
        return store;
    }

    String nonce()
    {
        return path.nonce();
    }

    @Override
    public void mayGoOn()
    {
        goOn.run();
    }

    void whenStoreHasRoom(Runnable goOn)
    {
        this.goOn = goOn;
    }

    /** Adds what the document names to the builder: nothing when that is not known, as the index is being built. */
    void addNamed(StoredDocument document, PathIndexValues.Builder values) throws IOException
    {
        NamedVector vector = null;
        if (!document.hasValue(idField))
        {
            vector = earlier.find(document);
            if (vector == null)
                return;
        }
        else
        {
            long id = document.longValue(idField);
            if (id != PathIndexValues.NO_VECTOR)
                vector = new NamedVector(id, document.longValue(hashField));
        }
        if (vector == null)
            values.noVector(path.nonce());
        else
            values.vector(path.nonce(), vector.id, vector.hash);
    }

    /** @return the id that the document names, {@link PathIndexValues#NO_VECTOR} when there is no document or no vector */
    private long named(@Nullable StoredDocument document) throws IOException
    {
        if (document == null)
            return PathIndexValues.NO_VECTOR;
        if (document.hasValue(idField))
            return document.longValue(idField);
        NamedVector vector = earlier.find(document);
        return vector == null ? PathIndexValues.NO_VECTOR : vector.id;
    }

    /** The vectors of one batch of documents, which one thread makes and applies. */
    final class Batch
    {
        private final class Added
        {
            final DocumentKey key;
            final VectorFloat<?> vector;

            Added(DocumentKey key, VectorFloat<?> vector)
            {
                this.key = key;
                this.vector = vector;
            }
        }

        /** By id, in the order of the log. */
        private final Map<Long, Added> added = new TreeMap<>();

        /**
         * Gives the document the id of its vector: that of the document before it when the vector is the same and the store
         * has it, else a new one.
         *
         * @param stored the vectors of the document that the new one replaces, {@code null} when there is none
         */
        void addVector(DocumentKey key, @Nullable PathIndexValues stored, ParsedDocument document,
                       PathIndexValues.Builder values)
        {
            float[] vector = path.vectorOf(document);
            if (vector == null)
            {
                values.noVector(path.nonce());
                return;
            }
            long hash = Encodings.vectorHash(vector);
            if (stored != null && stored.hasVector(path.nonce()) && stored.vectorHash(path.nonce()) == hash)
            {
                long id = stored.vectorId(path.nonce());
                if (added.containsKey(id) || store.isNamedVectorHere(id))
                {
                    values.vector(path.nonce(), id, hash);
                    return;
                }
            }
            long id = store.ids().next();
            added.put(id, new Added(key, TYPES.createFloatVector(vector)));
            values.vector(path.nonce(), id, hash);
        }

        /**
         * To be called before the documents are applied: what they name is known to every refresh from now on, and then in
         * the store.
         *
         * @param before what the last document applied of each key names
         * @param after what the document to apply names; a vector that no document of the batch names in the end is not
         * stored
         */
        void beforeApply(Map<DocumentKey, PathIndexValues> before, Map<DocumentKey, PathIndexValues> after)
        throws IOException
        {
            LongArrayList unnamed = new LongArrayList();
            for (Map.Entry<Long, Added> entry : added.entrySet())
            {
                // without a document when a base read after the write found no row
                PathIndexValues named = after.get(entry.getValue().key);
                if (named == null || named.vectorId(path.nonce()) != entry.getKey())
                    unnamed.addLong(entry.getKey());
            }
            for (int i = 0; i < unnamed.size(); i++)
                added.remove(unnamed.getLong(i));
            announce(before, after);
            for (Map.Entry<Long, Added> entry : added.entrySet())
            {
                DocumentKey key = entry.getValue().key;
                store.add(entry.getKey(), key.token(), key.key(), entry.getValue().vector);
            }
        }

        /** To be called once the documents are applied, with what they name. */
        void applied(Map<DocumentKey, PathIndexValues> after)
        {
            ShardVectors.this.applied(after);
        }
    }

    /**
     * Puts a vector back that the last document applied of a key names and the store does not have. The document does not
     * change; the next refresh makes the vector live. It is durable after the next {@link VectorStore#sync}, which the caller
     * has to call: a commit does nothing when no document has changed. By the thread that writes the key.
     */
    void addAgain(DocumentKey key, long id, VectorFloat<?> vector) throws IOException
    {
        PathIndexValues named = PathIndexValues.builder().vector(path.nonce(), id, 0).build();
        Map<DocumentKey, PathIndexValues> both = Map.of(key, named);
        announce(both, both);
        store.add(id, key.token(), key.key(), vector);
        applied(both);
    }

    private synchronized void announce(Map<DocumentKey, PathIndexValues> before, Map<DocumentKey, PathIndexValues> after)
    {
        for (Map.Entry<DocumentKey, PathIndexValues> entry : after.entrySet())
        {
            Key state = keys.get(entry.getKey());
            if (state == null)
            {
                state = new Key();
                // not written since the last view: this shows the last document applied
                state.applied = before.get(entry.getKey()).vectorId(path.nonce());
                state.shown = state.applied;
                keys.put(entry.getKey(), state);
            }
            else
            {
                bytes -= state.bytes();
            }
            state.stamp = RUNNING;
            long id = entry.getValue().vectorId(path.nonce());
            if (id != PathIndexValues.NO_VECTOR)
                state.addNamed(id);
            bytes += state.bytes();
        }
    }

    private synchronized void applied(Map<DocumentKey, PathIndexValues> after)
    {
        for (Map.Entry<DocumentKey, PathIndexValues> entry : after.entrySet())
        {
            Key state = keys.get(entry.getKey());
            state.applied = entry.getValue().vectorId(path.nonce());
            state.stamp = refreshes;
            for (int i = 0; i < state.count; i++)
            {
                if (state.stamp(i) == RUNNING)
                    state.setStamp(i, refreshes);
            }
        }
    }

    /**
     * The documents of these tokens were deleted, while no document of them was applied and no refresh ran. The next view
     * shows none of their vectors; a vector written from now on is not one of them.
     */
    synchronized void deleted(TokenIntervals tokens)
    {
        deletedTokens.add(tokens);
        highestIds.addLong(store.ids().highest());
        keys.entrySet().removeIf(entry -> {
            if (!tokens.contains(entry.getKey().token()))
                return false;
            bytes -= entry.getValue().bytes();
            return true;
        });
    }

    /** To be called before the engine refreshes: what is applied by then, the refresh shows. */
    synchronized void beforeRefresh()
    {
        refreshes++;
    }

    /**
     * @param reader of the refresh
     * @return the update of the store that goes into the view with the reader
     */
    VectorStore.Update changesOf(ShardReader reader) throws IOException
    {
        List<Decided> found;
        LiveChange change = new LiveChange();
        synchronized (this)
        {
            for (int i = 0; i < deletedTokens.size(); i++)
                change.delete(deletedTokens.get(i), highestIds.getLong(i));
            found = new ArrayList<>(keys.size());
            for (Map.Entry<DocumentKey, Key> entry : keys.entrySet())
            {
                Decided key = new Decided(entry.getKey(), entry.getValue());
                // nothing else was begun since the refresh started
                key.isCertain = key.state.stamp < refreshes;
                key.named = key.state.applied;
                found.add(key);
            }
        }
        for (Decided key : found)
        {
            // written meanwhile: the reader has the new document, the one before, or one between the two
            if (!key.isCertain)
                key.named = named(reader.lookup(key.key));
            // only a refresh changes it
            long shown = key.state.shown;
            if (shown != PathIndexValues.NO_VECTOR && shown != key.named)
                change.clear(shown);
            if (key.named != PathIndexValues.NO_VECTOR)
                change.set(key.named);
        }
        decided = found;
        return store.resolve(change);
    }

    /**
     * To be called before {@link #afterRefresh} when the shard is in no view, so that none has the changes: the store then
     * keeps every vector until a liveness pass ends, and the ids can be forgotten.
     */
    synchronized void refreshNotShown()
    {
        if (!decided.isEmpty() || !deletedTokens.isEmpty())
            store.refreshNotShown(this);
    }

    /** To be called once the view is published. Without it, as after a failure, the next refresh makes the changes. */
    synchronized void afterRefresh()
    {
        for (Decided key : decided)
        {
            Key state = key.state;
            bytes -= state.bytes();
            if (state.stamp < refreshes)
            {
                keys.remove(key.key);
                continue;
            }
            state.shown = key.named;
            state.forgetBefore(refreshes);
            bytes += state.bytes();
        }
        decided = List.of();
        deletedTokens.clear();
        highestIds.clear();
    }

    @Override
    public synchronized void forEachWaiting(LongConsumer ids)
    {
        for (Key state : keys.values())
        {
            for (int i = 0; i < state.count; i++)
                ids.accept(state.id(i));
        }
    }

    @VisibleForTesting
    synchronized long measuredBytes()
    {
        long bytes = ObjectSizes.measureDeep(keys);
        for (DocumentKey key : keys.keySet())
            bytes -= ObjectSizes.measureDeep(key);
        return bytes;
    }

    /** @return about the heap of the keys */
    synchronized long bytes()
    {
        return bytes;
    }
}
