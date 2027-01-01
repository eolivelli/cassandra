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
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.utils.ObjectSizes;

/**
 * The versions of the keys of a shard written since its last refresh, which its reader does not show yet. A key is
 * looked up here first, then in the reader: in the reverse order, a refresh that returns between the two steps could
 * hide a key from both.
 * <p>
 * Two maps: the keys are put in the current one; a refresh makes it the previous one and starts a new current one, and
 * forgets the previous one once it has returned, as the reader it publishes shows those keys. A key is put after its
 * document is applied, so the refresh that forgets its entry shows its document.
 * <p>
 * Thread-safe; {@link #beforeRefresh} and {@link #afterRefresh} are called by one thread at a time.
 */
final class VersionMap
{
    /** The heap of the node of an entry and of its slot in the map. */
    private static final long NODE_BYTES = mapNodeBytes();
    /** The heap of an entry without its key, version and vector fields: the object, its node and slot in the map. */
    @VisibleForTesting
    static final long ENTRY_BYTES = ObjectSizes.measure(new Entry(null, 0, true, false, null)) + NODE_BYTES;
    /** The heap of a key beside its arrays: the object and the wrappers of its key and its term. */
    private static final long KEY_BYTES = ObjectSizes.measure(DocumentKey.of(Bytes.wrap(), Bytes.wrap(), 0)) +
                                          2 * ObjectSizes.measure(Bytes.wrap());
    /** The heap of a version, its hash included. */
    @VisibleForTesting
    static final long VERSION_BYTES = ObjectSizes.measureDeep(DocumentVersion.of(0, 0, 0, 0, null));
    /** The least heap of the entry of a document with a version, beside the arrays of its key. */
    static final long MIN_ENTRY_BYTES = ENTRY_BYTES + KEY_BYTES + VERSION_BYTES;
    /** The heap of the vector fields of an entry that has none: their empty collections are shared. */
    @VisibleForTesting
    static final long VECTORS_BYTES = ObjectSizes.measure(PathIndexValues.builder().build());
    /** The heap of the list of the vector fields and of the set of the vector indexes of an entry that has some. */
    @VisibleForTesting
    static final long VECTOR_COLLECTIONS_BYTES = ObjectSizes.measure(List.of(VECTORS_BYTES, VECTORS_BYTES)) +
                                                 ObjectSizes.measure(Set.of(VECTORS_BYTES));
    /**
     * The heap of a vector field, its share of the set of the vector indexes included: that of a field of its own, as
     * the vectors of documents are; a field shared by several documents is counted for each of them.
     */
    @VisibleForTesting
    static final long VECTOR_FIELD_BYTES = vectorFieldBytes();

    /**
     * @return the heap of a node of a map and of its slots, at the fullest table: just past a resize, when a table has
     * 2.67 slots for each node. Not counted: the next table while a resize runs, and the 24 more bytes of a node in a
     * bin of colliding hashes turned into a tree
     */
    private static long mapNodeBytes()
    {
        int nodes = 769;
        ConcurrentHashMap<Object, Object> map = new ConcurrentHashMap<>();
        Object value = new Object();
        for (int i = 0; i < nodes; i++)
            map.put(new Object(), value);
        long bytes = ObjectSizes.measureDeep(map) - ObjectSizes.measureDeep(new ConcurrentHashMap<>()) -
                     (nodes + 1) * ObjectSizes.measure(value);
        return (bytes + nodes - 1) / nodes;
    }

    private static long vectorFieldBytes()
    {
        // what a second vector index adds, with nonces of the length of every nonce: its two fields, their names,
        // its nonce and its places in the collections; what all share, as the types of the fields, cancels out
        PathIndexValues one = PathIndexValues.builder().vector("0123456789abcdef0123456789abcdef", 1, 2).build();
        PathIndexValues two = PathIndexValues.builder()
                                             .vector("0123456789abcdef0123456789abcdef", 1, 2)
                                             .vector("fedcba9876543210fedcba9876543210", 3, 4)
                                             .build();
        return (ObjectSizes.measureDeep(two) - ObjectSizes.measureDeep(one) + 1) / 2;
    }

    /**
     * What the index stored for a key, enough to decide on the next write of the key.
     */
    static final class Entry
    {
        /** The key has no document: a refresh entry found nothing in the base table. */
        static final Entry REMOVED = new Entry(null, 0, true, false, PathIndexValues.NONE);

        @Nullable
        private final DocumentVersion version;
        private final long epoch;
        private final boolean isPlaceholder;
        private final boolean isLate;
        @Nullable
        private final PathIndexValues vectors;

        /**
         * @param version null only for a placeholder that keeps none
         * @param vectors the vector fields of the document, null when they are those of the document of the key in the
         * view of the last refresh
         */
        Entry(@Nullable DocumentVersion version,
              long epoch,
              boolean isPlaceholder,
              boolean isLate,
              @Nullable PathIndexValues vectors)
        {
            Preconditions.checkArgument(version != null || isPlaceholder, "A document without a version");
            this.version = version;
            this.epoch = epoch;
            this.isPlaceholder = isPlaceholder;
            this.isLate = isLate;
            this.vectors = vectors;
        }

        /**
         * As {@link #of(StoredDocument, PathIndexValues)}, with the vector fields of the view.
         */
        static Entry of(StoredDocument document) throws IOException
        {
            return of(document, null);
        }

        /**
         * The entry of a stored document.
         *
         * @param vectors its vector fields, null when they are those of the view
         *
         * @throws IllegalStateException when the document has no version and is not a placeholder
         */
        static Entry of(StoredDocument document, @Nullable PathIndexValues vectors) throws IOException
        {
            boolean isPlaceholder = document.hasValue(Fields.REINDEX);
            DocumentVersion version = document.hasValue(Fields.VERSION)
                                      ? DocumentVersion.decode(document.bytesValue(Fields.VERSION).array())
                                      : null;
            if (version == null && !isPlaceholder)
                throw new IllegalStateException("The document of " + document.key() + " has no version");
            long epoch = document.hasValue(Fields.EPOCH) ? document.longValue(Fields.EPOCH) : 0;
            return new Entry(version, epoch, isPlaceholder, document.hasValue(Fields.LATE), vectors);
        }

        /** @return null for a placeholder that keeps no version */
        @Nullable
        DocumentVersion version()
        {
            return version;
        }

        long epoch()
        {
            return epoch;
        }

        boolean isPlaceholder()
        {
            return isPlaceholder;
        }

        boolean isLate()
        {
            return isLate;
        }

        /** @return the vector fields, null when they are those of the view of the last refresh */
        @Nullable
        PathIndexValues vectors()
        {
            return vectors;
        }

        /** @return whether it records that the key has no document */
        boolean isRemoved()
        {
            return this == REMOVED;
        }

        /**
         * @return the heap that the entry and its key take in the map, the arrays of the key and of its term counted
         * apart, as they are when the key is made by {@link org.apache.cassandra.index.json.document.DocumentBuilder};
         * {@link #REMOVED} is shared, so only its node counts
         */
        long bytes(DocumentKey key)
        {
            long keyBytes = KEY_BYTES + ObjectSizes.sizeOfArray(key.key().array()) +
                            ObjectSizes.sizeOfArray(key.term().array());
            if (isRemoved())
                return NODE_BYTES + keyBytes;
            long bytes = ENTRY_BYTES + keyBytes;
            if (version != null)
                bytes += VERSION_BYTES;
            if (vectors == null)
                return bytes;
            bytes += VECTORS_BYTES;
            int fields = vectors.vectorFields().size();
            return fields == 0 ? bytes : bytes + VECTOR_COLLECTIONS_BYTES + fields * VECTOR_FIELD_BYTES;
        }

        @Override
        public String toString()
        {
            if (isRemoved())
                return "removed";
            return (isPlaceholder ? "placeholder " : "") + version + " epoch " + epoch + (isLate ? " late" : "");
        }
    }

    private static final class Keys
    {
        final ConcurrentHashMap<DocumentKey, Entry> entries = new ConcurrentHashMap<>();
        final AtomicLong bytes = new AtomicLong();
        /** The tokens whose documents were deleted, but for the keys put after that. */
        volatile TokenIntervals deleted = TokenIntervals.NONE;

        /** @return {@code null} when the key was neither written nor deleted */
        @Nullable
        Entry get(DocumentKey key)
        {
            Entry entry = entries.get(key);
            return entry == null && deleted.contains(key.token()) ? Entry.REMOVED : entry;
        }

        boolean isEmpty()
        {
            return entries.isEmpty() && deleted.intervals().isEmpty();
        }

        void put(DocumentKey key, Entry entry)
        {
            Entry previous = entries.put(key, entry);
            bytes.addAndGet(entry.bytes(key) - (previous == null ? 0 : previous.bytes(key)));
        }

        void forget(TokenIntervals tokens)
        {
            entries.forEach((key, entry) -> {
                if (tokens.contains(key.token()) && entries.remove(key, entry))
                    bytes.addAndGet(-entry.bytes(key));
            });
        }
    }

    private static final class Maps
    {
        final Keys current;
        final Keys previous;

        Maps(Keys current, Keys previous)
        {
            this.current = current;
            this.previous = previous;
        }
    }

    private volatile Maps maps = new Maps(new Keys(), new Keys());
    /** Counts the refreshes that have returned; it changes before the previous map is forgotten. */
    private final AtomicLong refreshes = new AtomicLong();

    /**
     * @return the entry of the key, null when it was not written since the last refresh
     */
    @Nullable
    Entry get(DocumentKey key)
    {
        Maps current = maps;
        Entry entry = current.current.get(key);
        return entry != null ? entry : current.previous.get(key);
    }

    /**
     * Records the document of a key once it is applied.
     */
    void put(DocumentKey key, Entry entry)
    {
        maps.current.put(key, entry);
    }

    /**
     * @return the refreshes that have returned. A reader acquired after this was read, and before it changed, shows
     * every key that this map has forgotten since.
     */
    long refreshes()
    {
        return refreshes.get();
    }

    /**
     * Called before the shard is refreshed: the keys put afterwards are kept until the next refresh. When a refresh
     * failed, its keys stay until a refresh returns, and those put since until the one after it.
     */
    void beforeRefresh()
    {
        Maps current = maps;
        if (current.previous.isEmpty())
            maps = new Maps(new Keys(), current.current);
    }

    /**
     * Called once the refresh has returned: the keys put before it are forgotten.
     */
    void afterRefresh()
    {
        refreshes.incrementAndGet();
        maps = new Maps(maps.current, new Keys());
    }

    /**
     * Forgets every key, as once a refresh shows the shard emptied: it counts as a refresh.
     */
    void clear()
    {
        maps = new Maps(new Keys(), new Keys());
        refreshes.incrementAndGet();
    }

    /**
     * The documents of these tokens were deleted, while none of them was written and no refresh ran: until a refresh
     * shows it, the keys that are not written again have no document.
     */
    void delete(TokenIntervals tokens)
    {
        Maps current = maps;
        current.current.forget(tokens);
        current.previous.forget(tokens);
        current.current.deleted = TokenIntervals.union(current.current.deleted, tokens);
    }

    /** @return the heap of the keys put since the last refresh started */
    long currentBytes()
    {
        return maps.current.bytes.get();
    }

    /** @return the heap of all the keys */
    long bytes()
    {
        Maps current = maps;
        return current.current.bytes.get() + current.previous.bytes.get();
    }
}
