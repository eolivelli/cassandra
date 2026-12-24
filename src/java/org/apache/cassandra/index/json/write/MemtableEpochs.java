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

import java.lang.ref.WeakReference;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.function.Supplier;

import com.google.common.base.Preconditions;
import com.google.common.collect.MapMaker;

import org.apache.cassandra.db.memtable.Memtable;

/**
 * The epoch of each memtable of a table: a boot counter in the high 32 bits and a sequence in the low 32 bits. A
 * memtable gets its epoch the first time the index sees it, in the order of the table's list of memtables, so that a
 * memtable that is older than another one has a lower epoch. Epoch 0 stands for no memtable.
 * <p>
 * Thread-safe. A memtable is not kept alive by its epoch: one that the table no longer lists is forgotten when a new
 * one is numbered, or once it is collected.
 */
public final class MemtableEpochs
{
    private final long bootCounter;
    private final Supplier<Iterable<Memtable>> memtables;
    /** Replaced as a whole. Guarded by this. */
    private Map<Memtable, Long> epochs = new MapMaker().weakKeys().makeMap();
    /** Guarded by this. */
    private long sequence;
    /** The memtable asked for last, which the writes ask for again until it is switched. */
    private volatile Numbered last;

    /**
     * @param memtables the memtables of the table, flushing ones first, oldest first
     */
    public MemtableEpochs(long bootCounter, Supplier<Iterable<Memtable>> memtables)
    {
        Preconditions.checkArgument(bootCounter >= 0 && bootCounter <= 0xFFFFFFFFL, "Boot counter %s", bootCounter);
        this.bootCounter = bootCounter;
        this.memtables = memtables;
    }

    /**
     * @return the epoch of a memtable of the table
     * @throws IllegalStateException when the sequences of the boot are used up
     */
    public long epochOf(Memtable memtable)
    {
        Preconditions.checkNotNull(memtable, "No memtable");
        Numbered numbered = last;
        if (numbered != null && numbered.memtable.get() == memtable)
            return numbered.epoch;
        long epoch = number(memtable, true);
        last = new Numbered(memtable, epoch);
        return epoch;
    }

    /**
     * As {@link #epochOf}, for the memtable that a read found a version in: 0 when the memtable has no epoch and the
     * table no longer lists it, as its flush has ended or a truncate or a drop discarded it. Such a memtable gets no
     * new epoch, which would never end.
     */
    public long epochOfSource(Memtable memtable)
    {
        Preconditions.checkNotNull(memtable, "No memtable");
        Numbered numbered = last;
        if (numbered != null && numbered.memtable.get() == memtable)
            return numbered.epoch;
        return number(memtable, false);
    }

    /**
     * @param unlisted whether a memtable that the table does not list gets an epoch
     */
    private synchronized long number(Memtable memtable, boolean unlisted)
    {
        Long epoch = epochs.get(memtable);
        if (epoch != null)
            return epoch;

        // the epochs change only once all of them are known: what fails before leaves them as they were
        Map<Memtable, Long> listed = new IdentityHashMap<>();
        for (Memtable listedMemtable : memtables.get())
        {
            Long known = epochs.get(listedMemtable);
            listed.put(listedMemtable, known == null ? next() : known);
        }
        // a memtable that the table no longer lists, as one being discarded, still gets an epoch for a write
        if (!listed.containsKey(memtable) && unlisted)
            listed.put(memtable, next());
        Map<Memtable, Long> replaced = new MapMaker().weakKeys().makeMap();
        replaced.putAll(listed);
        epochs = replaced;
        Long numbered = listed.get(memtable);
        return numbered == null ? 0 : numbered;
    }

    private long next()
    {
        if (sequence == 0xFFFFFFFFL)
            throw new IllegalStateException("No epoch is left for this boot");
        return bootCounter << 32 | ++sequence;
    }

    private static final class Numbered
    {
        final WeakReference<Memtable> memtable;
        final long epoch;

        Numbered(Memtable memtable, long epoch)
        {
            this.memtable = new WeakReference<>(memtable);
            this.epoch = epoch;
        }
    }
}
