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
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.function.Supplier;

import com.google.common.base.Preconditions;
import com.google.common.collect.MapMaker;

import org.apache.cassandra.db.memtable.Memtable;

/**
 * The epoch of each memtable of a table: a boot counter in the high 32 bits and a sequence in the low 32 bits. A
 * memtable gets its epoch the first time the index sees it, in the order of the table's list of memtables, so that a
 * memtable that is older than another one has a lower epoch. Epoch 0 stands for no memtable.
 * <p>
 * An epoch ends once the versions of its memtable are in live sstables, or will never be: see {@link #end}. Those that
 * have ended are kept as a low-water mark, up to which every epoch has ended, and the ones above it.
 * <p>
 * Thread-safe. A memtable is not kept alive by its epoch, and keeps the one it has, also once the table no longer lists
 * it.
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
    /** Every epoch up to this one has ended, those of the earlier boots included. Written under {@link #ended}. */
    private volatile long lowWaterMark;
    /** The epochs above the mark that have ended. */
    private final NavigableSet<Long> ended = new ConcurrentSkipListSet<>();

    /**
     * @param memtables the memtables of the table, flushing ones first, oldest first
     */
    public MemtableEpochs(long bootCounter, Supplier<Iterable<Memtable>> memtables)
    {
        Preconditions.checkArgument(bootCounter >= 0 && bootCounter <= 0xFFFFFFFFL, "Boot counter %s", bootCounter);
        this.bootCounter = bootCounter;
        this.memtables = memtables;
        this.lowWaterMark = lastBefore(bootCounter);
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
     * @return the epoch of a memtable that has one, 0 for another, which gets none
     */
    public synchronized long knownEpochOf(Memtable memtable)
    {
        Long epoch = epochs.get(memtable);
        return epoch == null ? 0 : epoch;
    }

    /**
     * @return the epochs that have not ended whose memtable the table no longer lists, lowest first
     */
    public synchronized List<Long> openAndUnlisted()
    {
        Map<Memtable, Long> unlisted = new IdentityHashMap<>(epochs);
        for (Memtable memtable : memtables.get())
            unlisted.remove(memtable);
        List<Long> open = new ArrayList<>();
        for (long epoch : unlisted.values())
        {
            if (!hasEnded(epoch))
                open.add(epoch);
        }
        Collections.sort(open);
        return open;
    }

    /** The epoch has ended. */
    public void end(long epoch)
    {
        synchronized (ended)
        {
            if (epoch <= lowWaterMark)
                return;
            ended.add(epoch);
            while (ended.contains(lowWaterMark + 1))
            {
                // the mark first: a reader finds the epoch in one of the two, or takes it for open
                lowWaterMark++;
                ended.remove(lowWaterMark);
            }
        }
    }

    /**
     * @return whether the epoch has ended; it takes no lock, and may miss one that ends meanwhile
     */
    public boolean hasEnded(long epoch)
    {
        return epoch <= lowWaterMark || ended.contains(epoch);
    }

    /**
     * @return what every epoch of the boot is above, and no epoch of an earlier one
     */
    public static long lastBefore(long bootCounter)
    {
        return bootCounter << 32;
    }

    /**
     * @param unlisted whether a memtable that the table does not list gets an epoch
     */
    private synchronized long number(Memtable memtable, boolean unlisted)
    {
        Long epoch = epochs.get(memtable);
        if (epoch != null)
            return epoch;

        // the epochs change only once all of them are known: what fails before leaves them as they were. The memtables
        // that the table no longer lists keep theirs, whose end may still come
        Map<Memtable, Long> listed = new IdentityHashMap<>(epochs);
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
