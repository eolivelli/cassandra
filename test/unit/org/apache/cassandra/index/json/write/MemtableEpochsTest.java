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

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.memtable.Memtable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

public class MemtableEpochsTest
{
    @Test
    public void testEpochsFollowTheOrderOfTheTable()
    {
        Memtable older = mock(Memtable.class);
        Memtable newer = mock(Memtable.class);
        List<Memtable> listed = new ArrayList<>(List.of(older, newer));
        MemtableEpochs epochs = new MemtableEpochs(7, () -> listed);

        // the newer one is seen first, but the older one has the lower epoch
        assertThat(epochs.epochOf(newer)).isEqualTo(7L << 32 | 2);
        assertThat(epochs.epochOf(older)).isEqualTo(7L << 32 | 1);
        assertThat(epochs.epochOf(newer)).isEqualTo(7L << 32 | 2);

        // the older one is flushed, a new one switched in
        Memtable next = mock(Memtable.class);
        listed.remove(older);
        listed.add(next);
        assertThat(epochs.epochOf(next)).isEqualTo(7L << 32 | 3);
        assertThat(epochs.epochOf(newer)).isEqualTo(7L << 32 | 2);

        // one that the table does not list still gets one
        assertThat(epochs.epochOf(mock(Memtable.class))).isEqualTo(7L << 32 | 4);
    }

    @Test
    public void testBootCounterRange()
    {
        assertThatThrownBy(() -> new MemtableEpochs(-1, List::of)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MemtableEpochs(1L << 32, List::of)).isInstanceOf(IllegalArgumentException.class);
        assertThat(new MemtableEpochs(0, List::of).epochOf(mock(Memtable.class))).isEqualTo(1);
    }

    /**
     * No memtable has no epoch: asking for one is refused and changes nothing, so the memtables keep theirs and the
     * next one gets the next epoch.
     */
    @Test
    public void testNoMemtableChangesNothing()
    {
        Memtable older = mock(Memtable.class);
        Memtable newer = mock(Memtable.class);
        List<Memtable> listed = new ArrayList<>(List.of(older, newer));
        MemtableEpochs epochs = new MemtableEpochs(1, () -> listed);
        assertThat(epochs.epochOf(newer)).isEqualTo(1L << 32 | 2);

        assertThatThrownBy(() -> epochs.epochOf(null)).isInstanceOf(NullPointerException.class);
        assertThat(epochs.epochOf(older)).isEqualTo(1L << 32 | 1);
        assertThat(epochs.epochOf(newer)).isEqualTo(1L << 32 | 2);
        Memtable next = mock(Memtable.class);
        listed.add(next);
        assertThat(epochs.epochOf(next)).isEqualTo(1L << 32 | 3);
    }

    /**
     * A memtable keeps its epoch once the table no longer lists it, until its end comes. The epochs end in any order.
     */
    @Test
    public void testEnds()
    {
        Memtable older = mock(Memtable.class);
        Memtable newer = mock(Memtable.class);
        List<Memtable> listed = new ArrayList<>(List.of(older, newer));
        MemtableEpochs epochs = new MemtableEpochs(7, () -> listed);
        assertThat(epochs.knownEpochOf(newer)).isZero();
        long second = epochs.epochOf(newer);
        long first = epochs.epochOf(older);
        assertThat(epochs.hasEnded(MemtableEpochs.lastBefore(7))).isTrue();
        assertThat(epochs.hasEnded(first)).isFalse();
        assertThat(epochs.openAndUnlisted()).isEmpty();

        listed.clear();
        Memtable next = mock(Memtable.class);
        listed.add(next);
        long third = epochs.epochOf(next);
        assertThat(third).isEqualTo(7L << 32 | 3);
        assertThat(epochs.knownEpochOf(older)).isEqualTo(first);
        assertThat(epochs.epochOf(older)).isEqualTo(first);
        assertThat(epochs.openAndUnlisted()).containsExactly(first, second);

        epochs.end(second);
        assertThat(epochs.hasEnded(first)).isFalse();
        assertThat(epochs.hasEnded(second)).isTrue();
        assertThat(epochs.openAndUnlisted()).containsExactly(first);
        epochs.end(first);
        assertThat(epochs.hasEnded(first)).isTrue();
        assertThat(epochs.hasEnded(second)).isTrue();
        assertThat(epochs.hasEnded(third)).isFalse();
        epochs.end(first);
        assertThat(epochs.openAndUnlisted()).isEmpty();
    }
}
