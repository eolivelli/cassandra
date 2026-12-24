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

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class QueueSpaceTest
{
    @Test
    public void testEachTableHasItsShareOfHalfTheSpace()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share first = space.register("first", 10);
        assertThat(first.guaranteed()).isEqualTo(50);
        QueueSpace.Share second = space.register("second", 10);
        assertThat(first.guaranteed()).isEqualTo(25);
        assertThat(second.guaranteed()).isEqualTo(25);

        // the first table takes its share and the whole common part
        assertThat(first.tryReserve(75)).isTrue();
        assertThat(first.tryReserve(1)).isFalse();
        // the second one still has its share, and no more
        assertThat(second.tryReserve(25)).isTrue();
        assertThat(second.tryReserve(1)).isFalse();
        assertThat(space.used()).isEqualTo(100);

        // what the first one gives back from the common part is for both
        first.release(10);
        assertThat(second.tryReserve(10)).isTrue();
        assertThat(first.tryReserve(1)).isFalse();
        first.release(65);
        second.release(35);
        assertThat(space.used()).isZero();
    }

    @Test
    public void testMinimumAboveTheEqualShare()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share large = space.register("large", 40);
        QueueSpace.Share small = space.register("small", 0);
        assertThat(large.guaranteed()).isEqualTo(40);
        assertThat(small.guaranteed()).isEqualTo(25);

        // the common part is what the shares leave
        assertThat(small.tryReserve(25 + 35)).isTrue();
        assertThat(small.tryReserve(1)).isFalse();
        assertThat(large.tryReserve(40)).isTrue();
        assertThat(large.tryReserve(1)).isFalse();
    }

    @Test
    public void testClosedShareCountsUntilReleased()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share gone = space.register("gone", 0);
        QueueSpace.Share kept = space.register("kept", 0);
        assertThat(gone.tryReserve(60)).isTrue();

        gone.close();
        assertThat(gone.tryReserve(1)).isFalse();
        assertThat(kept.guaranteed()).isEqualTo(25);
        assertThat(kept.tryReserve(41)).isFalse();
        assertThat(kept.tryReserve(40)).isTrue();

        // once it holds nothing, its share goes to the others
        gone.release(60);
        assertThat(kept.guaranteed()).isEqualTo(50);
        assertThat(kept.tryReserve(60)).isTrue();
        assertThat(kept.tryReserve(1)).isFalse();
    }

    @Test
    public void testNewTableShrinksTheShares()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share first = space.register("first", 0);
        assertThat(first.tryReserve(50)).isTrue();
        QueueSpace.Share second = space.register("second", 0);

        // the first table holds 25 beyond its new share, out of the common part of 50
        assertThat(second.tryReserve(25 + 25)).isTrue();
        assertThat(second.tryReserve(1)).isFalse();
        assertThat(first.tryReserve(1)).isFalse();
    }

    @Test
    public void testReleaseMoreThanHeld()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share share = space.register("t", 0);
        assertThat(share.tryReserve(5)).isTrue();
        assertThatThrownBy(() -> share.release(6)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new QueueSpace(0)).isInstanceOf(IllegalArgumentException.class);
    }
}
