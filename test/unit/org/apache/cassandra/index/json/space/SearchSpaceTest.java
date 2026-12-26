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


package org.apache.cassandra.index.json.space;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The accounting of the bytes of rows that a coordinator holds.
 */
public class SearchSpaceTest
{
    private final SearchSpace space = new SearchSpace(100, 40, () -> 7);

    @Test
    public void testReservations()
    {
        assertThat(space.reserveUpTo(10, 60)).isEqualTo(60);
        // what is free, if it is enough
        assertThat(space.reserveUpTo(10, 60)).isEqualTo(40);
        assertThat(space.reserveUpTo(1, 1)).isZero();
        space.release(9);
        assertThat(space.reserveUpTo(10, 10)).isZero();
        assertThat(space.reserved()).isEqualTo(91);

        // beyond the space: nothing is given until enough is released
        space.reserveAnyway(29);
        assertThat(space.reserved()).isEqualTo(120);
        assertThat(space.reserveUpTo(1, 1)).isZero();
        space.release(21);
        assertThat(space.reserveUpTo(1, 5)).isEqualTo(1);
        space.release(100);
        assertThat(space.reserved()).isZero();
        assertThatThrownBy(() -> space.release(1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testLimits()
    {
        assertThat(space.maxPerStatement()).isEqualTo(40);
        assertThat(space.maxWaitNanos()).isEqualTo(7);
        assertThat(space.name()).isEqualTo("search_space");
    }
}
