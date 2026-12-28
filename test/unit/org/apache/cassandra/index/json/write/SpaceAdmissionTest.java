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

import static org.apache.cassandra.index.json.write.SpaceAdmission.CLOSES_AT;
import static org.apache.cassandra.index.json.write.SpaceAdmission.LONGEST;
import static org.assertj.core.api.Assertions.assertThat;

public class SpaceAdmissionTest
{
    private static final int MARK = 60;
    /** A clock can start anywhere, before 0 too. */
    private static final long START = -LONGEST / 2;

    private final SpaceAdmission admission = new SpaceAdmission();

    @Test
    public void testClosedUntilUnderTheMark()
    {
        assertThat(admission.isClosed(CLOSES_AT - 1, MARK, START)).isFalse();
        assertThat(admission.closedNanos(START)).isZero();
        assertThat(admission.isClosed(CLOSES_AT, MARK, START)).isTrue();
        assertThat(admission.isClosed(100, MARK, START + 1)).isTrue();
        assertThat(admission.isClosed(MARK, MARK, START + 10)).isTrue();
        assertThat(admission.closedNanos(START + 10)).isEqualTo(10);
        assertThat(admission.isClosed(MARK - 1, MARK, START + 20)).isFalse();
        assertThat(admission.isClosed(CLOSES_AT - 1, MARK, START + 30)).isFalse();
        assertThat(admission.closedNanos(START + 30)).isEqualTo(20);
    }

    @Test
    public void testClosedForALimitedTime()
    {
        assertThat(admission.isClosed(CLOSES_AT, MARK, START)).isTrue();
        assertThat(admission.isClosed(CLOSES_AT, MARK, START + LONGEST - 1)).isTrue();
        assertThat(admission.isClosed(CLOSES_AT, MARK, START + LONGEST)).isFalse();
        // it stays full, or does not go under the mark
        assertThat(admission.isClosed(100, MARK, START + 5 * LONGEST)).isFalse();
        assertThat(admission.isClosed(MARK, MARK, START + 5 * LONGEST)).isFalse();
        assertThat(admission.isClosed(CLOSES_AT, MARK, START + 5 * LONGEST)).isFalse();
        assertThat(admission.closedNanos(START + 5 * LONGEST)).isEqualTo(LONGEST);

        assertThat(admission.isClosed(MARK - 1, MARK, START + 6 * LONGEST)).isFalse();
        assertThat(admission.isClosed(CLOSES_AT, MARK, START + 7 * LONGEST)).isTrue();
        // with no write for long the time does not count beyond the limit
        assertThat(admission.closedNanos(START + 9 * LONGEST)).isEqualTo(2 * LONGEST);
        assertThat(admission.isClosed(0, MARK, START + 9 * LONGEST)).isFalse();
        assertThat(admission.closedNanos(START + 9 * LONGEST)).isEqualTo(2 * LONGEST);
    }

    /** A mark above the limit closes the admission from the mark on, and one of 100 when nothing more fits. */
    @Test
    public void testHighMark()
    {
        for (int mark : new int[]{ CLOSES_AT + 10, 100 })
        {
            assertThat(admission.isClosed(mark - 1, mark, START)).isFalse();
            assertThat(admission.isClosed(mark, mark, START)).isTrue();
            assertThat(admission.isClosed(mark - 1, mark, START)).isFalse();
        }
    }
}
