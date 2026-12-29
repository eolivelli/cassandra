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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which replicas count as overloaded in the admission of a write, and the pressures that they reported.
 */
public class ReplicaPressuresTest
{
    private static final long TTL = 1000;

    private static InetAddressAndPort first;
    private static InetAddressAndPort second;

    private final ReplicaPressures pressures = new ReplicaPressures();

    @BeforeClass
    public static void setUp() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        first = InetAddressAndPort.getByName("127.0.0.1");
        second = InetAddressAndPort.getByName("127.0.0.2");
    }

    @Test
    public void testMoreThanHalfOverTheMark()
    {
        assertThat(IndexWrites.isOverloaded(0, 0, 1)).isFalse();
        assertThat(IndexWrites.isOverloaded(1, 0, 1)).isTrue();
        assertThat(IndexWrites.isOverloaded(1, 0, 2)).isFalse();
        assertThat(IndexWrites.isOverloaded(2, 0, 2)).isTrue();
        assertThat(IndexWrites.isOverloaded(0, 1, 2)).isFalse();
        assertThat(IndexWrites.isOverloaded(1, 1, 2)).isTrue();
        assertThat(IndexWrites.isOverloaded(1, 0, 3)).isFalse();
        assertThat(IndexWrites.isOverloaded(2, 0, 3)).isTrue();
        assertThat(IndexWrites.isOverloaded(0, 0, 0)).isFalse();
    }

    @Test
    public void testOnlyReplicaFailed()
    {
        assertThat(IndexWrites.isOverloaded(0, 1, 1)).isFalse();
    }

    @Test
    public void testOneOfThreeFailed()
    {
        assertThat(IndexWrites.isOverloaded(0, 1, 3)).isFalse();
    }

    @Test
    public void testOneFailedAndOneOverTheMark()
    {
        assertThat(IndexWrites.isOverloaded(1, 1, 3)).isTrue();
    }

    @Test
    public void testTwoFailedAndTheThirdUnderTheMark()
    {
        assertThat(IndexWrites.isOverloaded(0, 2, 3)).isFalse();
    }

    @Test
    public void testTwoFailedAndTheThirdOverTheMark()
    {
        assertThat(IndexWrites.isOverloaded(1, 2, 3)).isTrue();
    }

    /** A figure counts for the tokens of its slice, from its replica, until it is as old as the time to keep it. */
    @Test
    public void testFigureOfASlice()
    {
        assertThat(pressures.isEmpty(0, TTL)).isTrue();
        assertThat(pressures.percent(first, token(5), 0, TTL)).isZero();
        // a clock can be negative
        pressures.add(first, reported(0, 10, 70), -5, TTL);
        assertThat(pressures.isEmpty(-5, TTL)).isFalse();
        assertThat(pressures.percent(first, token(5), 0, TTL)).isEqualTo(70);
        assertThat(pressures.percent(first, token(10), 0, TTL)).isEqualTo(70);
        assertThat(pressures.percent(first, token(0), 0, TTL)).isZero();
        assertThat(pressures.percent(first, token(11), 0, TTL)).isZero();
        assertThat(pressures.percent(second, token(5), 0, TTL)).isZero();
        assertThat(pressures.percent(first, token(5), TTL - 6, TTL)).isEqualTo(70);
        assertThat(pressures.isEmpty(TTL - 6, TTL)).isFalse();
        assertThat(pressures.percent(first, token(5), TTL - 5, TTL)).isZero();
        assertThat(pressures.isEmpty(TTL - 5, TTL)).isTrue();
    }

    /**
     * The last figure of a slice replaces the others; with slices that overlap, as after a split, the highest counts.
     */
    @Test
    public void testLastFigureOfASliceAndHighestOfThose()
    {
        pressures.add(first, reported(0, 10, 90), 0, TTL);
        pressures.add(first, reported(0, 10, 60), 1, TTL);
        assertThat(pressures.percent(first, token(5), 2, TTL)).isEqualTo(60);
        pressures.add(first, reported(0, 5, 80), 2, TTL);
        assertThat(pressures.percent(first, token(5), 3, TTL)).isEqualTo(80);
        assertThat(pressures.percent(first, token(6), 3, TTL)).isEqualTo(60);
        // the slice of the whole ring has equal bounds
        pressures.add(second, reported(Long.MIN_VALUE, Long.MIN_VALUE, 65), 3, TTL);
        assertThat(pressures.percent(second, token(123), 3, TTL)).isEqualTo(65);
    }

    /** Old slices, and replicas without another one, are forgotten once any replica reports a new one. */
    @Test
    public void testOldFiguresGoWithANewSlice()
    {
        pressures.add(first, reported(0, 10, 90), 0, TTL);
        pressures.add(second, reported(0, 10, 90), 0, TTL);
        pressures.add(second, reported(10, 20, 80), 5, TTL);
        assertThat(pressures.size()).isEqualTo(5);
        // no new slice
        pressures.add(second, reported(10, 20, 80), TTL, TTL);
        assertThat(pressures.size()).isEqualTo(5);
        pressures.add(second, reported(20, 30, 70), TTL, TTL);
        assertThat(pressures.size()).isEqualTo(3);
        assertThat(pressures.percent(second, token(15), TTL, TTL)).isEqualTo(80);
        assertThat(pressures.percent(second, token(25), TTL, TTL)).isEqualTo(70);
    }

    private static Token token(long value)
    {
        return new LongToken(value);
    }

    /** For its slice, until its next report without the flag or until the report is too old. */
    @Test
    public void testReplicaThatRefusesAlone()
    {
        Range<Token> slice = new Range<>(token(0), token(10));
        pressures.add(first, new Index.ReportedPressure(slice, 80, true), 0, TTL);
        pressures.add(first, reported(10, 20, 90), 0, TTL);
        assertThat(pressures.refusesAlone(first, token(10), TTL - 1, TTL)).isTrue();
        assertThat(pressures.refusesAlone(first, token(10), TTL, TTL)).isFalse();
        assertThat(pressures.refusesAlone(first, token(11), 0, TTL)).isFalse();
        assertThat(pressures.refusesAlone(second, token(10), 0, TTL)).isFalse();
        pressures.add(first, new Index.ReportedPressure(slice, 80), 1, TTL);
        assertThat(pressures.refusesAlone(first, token(10), 1, TTL)).isFalse();
    }

    /** For its slice, until its next report or until the report is too old. */
    @Test
    public void testReplicaThatDoesNotServeASlice()
    {
        Range<Token> slice = new Range<>(token(0), token(10));
        pressures.add(first, new Index.ReportedPressure(slice, 0, false, false), 0, TTL);
        assertThat(pressures.isHealing(first, token(10), TTL - 1, TTL)).isTrue();
        assertThat(pressures.isHealing(first, token(10), TTL, TTL)).isFalse();
        assertThat(pressures.isHealing(first, token(11), 0, TTL)).isFalse();
        assertThat(pressures.isHealing(second, token(10), 0, TTL)).isFalse();
        pressures.add(first, new Index.ReportedPressure(slice, 0), 1, TTL);
        assertThat(pressures.isHealing(first, token(10), 1, TTL)).isFalse();
    }

    private static Index.ReportedPressure reported(long start, long end, int percent)
    {
        return new Index.ReportedPressure(new Range<>(token(start), token(end)), percent);
    }
}
