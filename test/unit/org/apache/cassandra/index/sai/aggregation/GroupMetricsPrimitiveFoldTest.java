/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.aggregation;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.index.sai.disk.v1.ColumnValuesReader;
import org.apache.cassandra.index.sai.disk.v1.ColumnValuesWriter;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Pins the equivalence of the primitive-space metric fold ({@link GroupMetrics.Partial#addEncoded(long)},
 * opensearch-catchup PERF-FU5) with the ByteBuffer path it replaces on the sstable-cursor fast path
 * ({@code addRaw(ColumnValuesReader.toRawValue(encoded, type))}): for every eligible type, randomized value
 * streams (including the IEEE edge cases: NaN, sign-bit-set NaN payloads, -0.0/+0.0, ±Infinity, MIN/MAX_VALUE)
 * must produce byte-identical serialized partials and rendered aggregates, under pure-encoded, pure-raw and
 * interleaved folds, and across merges.
 */
public class GroupMetricsPrimitiveFoldTest
{
    private static final int ITERATIONS = 200;
    private static final int MAX_VALUES_PER_ITERATION = 64;

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testInt()
    {
        int[] edge = { Integer.MIN_VALUE, -1, 0, 1, Integer.MAX_VALUE };
        checkType(Int32Type.instance, random -> {
            int v = random.nextInt(4) == 0 ? edge[random.nextInt(edge.length)] : random.nextInt();
            return Int32Type.instance.decompose(v);
        });
    }

    @Test
    public void testBigint()
    {
        long[] edge = { Long.MIN_VALUE, -1, 0, 1, Long.MAX_VALUE };
        checkType(LongType.instance, random -> {
            long v = random.nextInt(4) == 0 ? edge[random.nextInt(edge.length)] : random.nextLong();
            return LongType.instance.decompose(v);
        });
    }

    /** Long sums crossing the overflow-to-BigInteger fallback must stay identical through the primitive path. */
    @Test
    public void testBigintSumOverflow()
    {
        long[] values = { Long.MAX_VALUE, Long.MAX_VALUE, 17, Long.MIN_VALUE, -1, Long.MIN_VALUE, 42 };
        List<ByteBuffer> raws = new ArrayList<>();
        for (long v : values)
            raws.add(LongType.instance.decompose(v));
        checkStream(LongType.instance, raws, new Random(42));
    }

    @Test
    public void testTimestamp()
    {
        long[] edge = { Long.MIN_VALUE, -1, 0, 1, Long.MAX_VALUE };
        checkType(TimestampType.instance, random -> {
            long v = random.nextInt(4) == 0 ? edge[random.nextInt(edge.length)] : random.nextLong();
            return ByteBufferUtil.bytes(v);
        });
    }

    @Test
    public void testBoolean()
    {
        checkType(BooleanType.instance, random -> BooleanType.instance.decompose(random.nextBoolean()));
    }

    @Test
    public void testFloat()
    {
        // raw IEEE bit patterns, including a sign-bit-set NaN payload (writable via the raw protocol; sorts
        // below -Infinity in the byte-comparable encoding but canonicalizes in Float.compare, see d101d07dca)
        int[] edgeBits = { Float.floatToRawIntBits(Float.NaN),
                           0xFFC00000,                       // sign-set NaN payload
                           0x7FC00001,                       // non-canonical NaN payload
                           Float.floatToRawIntBits(Float.POSITIVE_INFINITY),
                           Float.floatToRawIntBits(Float.NEGATIVE_INFINITY),
                           Float.floatToRawIntBits(0.0f),
                           Float.floatToRawIntBits(-0.0f),
                           Float.floatToRawIntBits(Float.MIN_VALUE),
                           Float.floatToRawIntBits(Float.MAX_VALUE),
                           Float.floatToRawIntBits(-Float.MAX_VALUE) };
        checkType(FloatType.instance, random -> {
            int bits = random.nextInt(3) == 0
                       ? edgeBits[random.nextInt(edgeBits.length)]
                       : Float.floatToRawIntBits((random.nextFloat() - 0.5f) * 2e6f);
            return ByteBufferUtil.bytes(bits);
        });
    }

    @Test
    public void testDouble()
    {
        long[] edgeBits = { Double.doubleToRawLongBits(Double.NaN),
                            0xFFF8000000000000L,             // sign-set NaN payload
                            0x7FF8000000000001L,             // non-canonical NaN payload
                            Double.doubleToRawLongBits(Double.POSITIVE_INFINITY),
                            Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY),
                            Double.doubleToRawLongBits(0.0d),
                            Double.doubleToRawLongBits(-0.0d),
                            Double.doubleToRawLongBits(Double.MIN_VALUE),
                            Double.doubleToRawLongBits(Double.MAX_VALUE),
                            Double.doubleToRawLongBits(-Double.MAX_VALUE) };
        checkType(DoubleType.instance, random -> {
            long bits = random.nextInt(3) == 0
                        ? edgeBits[random.nextInt(edgeBits.length)]
                        : Double.doubleToRawLongBits((random.nextDouble() - 0.5) * 2e12);
            return ByteBufferUtil.bytes(bits);
        });
    }

    /** Reversed types invert type.compare; the primitive fold must decline them and keep the addRaw path. */
    @Test
    public void testReversedTypeNotEligible()
    {
        assertFalse(new GroupMetrics.Partial(ReversedType.getInstance(Int32Type.instance)).supportsAddEncoded());
    }

    /**
     * Types whose fixed index encoding does not fit an encoded long are not {@code COLUMN_VALUES}-eligible
     * (tinyint/smallint/date/time fall to {@code TypeUtil.DEFAULT_FIXED_LENGTH} = 16), so the primitive fold
     * must decline them too.
     */
    @Test
    public void testWideEncodingsNotEligible()
    {
        assertFalse(new GroupMetrics.Partial(ByteType.instance).supportsAddEncoded());
        assertFalse(new GroupMetrics.Partial(ShortType.instance).supportsAddEncoded());
        assertFalse(new GroupMetrics.Partial(SimpleDateType.instance).supportsAddEncoded());
        assertFalse(new GroupMetrics.Partial(TimeType.instance).supportsAddEncoded());
    }

    private interface RawGenerator
    {
        /** A random raw serialized (possibly null) value of the type. */
        ByteBuffer generate(Random random);
    }

    private static void checkType(AbstractType<?> type, RawGenerator generator)
    {
        assertTrue("expected a primitive fold for " + type.asCQL3Type(),
                   new GroupMetrics.Partial(type).supportsAddEncoded());

        Random random = new Random(type.getClass().getName().hashCode() * 31L + 4242);
        for (int iteration = 0; iteration < ITERATIONS; iteration++)
        {
            int n = random.nextInt(MAX_VALUES_PER_ITERATION + 1);
            List<ByteBuffer> raws = new ArrayList<>(n);
            for (int i = 0; i < n; i++)
            {
                // nulls: a null metric cell simply does not reach the fold (the presence bitmap gates it);
                // model it by skipping the value on both paths
                if (random.nextInt(8) == 0)
                    continue;
                raws.add(generator.generate(random));
            }
            checkStream(type, raws, random);
        }
    }

    /**
     * Folds the same encoded-value stream through the primitive path and the ByteBuffer path (plus an
     * interleaved fold and a merge of split partials) and asserts byte-identical results.
     */
    private static void checkStream(AbstractType<?> type, List<ByteBuffer> raws, Random random)
    {
        // Round every raw value through the exact COLUMN_VALUES encoding the fold reads: the fixed-width
        // byte-comparable index encoding packed into a zero-extended long (ColumnValuesWriter.encode)
        long[] encoded = new long[raws.size()];
        byte[] buffer = new byte[TypeUtil.fixedSizeOf(type)];
        for (int i = 0; i < raws.size(); i++)
        {
            TypeUtil.toComparableBytes(TypeUtil.asIndexBytes(raws.get(i).duplicate(), type), type, buffer);
            encoded[i] = ColumnValuesWriter.encode(buffer, buffer.length);
        }

        GroupMetrics.Partial viaEncoded = new GroupMetrics.Partial(type);
        GroupMetrics.Partial viaRaw = new GroupMetrics.Partial(type);
        GroupMetrics.Partial interleaved = new GroupMetrics.Partial(type);
        GroupMetrics.Partial splitEncodedA = new GroupMetrics.Partial(type);
        GroupMetrics.Partial splitEncodedB = new GroupMetrics.Partial(type);
        GroupMetrics.Partial splitRawA = new GroupMetrics.Partial(type);
        GroupMetrics.Partial splitRawB = new GroupMetrics.Partial(type);
        int splitPoint = raws.isEmpty() ? 0 : random.nextInt(raws.size() + 1);
        for (int i = 0; i < encoded.length; i++)
        {
            viaEncoded.addEncoded(encoded[i]);
            viaRaw.addRaw(ColumnValuesReader.toRawValue(encoded[i], type));
            if (random.nextBoolean())
                interleaved.addEncoded(encoded[i]);
            else
                interleaved.addRaw(ColumnValuesReader.toRawValue(encoded[i], type));
            (i < splitPoint ? splitEncodedA : splitEncodedB).addEncoded(encoded[i]);
            (i < splitPoint ? splitRawA : splitRawB).addRaw(ColumnValuesReader.toRawValue(encoded[i], type));
        }
        splitEncodedA.merge(splitEncodedB);
        splitRawA.merge(splitRawB);

        assertPartialsEqual(type, viaRaw, viaEncoded, "addEncoded");
        assertPartialsEqual(type, viaRaw, interleaved, "interleaved addRaw/addEncoded");
        // Merging two compensated float sums is deliberately NOT identical to one sequential fold (see the
        // GroupMetrics javadoc on Kahan non-associativity), so merged partials are pinned against the identically
        // split addRaw baseline, not the single-stream one.
        assertPartialsEqual(type, splitRawA, splitEncodedA, "merged split partials");
    }

    private static void assertPartialsEqual(AbstractType<?> type, GroupMetrics.Partial expected, GroupMetrics.Partial actual, String label)
    {
        String context = type.asCQL3Type() + " / " + label;
        assertEquals(context + ": serialized partial", expected.serialize(), actual.serialize());
        assertEquals(context + ": count", expected.renderCount(), actual.renderCount());
        assertEquals(context + ": min", expected.renderMin(), actual.renderMin());
        assertEquals(context + ": max", expected.renderMax(), actual.renderMax());
        if (expected.kind != GroupMetrics.Kind.ORDER_ONLY)
        {
            assertEquals(context + ": sum", expected.renderSum(), actual.renderSum());
            assertEquals(context + ": avg", expected.renderAvg(), actual.renderAvg());
        }
    }
}
