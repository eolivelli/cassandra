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

package org.apache.cassandra.index.sai.aggregation.facets;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.index.sai.utils.TypeUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the bucket id monotonicity contract of {@link NumericFacetFunction} over the byte-comparable index
 * encoding ({@code BKDReader.BucketFunction}: "ids must ascend with values"). The fully-contained shortcut of the
 * kd-tree bucket counting relies on it: a cell whose min and max packed values map to the same bucket id is counted
 * entirely into that bucket.
 * <p>
 * The interesting inputs are NaN bit patterns with the sign bit set: the raw protocol accepts them (float/double
 * validate length only), the sortable encoding orders them <b>below -Infinity</b>, and Java canonicalizes them to
 * the sign-clear NaN — which sorts <b>above +Infinity</b> — as soon as the bits become a {@code double}. Bucketing
 * them as NaN would therefore break monotonicity; they must map to a dedicated bottom bucket instead.
 */
public class NumericFacetFunctionTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.clientInitialization();
    }

    /** Raw IEEE 754 double bit patterns in ascending index-encoding order. */
    private static final long[] DOUBLE_BITS_IN_ENCODED_ORDER = new long[]
    {
        0xFFFFFFFFFFFFFFFFL,                                    // sign-set NaN, all-ones payload: the encoded minimum
        0xFFF8000000000000L,                                    // sign-set NaN, canonical payload
        0xFFF0000000000001L,                                    // sign-set NaN, minimal payload
        Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY),
        Double.doubleToRawLongBits(-Double.MAX_VALUE),
        Double.doubleToRawLongBits(-5.5),
        Double.doubleToRawLongBits(-0.0),
        Double.doubleToRawLongBits(0.0),
        Double.doubleToRawLongBits(1.5),
        Double.doubleToRawLongBits(100.25),
        Double.doubleToRawLongBits(Double.MAX_VALUE),
        Double.doubleToRawLongBits(Double.POSITIVE_INFINITY),
        Double.doubleToRawLongBits(Double.NaN)                  // canonical (sign-clear) NaN: the encoded maximum
    };

    /** Raw IEEE 754 float bit patterns in ascending index-encoding order. */
    private static final int[] FLOAT_BITS_IN_ENCODED_ORDER = new int[]
    {
        0xFFFFFFFF,                                             // sign-set NaN, all-ones payload: the encoded minimum
        0xFFC00000,                                             // sign-set NaN, canonical payload
        0xFF800001,                                             // sign-set NaN, minimal payload
        Float.floatToRawIntBits(Float.NEGATIVE_INFINITY),
        Float.floatToRawIntBits(-Float.MAX_VALUE),
        Float.floatToRawIntBits(-5.5f),
        Float.floatToRawIntBits(-0.0f),
        Float.floatToRawIntBits(0.0f),
        Float.floatToRawIntBits(1.5f),
        Float.floatToRawIntBits(100.25f),
        Float.floatToRawIntBits(Float.MAX_VALUE),
        Float.floatToRawIntBits(Float.POSITIVE_INFINITY),
        Float.floatToRawIntBits(Float.NaN)                      // canonical (sign-clear) NaN: the encoded maximum
    };

    private static ByteBuffer rawDouble(long bits)
    {
        return (ByteBuffer) ByteBuffer.allocate(Double.BYTES).putLong(bits).flip();
    }

    private static ByteBuffer rawFloat(int bits)
    {
        return (ByteBuffer) ByteBuffer.allocate(Float.BYTES).putInt(bits).flip();
    }

    /** The fixed-width byte-comparable index encoding of a raw serialized value (kd-tree packed value bytes). */
    private static byte[] encoded(ByteBuffer raw, AbstractType<?> type, int width)
    {
        byte[] bytes = new byte[width];
        TypeUtil.toComparableBytes(TypeUtil.asIndexBytes(raw.duplicate(), type), type, bytes);
        return bytes;
    }

    private interface RawValues
    {
        ByteBuffer raw(int i);

        int count();
    }

    private static void assertMonotonicOverEncodedOrder(NumericFacetFunction function, AbstractType<?> type, RawValues values)
    {
        byte[] previousEncoded = null;
        long previousId = Long.MIN_VALUE;
        for (int i = 0; i < values.count(); i++)
        {
            ByteBuffer raw = values.raw(i);
            byte[] enc = encoded(raw, type, function.encodedWidth());

            // Sanity of the premise: the pattern sequence really is ascending in the encoded (packed value) order
            if (previousEncoded != null)
                assertThat(Arrays.compareUnsigned(previousEncoded, enc))
                    .as("test patterns must ascend in encoded order at index %d", i)
                    .isLessThan(0);

            long id = function.bucketIdOfEncoded(enc, 0);
            assertThat(id)
                .as("bucket ids must not decrease with the encoded order (index %d)", i)
                .isGreaterThanOrEqualTo(previousId);

            // The conflict-resolution path (raw serialized values) must agree with the scan path (encoded bytes)
            assertThat(function.bucketIdOfValue(raw.duplicate()))
                .as("bucketIdOfValue must agree with bucketIdOfEncoded (index %d)", i)
                .isEqualTo(id);

            previousEncoded = enc;
            previousId = id;
        }
    }

    @Test
    public void testDoubleHistogramMonotonicOverEncodedOrder()
    {
        NumericFacetFunction histogram = NumericFacetFunction.create("f", NumericFacetFunction.Kind.HISTOGRAM,
                                                                     DoubleType.instance, List.of("2.5"));
        assertMonotonicOverEncodedOrder(histogram, DoubleType.instance,
                                        new RawValues()
                                        {
                                            public ByteBuffer raw(int i) { return rawDouble(DOUBLE_BITS_IN_ENCODED_ORDER[i]); }
                                            public int count() { return DOUBLE_BITS_IN_ENCODED_ORDER.length; }
                                        });

        // Sign-set NaN patterns take the dedicated bottom bucket, strictly below the -Infinity bucket; the
        // canonical NaN keeps its documented top bucket, strictly above the +Infinity bucket
        long signSetNaN = histogram.bucketIdOfEncoded(encoded(rawDouble(0xFFF8000000000000L), DoubleType.instance, 8), 0);
        long negativeInfinity = histogram.bucketIdOfEncoded(encoded(rawDouble(Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY)), DoubleType.instance, 8), 0);
        long positiveInfinity = histogram.bucketIdOfEncoded(encoded(rawDouble(Double.doubleToRawLongBits(Double.POSITIVE_INFINITY)), DoubleType.instance, 8), 0);
        long canonicalNaN = histogram.bucketIdOfEncoded(encoded(rawDouble(Double.doubleToRawLongBits(Double.NaN)), DoubleType.instance, 8), 0);
        assertThat(signSetNaN).isEqualTo(Long.MIN_VALUE);
        assertThat(signSetNaN).isLessThan(negativeInfinity);
        assertThat(canonicalNaN).isGreaterThan(positiveInfinity);
        // Both NaN buckets render as "NaN" (they are the same value, only their encodings sit at opposite ends)
        assertThat(histogram.renderKey(signSetNaN)).isEqualTo("NaN");
        assertThat(histogram.renderKey(canonicalNaN)).isEqualTo("NaN");
    }

    @Test
    public void testDoubleRangeMonotonicOverEncodedOrder()
    {
        NumericFacetFunction range = NumericFacetFunction.create("f", NumericFacetFunction.Kind.RANGE,
                                                                 DoubleType.instance, List.of("-1.5", "0.5", "2.5"));
        assertMonotonicOverEncodedOrder(range, DoubleType.instance,
                                        new RawValues()
                                        {
                                            public ByteBuffer raw(int i) { return rawDouble(DOUBLE_BITS_IN_ENCODED_ORDER[i]); }
                                            public int count() { return DOUBLE_BITS_IN_ENCODED_ORDER.length; }
                                        });

        // Sign-set NaN patterns fall below the first bound (no bucket, like -Infinity); the canonical NaN keeps
        // its documented place in the unbounded last bucket (above +Infinity in the double order)
        long signSetNaN = range.bucketIdOfEncoded(encoded(rawDouble(0xFFF8000000000000L), DoubleType.instance, 8), 0);
        long canonicalNaN = range.bucketIdOfEncoded(encoded(rawDouble(Double.doubleToRawLongBits(Double.NaN)), DoubleType.instance, 8), 0);
        assertThat(signSetNaN).isEqualTo(NumericFacetFunction.NO_BUCKET);
        assertThat(range.isNoBucket(signSetNaN)).isTrue();
        assertThat(canonicalNaN).isEqualTo(2); // the [2.5, +inf) bucket ordinal
    }

    @Test
    public void testFloatHistogramMonotonicOverEncodedOrder()
    {
        NumericFacetFunction histogram = NumericFacetFunction.create("f", NumericFacetFunction.Kind.HISTOGRAM,
                                                                     FloatType.instance, List.of("2.5"));
        assertMonotonicOverEncodedOrder(histogram, FloatType.instance,
                                        new RawValues()
                                        {
                                            public ByteBuffer raw(int i) { return rawFloat(FLOAT_BITS_IN_ENCODED_ORDER[i]); }
                                            public int count() { return FLOAT_BITS_IN_ENCODED_ORDER.length; }
                                        });

        long signSetNaN = histogram.bucketIdOfEncoded(encoded(rawFloat(0xFFC00000), FloatType.instance, 4), 0);
        long negativeInfinity = histogram.bucketIdOfEncoded(encoded(rawFloat(Float.floatToRawIntBits(Float.NEGATIVE_INFINITY)), FloatType.instance, 4), 0);
        assertThat(signSetNaN).isEqualTo(Long.MIN_VALUE);
        assertThat(signSetNaN).isLessThan(negativeInfinity);
    }

    @Test
    public void testFloatRangeMonotonicOverEncodedOrder()
    {
        NumericFacetFunction range = NumericFacetFunction.create("f", NumericFacetFunction.Kind.RANGE,
                                                                 FloatType.instance, List.of("-1.5", "0.5", "2.5"));
        assertMonotonicOverEncodedOrder(range, FloatType.instance,
                                        new RawValues()
                                        {
                                            public ByteBuffer raw(int i) { return rawFloat(FLOAT_BITS_IN_ENCODED_ORDER[i]); }
                                            public int count() { return FLOAT_BITS_IN_ENCODED_ORDER.length; }
                                        });

        assertThat(range.bucketIdOfEncoded(encoded(rawFloat(0xFF800001), FloatType.instance, 4), 0))
            .isEqualTo(NumericFacetFunction.NO_BUCKET);
    }

    @Test
    public void testNonFiniteSpannedBucketsAreInconclusiveNotABreach()
    {
        // The histogram span pre-check cannot predict a dense worst case from a non-finite endpoint: it must
        // return a small count (deferring to the exact accumulation-time budget) instead of saturating at
        // Long.MAX_VALUE and failing every histogram over the source
        NumericFacetFunction histogram = NumericFacetFunction.create("f", NumericFacetFunction.Kind.HISTOGRAM,
                                                                     DoubleType.instance, List.of("2.5"));
        ByteBuffer negInf = rawDouble(Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY));
        ByteBuffer posInf = rawDouble(Double.doubleToRawLongBits(Double.POSITIVE_INFINITY));
        ByteBuffer nan = rawDouble(Double.doubleToRawLongBits(Double.NaN));
        ByteBuffer finiteMin = rawDouble(Double.doubleToRawLongBits(-5.0));
        ByteBuffer finiteMax = rawDouble(Double.doubleToRawLongBits(1000.0));

        assertThat(histogram.spannedBuckets(negInf.duplicate(), posInf.duplicate())).isEqualTo(3);
        assertThat(histogram.spannedBuckets(negInf.duplicate(), finiteMax.duplicate())).isEqualTo(2);
        assertThat(histogram.spannedBuckets(finiteMin.duplicate(), posInf.duplicate())).isEqualTo(2);
        assertThat(histogram.spannedBuckets(finiteMin.duplicate(), nan.duplicate())).isEqualTo(2);
        assertThat(histogram.spannedBuckets(nan.duplicate(), nan.duplicate())).isEqualTo(3);

        // Finite endpoints keep the exact dense span
        assertThat(histogram.spannedBuckets(finiteMin.duplicate(), finiteMax.duplicate()))
            .isEqualTo((long) (Math.floor(1000.0 / 2.5) - Math.floor(-5.0 / 2.5)) + 1);
    }
}
