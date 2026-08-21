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

package org.apache.cassandra.index.sai.aggregation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.index.sai.disk.v1.ColumnValuesReader;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Per-group partial aggregates of a "metric" column (a numeric SAI-indexed column different from the grouped
 * column) for partial-aggregate pushdown ("Mode P"): the replicas fold the per-row values of the metric column
 * (read from the {@code COLUMN_VALUES} forward index for index-fed rows, or from the reconciled row for
 * verified/memtable rows) into one {@link Partial} per (group, metric column), ship it in a synthetic
 * {@code +:!group_metrics_<i>} blob column (see {@link ColumnMetadata#syntheticGroupMetricsColumn}), and the
 * coordinator merges the partials by group and renders {@code sum}/{@code avg}/{@code min}/{@code max}/{@code count}
 * from the merged partial (see {@code SelectStatement#processPushdownAggregation}).
 * <p>
 * The partial deliberately mirrors the semantics of the native CQL aggregates in
 * {@link org.apache.cassandra.cql3.functions.AggregateFcts}:
 * <ul>
 *   <li><b>sum of integer types</b> ({@code tinyint}/{@code smallint}/{@code int}/{@code bigint}): the native
 *   aggregates accumulate in the column's own primitive width and wrap on overflow; since wrapping addition is
 *   associative (arithmetic mod 2^width), the partial tracks the <em>exact</em> sum (long, falling back to
 *   {@link BigInteger} on overflow, exactly like {@code AggregateFcts.AvgAggregate}) and the final rendering takes
 *   the low bits of the exact sum, which equals the native wrapped result;</li>
 *   <li><b>avg of integer types</b>: the native {@code AvgAggregate} computes {@code exactSum / count} with
 *   truncating integer division (long division, or {@code BigInteger.divide} after overflow) and casts to the
 *   column width; the partial reproduces exactly that from the exact sum and count;</li>
 *   <li><b>sum/avg of float/double</b>: the native aggregates use Kahan-compensated double summation
 *   ({@code FloatSumAggregate}/{@code FloatAvgAggregate}); the partial uses the same compensated summation
 *   per replica scan and the coordinator Kahan-adds the per-scan partial sums. Note that compensated floating
 *   point summation is not exactly associative, so results may differ from the single-stream native fold in the
 *   last ULP when the inputs are not exactly representable, and the native avg's overflow-to-BigDecimal fallback
 *   (triggered only when the running sum reaches infinity) is not reproduced;</li>
 *   <li><b>min/max</b>: kept as raw serialized values and compared with the column type's comparator
 *   ({@code null} when the group has no non-null metric value, like the native aggregates);</li>
 *   <li><b>count(col)</b>: the number of rows with a non-null metric value (a {@code bigint}).</li>
 * </ul>
 * {@code decimal} and {@code varint} columns are not eligible (they are excluded from the {@code COLUMN_VALUES}
 * component, see {@code V9OnDiskFormat#supportsColumnValues}); {@code sum}/{@code avg} additionally require one of
 * the fixed-width numeric types above, while {@code min}/{@code max}/{@code count} work for any
 * {@code COLUMN_VALUES}-eligible type (e.g. {@code timestamp}).
 */
public final class GroupMetrics
{
    private GroupMetrics()
    {
    }

    /**
     * How a metric column's values are accumulated: exact integer sums, compensated double sums, or no sums at all
     * (order-only types such as {@code timestamp}, which support {@code min}/{@code max}/{@code count} but not
     * {@code sum}/{@code avg}).
     */
    public enum Kind
    {
        INTEGER, FLOAT, ORDER_ONLY;

        public static Kind of(AbstractType<?> type)
        {
            AbstractType<?> unwrapped = type.unwrap();
            if (unwrapped instanceof ByteType || unwrapped instanceof ShortType
                || unwrapped instanceof Int32Type || unwrapped instanceof LongType)
                return INTEGER;
            if (unwrapped instanceof FloatType || unwrapped instanceof DoubleType)
                return FLOAT;
            return ORDER_ONLY;
        }
    }

    /** Creates one empty partial per metric column, in metric column order. */
    public static Partial[] newPartials(List<ColumnMetadata> metricColumns)
    {
        Partial[] partials = new Partial[metricColumns.size()];
        for (int i = 0; i < partials.length; i++)
            partials[i] = new Partial(metricColumns.get(i).type);
        return partials;
    }

    /**
     * How the {@code COLUMN_VALUES} encoded long of a metric column (the fixed-width byte-comparable index
     * encoding of the value, zero-extended to a long, see {@code ColumnValuesWriter#encode}) maps to a primitive
     * domain whose comparison <em>provably</em> matches the column type's comparator, enabling the
     * allocation-free {@link Partial#addEncoded(long)} fold of the sstable-cursor fast path
     * (opensearch-catchup PERF-FU5). The equivalence argument, per form (the oracle being the path this
     * replaces: {@code addRaw(ColumnValuesReader.toRawValue(encoded, type))}):
     * <ul>
     *   <li>{@link #SIGNED} (int/bigint/timestamp): the index encoding is
     *       {@code ByteSource.SignedFixedLengthNumber} - the w-byte two's-complement value with the sign bit of
     *       the first byte flipped. Decoding (flip the sign bit back, sign-extend from w bytes) is a bijection to
     *       the signed numeric value, and the type comparators (first byte compared signed, remaining bytes
     *       unsigned; {@code LongType.compareLongs} for bigint/timestamp) are exactly signed numeric order, so
     *       {@code Long.compare} of the decoded values equals {@code type.compare} of the raw values for
     *       <em>every</em> pair of encoded longs, and distinct encodings never compare equal (no tie-breaking
     *       divergence is possible);</li>
     *   <li>{@link #UNSIGNED} (boolean): the index encoding canonicalizes to a single 0/1 byte
     *       ({@code BooleanType.asComparableBytes}), and the comparator's false-before-true order is unsigned
     *       byte order of the canonical byte, i.e. {@code Long.compareUnsigned} of the zero-extended encodings.
     *       The equivalence holds over the writer's image (the canonical 0/1 encodings; the writer canonicalizes
     *       on both the flush and compaction paths), where distinct encodings are distinct values;</li>
     *   <li>{@link #FLOAT32}/{@link #FLOAT64} (float/double): comparison happens on the <em>decoded</em>
     *       primitive via {@link Float#compare}/{@link Double#compare} - never on the encoded long. The type
     *       comparators are {@code Float.compare}/{@code Double.compare} of the composed values
     *       ({@code NumberType.compareComposed}), which canonicalize every NaN bit pattern through
     *       {@code floatToIntBits}: all NaNs compare equal (and above +Infinity), while the byte-comparable
     *       encoding keeps distinct NaN payloads distinct and sorts sign-bit-set NaN patterns below -Infinity
     *       (see the d101d07dca histogram fix for the same trap). Decoding inverts
     *       {@code ByteSource.SignedFixedLengthFloat} bit-exactly, so {@code Float.compare}/{@code Double.compare}
     *       of the decoded primitives equals {@code type.compare} of the raw values for every pair of encoded
     *       longs, including NaN payloads, -0.0 vs 0.0 (distinct bit patterns, ordered by the comparator) and
     *       ±Infinity. On ties (equal-comparing but byte-distinct NaN payloads) both paths keep the
     *       first-encountered value: {@code addRaw} updates min/max only on strict inequality, and
     *       {@link Partial#addEncoded} does the same in the decoded domain, so the emitted min/max raw bytes
     *       (the encoding is a bijection, {@code toRawValue} reproduces the exact original bytes) are identical
     *       to the addRaw fold's.</li>
     * </ul>
     * Types without a form here (or reversed types, whose {@code type.compare} inverts the order) keep the
     * {@link Partial#addRaw} ByteBuffer path. Note that the whitelist below only names
     * {@code COLUMN_VALUES}-eligible types ({@code V9OnDiskFormat#supportsColumnValues}: fixed index encoding of
     * at most 8 bytes; tinyint/smallint/date/time fall to {@code TypeUtil.DEFAULT_FIXED_LENGTH} = 16 bytes and
     * are not eligible, so no encoded fold can ever be asked of them).
     */
    enum EncodedForm
    {
        SIGNED, UNSIGNED, FLOAT32, FLOAT64;

        /**
         * The form of the given metric column type, or {@code null} if the type has no provably-equivalent
         * primitive fold (its rows must go through {@link Partial#addRaw}).
         */
        @Nullable
        static EncodedForm of(AbstractType<?> type)
        {
            // A reversed type's compare() inverts the order of the unwrapped type; the primitive comparisons
            // below mirror the unwrapped comparators only, so reversed metric columns keep the addRaw path.
            if (type.unwrap() != type)
                return null;
            // Defensive mirror of the COLUMN_VALUES eligibility bound: an encoding wider than a long cannot
            // have been packed into an encoded long in the first place.
            if (TypeUtil.fixedSizeOf(type) > Long.BYTES)
                return null;
            if (type instanceof Int32Type || type instanceof LongType || type instanceof TimestampType)
                return SIGNED;
            if (type instanceof BooleanType)
                return UNSIGNED;
            if (type instanceof FloatType)
                return FLOAT32;
            if (type instanceof DoubleType)
                return FLOAT64;
            return null;
        }
    }

    /**
     * The partial aggregate of one metric column over (a subset of the rows of) one group: non-null count, sum
     * (exact integer or Kahan-compensated double) and min/max raw values.
     * <p>
     * NOT thread-safe, and since the primitive-space fold (PERF-FU5) not even read-side: {@code merge},
     * {@code serialize} and {@code renderMin}/{@code renderMax} all flush the encoded min/max state
     * ({@code flushEncodedMinMax}), i.e. they MUTATE the partial (and {@code merge} mutates its argument too).
     * All current uses are confined to a single scan/coordinator thread; a future caller sharing a Partial
     * across threads for read-side rendering would introduce write races.
     */
    public static final class Partial
    {
        public final AbstractType<?> type;
        public final Kind kind;

        private long nonNullCount;

        // Integer sum: exact, mirroring AggregateFcts.AvgAggregate (long, falling back to BigInteger on overflow)
        private long longSum;
        private BigInteger bigSum;
        private boolean overflowed;

        // Floating point sum: Kahan-compensated double, mirroring AggregateFcts.FloatSumAggregate
        private double dSum;
        private double dCompensation;
        private double dSimpleSum;

        // Min/max as raw serialized values of the column type, compared with the type's comparator
        @Nullable
        private ByteBuffer min;
        @Nullable
        private ByteBuffer max;

        // Primitive-space fold state of the sstable-cursor fast path (opensearch-catchup PERF-FU5): min/max
        // tracked as COLUMN_VALUES encoded longs, compared in the primitive domain of the column's EncodedForm,
        // and lazily materialized into the ByteBuffer min/max above (flushEncodedMinMax) whenever a ByteBuffer
        // consumer needs them. Sequential-fold semantics are preserved under arbitrary addRaw/addEncoded
        // interleavings: addRaw flushes first, and the flush folds the encoded min/max into the buffer min/max
        // with the same strict-inequality (keep-first-on-tie) rule every add uses.
        @Nullable
        private final EncodedForm encodedForm;
        /** Bit width of the encoded value (fixedSizeOf * 8); high bits above it are masked off on decode. */
        private final int encodedBits;
        private boolean hasEncodedMinMax;
        private long minEncoded;
        private long maxEncoded;

        public Partial(AbstractType<?> type)
        {
            this.type = type;
            this.kind = Kind.of(type);
            this.encodedForm = EncodedForm.of(type);
            this.encodedBits = encodedForm == null ? 0 : TypeUtil.fixedSizeOf(type) * Byte.SIZE;
        }

        /**
         * Whether this partial accepts {@link #addEncoded(long)}: the column type has a primitive fold that
         * provably matches the ByteBuffer path (see {@link EncodedForm}).
         */
        public boolean supportsAddEncoded()
        {
            return encodedForm != null;
        }

        public long nonNullCount()
        {
            return nonNullCount;
        }

        /**
         * Folds one non-null raw serialized value of the metric column into this partial. The buffer must not be
         * shared with mutable backing storage (callers clone cell buffers).
         */
        public void addRaw(ByteBuffer raw)
        {
            flushEncodedMinMax();
            nonNullCount++;

            if (min == null || type.compare(raw, min) < 0)
                min = raw;
            if (max == null || type.compare(raw, max) > 0)
                max = raw;

            switch (kind)
            {
                case INTEGER:
                    addLong(((Number) type.compose(raw)).longValue());
                    break;
                case FLOAT:
                    addDouble(((Number) type.compose(raw)).doubleValue());
                    break;
                default:
                    break;
            }
        }

        /**
         * Folds one non-null {@code COLUMN_VALUES}-encoded value of the metric column into this partial, entirely
         * in primitive space (no per-row ByteBuffer allocation, deserialization or comparator dispatch): the
         * allocation-free equivalent of {@code addRaw(ColumnValuesReader.toRawValue(encoded, type))}, byte-identical
         * in outcome for every input sequence (see {@link EncodedForm} for the per-type equivalence argument;
         * count and sums go through the exact same {@link #addLong}/{@link #addDouble} accumulation in the same
         * order, so integer overflow wrapping and the Kahan-compensated double sums are bit-identical too).
         * Callers must check {@link #supportsAddEncoded()}.
         */
        public void addEncoded(long encoded)
        {
            // explicit check rather than an assert: with assertions disabled a miss would silently corrupt
            // min/max on the first call (the seeding branch below performs no comparison) instead of failing
            if (encodedForm == null)
                throw new IllegalStateException("addEncoded on a type without a primitive fold: " + type.asCQL3Type());
            nonNullCount++;

            if (!hasEncodedMinMax)
            {
                minEncoded = encoded;
                maxEncoded = encoded;
                hasEncodedMinMax = true;
            }
            else
            {
                // strict inequality: on ties (possible only for equal-comparing, byte-distinct float/double NaN
                // payloads) the first-encountered value is kept, exactly like addRaw
                if (compareEncoded(encoded, minEncoded) < 0)
                    minEncoded = encoded;
                if (compareEncoded(encoded, maxEncoded) > 0)
                    maxEncoded = encoded;
            }

            switch (kind)
            {
                case INTEGER:
                    addLong(decodeSigned(encoded));
                    break;
                case FLOAT:
                    // float widens to double exactly like Number.doubleValue() on the composed Float
                    addDouble(encodedForm == EncodedForm.FLOAT32 ? decodeFloat(encoded) : decodeDouble(encoded));
                    break;
                default:
                    break;
            }
        }

        /**
         * Compares two encoded values in the primitive domain of the column's {@link EncodedForm}; provably
         * equivalent to {@code type.compare} of the corresponding raw values (see {@link EncodedForm}).
         */
        private int compareEncoded(long a, long b)
        {
            switch (encodedForm)
            {
                case SIGNED:
                    return Long.compare(decodeSigned(a), decodeSigned(b));
                case UNSIGNED:
                    long mask = encodedBits == Long.SIZE ? -1L : (1L << encodedBits) - 1;
                    return Long.compareUnsigned(a & mask, b & mask);
                case FLOAT32:
                    return Float.compare(decodeFloat(a), decodeFloat(b));
                default:
                    return Double.compare(decodeDouble(a), decodeDouble(b));
            }
        }

        /**
         * Decodes a {@code SIGNED}-form encoded value ({@code ByteSource.SignedFixedLengthNumber}: the w-byte
         * two's-complement value with the sign bit flipped) back to the signed numeric value: flip the sign bit,
         * sign-extend from w bytes (masking any junk above the encoding width).
         */
        private long decodeSigned(long encoded)
        {
            int shift = Long.SIZE - encodedBits;
            return ((encoded ^ (1L << (encodedBits - 1))) << shift) >> shift;
        }

        /**
         * Decodes a {@code FLOAT32}-form encoded value ({@code ByteSource.SignedFixedLengthFloat}: sign bit
         * flipped for non-negative IEEE bit patterns, all bits inverted for sign-set ones) back to the float.
         */
        private static float decodeFloat(long encoded)
        {
            int e = (int) encoded;
            int bits = (e & 0x80000000) != 0 ? e ^ 0x80000000 : ~e;
            return Float.intBitsToFloat(bits);
        }

        /** The 64-bit analog of {@link #decodeFloat}. */
        private static double decodeDouble(long encoded)
        {
            long bits = encoded < 0 ? encoded ^ Long.MIN_VALUE : ~encoded;
            return Double.longBitsToDouble(bits);
        }

        /**
         * Materializes the pending encoded min/max (if any) into the ByteBuffer min/max, with the same
         * strict-inequality rule as every add: values folded before the last flush win ties. Called before any
         * ByteBuffer consumer of min/max ({@link #addRaw}, {@link #merge}, {@link #renderMin}/{@link #renderMax},
         * {@link #serialize}), so the encoded state never escapes half-merged.
         */
        private void flushEncodedMinMax()
        {
            if (!hasEncodedMinMax)
                return;
            hasEncodedMinMax = false;

            ByteBuffer rawMin = ColumnValuesReader.toRawValue(minEncoded, type);
            if (min == null || type.compare(rawMin, min) < 0)
                min = rawMin;
            ByteBuffer rawMax = maxEncoded == minEncoded ? rawMin : ColumnValuesReader.toRawValue(maxEncoded, type);
            if (max == null || type.compare(rawMax, max) > 0)
                max = rawMax;
        }

        /** Exact integer sum accumulation: long with overflow fallback to BigInteger (AvgAggregate's algorithm). */
        private void addLong(long l)
        {
            if (overflowed)
            {
                bigSum = bigSum.add(BigInteger.valueOf(l));
            }
            else
            {
                long prev = longSum;
                longSum += l;
                if (((prev ^ longSum) & (l ^ longSum)) < 0)
                {
                    overflowed = true;
                    bigSum = BigInteger.valueOf(prev).add(BigInteger.valueOf(l));
                }
            }
        }

        /** Kahan-compensated double sum accumulation (FloatSumAggregate's algorithm). */
        private void addDouble(double d)
        {
            dSimpleSum += d;
            double tmp = d - dCompensation;
            double rounded = dSum + tmp;
            dCompensation = (rounded - dSum) - tmp;
            dSum = rounded;
        }

        /** The exact integer sum accumulated so far. */
        public BigInteger exactSum()
        {
            return overflowed ? bigSum : BigInteger.valueOf(longSum);
        }

        /**
         * The compensated double sum accumulated so far, with the same NaN-from-infinities correction as
         * {@code FloatSumAggregate.computeInternal}.
         */
        public double doubleSum()
        {
            double tmp = dSum + dCompensation;
            if (Double.isNaN(tmp) && Double.isInfinite(dSimpleSum))
                return dSimpleSum;
            return tmp;
        }

        /** Merges another partial of the same metric column into this one. */
        public void merge(Partial other)
        {
            flushEncodedMinMax();
            other.flushEncodedMinMax();
            nonNullCount += other.nonNullCount;

            if (other.min != null && (min == null || type.compare(other.min, min) < 0))
                min = other.min;
            if (other.max != null && (max == null || type.compare(other.max, max) > 0))
                max = other.max;

            switch (kind)
            {
                case INTEGER:
                    BigInteger otherSum = other.exactSum();
                    if (otherSum.signum() != 0)
                    {
                        if (overflowed)
                        {
                            bigSum = bigSum.add(otherSum);
                        }
                        else if (otherSum.bitLength() < Long.SIZE)
                        {
                            addLong(otherSum.longValueExact());
                        }
                        else
                        {
                            overflowed = true;
                            bigSum = BigInteger.valueOf(longSum).add(otherSum);
                        }
                    }
                    break;
                case FLOAT:
                    if (other.nonNullCount > 0)
                        addDouble(other.doubleSum());
                    break;
                default:
                    break;
            }
        }

        // ---- rendering (coordinator side) ----

        /** Renders {@code count(<metric column>)}: the non-null count, a bigint. */
        public ByteBuffer renderCount()
        {
            return LongType.instance.decompose(nonNullCount);
        }

        /**
         * Renders {@code sum(<metric column>)} with native CQL semantics: the low bits of the exact sum for integer
         * types (equal to the natively wrapped result) and the compensated double sum for float/double.
         */
        public ByteBuffer renderSum()
        {
            switch (kind)
            {
                case INTEGER:
                    return decomposeIntegral(type, exactSum());
                case FLOAT:
                    return decomposeFloating(type, doubleSum());
                default:
                    throw new IllegalStateException("sum() is not supported for type " + type.asCQL3Type());
            }
        }

        /**
         * Renders {@code avg(<metric column>)} with native CQL semantics: truncating integer division of the exact
         * sum for integer types, double division for float/double, and zero for empty inputs.
         */
        public ByteBuffer renderAvg()
        {
            switch (kind)
            {
                case INTEGER:
                    BigInteger quotient = nonNullCount == 0
                                          ? BigInteger.ZERO
                                          : exactSum().divide(BigInteger.valueOf(nonNullCount));
                    return decomposeIntegral(type, quotient);
                case FLOAT:
                    double avg = nonNullCount == 0 ? 0d : doubleSum() / nonNullCount;
                    return decomposeFloating(type, avg);
                default:
                    throw new IllegalStateException("avg() is not supported for type " + type.asCQL3Type());
            }
        }

        /** Renders {@code min(<metric column>)}: the raw minimum value, or {@code null} for empty inputs. */
        @Nullable
        public ByteBuffer renderMin()
        {
            flushEncodedMinMax();
            return min;
        }

        /** Renders {@code max(<metric column>)}: the raw maximum value, or {@code null} for empty inputs. */
        @Nullable
        public ByteBuffer renderMax()
        {
            flushEncodedMinMax();
            return max;
        }

        private static ByteBuffer decomposeIntegral(AbstractType<?> type, BigInteger value)
        {
            AbstractType<?> unwrapped = type.unwrap();
            if (unwrapped instanceof ByteType)
                return ByteType.instance.decompose(value.byteValue());
            if (unwrapped instanceof ShortType)
                return ShortType.instance.decompose(value.shortValue());
            if (unwrapped instanceof Int32Type)
                return Int32Type.instance.decompose(value.intValue());
            return LongType.instance.decompose(value.longValue());
        }

        private static ByteBuffer decomposeFloating(AbstractType<?> type, double value)
        {
            return type.unwrap() instanceof FloatType
                   ? FloatType.instance.decompose((float) value)
                   : DoubleType.instance.decompose(value);
        }

        // ---- transport (synthetic +:!group_metrics_<i> blob) ----

        /**
         * Serializes this partial to the blob shipped in the synthetic {@code +:!group_metrics_<i>} column:
         * {@code vint nonNullCount}, the sum (a short-length {@link BigInteger} for integer types, 8 raw double
         * bits for float/double, nothing for order-only types) and, when the count is positive, the short-length
         * raw min and max values.
         */
        public ByteBuffer serialize()
        {
            flushEncodedMinMax();
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.writeUnsignedVInt(nonNullCount);
                switch (kind)
                {
                    case INTEGER:
                        ByteBufferUtil.writeWithShortLength(ByteBuffer.wrap(exactSum().toByteArray()), out);
                        break;
                    case FLOAT:
                        out.writeLong(Double.doubleToRawLongBits(doubleSum()));
                        break;
                    default:
                        break;
                }
                if (nonNullCount > 0)
                {
                    ByteBufferUtil.writeWithShortLength(min, out);
                    ByteBufferUtil.writeWithShortLength(max, out);
                }
                return out.asNewBuffer();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        /** Deserializes a partial written by {@link #serialize} for a metric column of the given type. */
        public static Partial deserialize(ByteBuffer blob, AbstractType<?> type)
        {
            Partial partial = new Partial(type);
            try (DataInputBuffer in = new DataInputBuffer(blob, true))
            {
                partial.nonNullCount = in.readUnsignedVInt();
                switch (partial.kind)
                {
                    case INTEGER:
                        BigInteger sum = new BigInteger(ByteBufferUtil.getArray(ByteBufferUtil.readWithShortLength(in)));
                        if (sum.bitLength() < Long.SIZE)
                        {
                            partial.longSum = sum.longValueExact();
                        }
                        else
                        {
                            partial.overflowed = true;
                            partial.bigSum = sum;
                        }
                        break;
                    case FLOAT:
                        double d = Double.longBitsToDouble(in.readLong());
                        partial.dSum = d;
                        partial.dSimpleSum = d;
                        break;
                    default:
                        break;
                }
                if (partial.nonNullCount > 0)
                {
                    partial.min = ByteBufferUtil.readWithShortLength(in);
                    partial.max = ByteBufferUtil.readWithShortLength(in);
                }
                return partial;
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
    }
}
