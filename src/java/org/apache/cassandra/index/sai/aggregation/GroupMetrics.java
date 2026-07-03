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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ShortType;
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
     * The partial aggregate of one metric column over (a subset of the rows of) one group: non-null count, sum
     * (exact integer or Kahan-compensated double) and min/max raw values.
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

        public Partial(AbstractType<?> type)
        {
            this.type = type;
            this.kind = Kind.of(type);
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
            return min;
        }

        /** Renders {@code max(<metric column>)}: the raw maximum value, or {@code null} for empty inputs. */
        @Nullable
        public ByteBuffer renderMax()
        {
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
