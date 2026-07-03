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
import java.util.List;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.lucene.util.NumericUtils;

/**
 * The bucketing math of the numeric facet functions ({@code histogram(col, interval)} and
 * {@code range(col, b0, b1, ..., bn)}) over a SAI kd-tree indexed numeric column, shared by the coordinator
 * (argument validation at statement preparation, bucket key rendering in the final reduce; see
 * {@code org.apache.cassandra.cql3.facets.FacetSpec} / {@code FacetReducer}) and the replicas (per-segment bucket
 * counting; see {@link FacetScanExecutor}).
 * <p>
 * <b>Domains.</b> The supported column types split into two arithmetic domains:
 * <ul>
 *   <li><b>LONG</b>: {@code int}, {@code bigint} and {@code timestamp} (epoch milliseconds). Histogram intervals and
 *   range bounds must be integer literals.</li>
 *   <li><b>DOUBLE</b>: {@code float} and {@code double}. Intervals/bounds may be decimal literals.</li>
 * </ul>
 * Other numeric types ({@code varint}, {@code decimal}) are excluded: their SAI index encodings are lossy
 * approximations.
 * <p>
 * <b>Bucket semantics</b> (documented decisions of this slice):
 * <ul>
 *   <li>{@code histogram(col, interval)}: fixed-width buckets {@code [k*interval, (k+1)*interval)} with
 *   {@code k = floor(value / interval)} — the OpenSearch histogram formula with {@code offset = 0}. The floor is a
 *   true floor for negative values too ({@code Math.floorDiv} / {@code Math.floor}): value {@code -1} with interval
 *   {@code 100} falls in bucket {@code -100}, not {@code 0}. Buckets exist only where data exists; <b>empty buckets
 *   are omitted</b> (OpenSearch omits them unless {@code min_doc_count=0}, which this slice does not support).</li>
 *   <li>{@code range(col, b0, ..., bn)}: {@code n+1} half-open buckets {@code [b0,b1), [b1,b2), ..., [bn, +inf)} —
 *   consecutive bounds plus an <b>unbounded last bucket</b> keyed by its lower bound {@code bn}. Bounds must be
 *   strictly increasing and at least two. Values below {@code b0} fall in no bucket (they still count towards the
 *   facet scan total feeding the implicit root row). Like histograms, <b>empty buckets are omitted</b> (OpenSearch
 *   returns all range buckets with {@code doc_count 0}; we keep the omission rule uniform across bucket
 *   facets).</li>
 *   <li>Bucket keys are the bucket <b>lower bounds</b>, rendered as text in the {@code key} result column (matching
 *   the terms facet result shape): decimal integers for the LONG domain (timestamps render as epoch milliseconds)
 *   and {@code Double.toString} for the DOUBLE domain.</li>
 *   <li>Buckets are ordered by <b>ascending key</b> — unlike terms facets, which rank by descending count. There is
 *   no top-N: all non-empty buckets are returned, bounded by {@code max_buckets}.</li>
 * </ul>
 * <p>
 * <b>Bucket ids.</b> Each bucket is identified by a signed long whose natural order is the bucket (key) order:
 * <ul>
 *   <li>LONG histogram: {@code floorDiv(value, interval)} (the multiple index; no overflow for any input);</li>
 *   <li>DOUBLE histogram: the {@linkplain NumericUtils#doubleToSortableLong sortable-bits} representation of the
 *   double lower bound {@code floor(value / interval) * interval};</li>
 *   <li>range: the bucket ordinal {@code 0..n}, with {@link #NO_BUCKET} ({@code -1}) for values below
 *   {@code b0}.</li>
 * </ul>
 * On the wire the id is shipped as 8 big-endian bytes of {@code id ^ Long.MIN_VALUE} (see {@link #keyBytes}), so
 * that the unsigned byte order used by the existing facet transport/merge machinery equals the signed id order.
 * <p>
 * <b>Encoded-term space.</b> {@link #bucketIdOfEncoded} operates directly on the fixed-width byte-comparable
 * encoding that both the kd-tree stores as packed values ({@code TypeUtil#toComparableBytes}) and the numeric
 * memtable trie stores as pre-encoded keys ({@code OnDiskFormat#encodeForTrie} → {@code TypeUtil#asComparableBytes};
 * byte-identical for non-null values of the supported types): sign-bit-flipped big-endian integers for the LONG
 * domain, and the standard sortable IEEE transform (positive: flip sign bit; negative: flip all bits) for the
 * DOUBLE domain.
 */
public abstract class NumericFacetFunction
{
    public enum Kind
    {
        HISTOGRAM, RANGE;

        /** Stable wire code used by the {@code AggregationSpecification.Facets} serialization (0 is terms). */
        public int code()
        {
            return ordinal() + 1;
        }

        public static Kind fromCode(int code)
        {
            return values()[code - 1];
        }
    }

    /** The range-facet bucket id of values below the first bound: counted in the scan total, in no bucket. */
    public static final long NO_BUCKET = -1;

    public static final String UNSUPPORTED_TYPE_ERROR =
        "FACET %s: %s facets are only supported on int, bigint, timestamp, float and double columns, got %s of type %s";
    public static final String HISTOGRAM_ARGS_ERROR =
        "FACET %s: histogram takes exactly two arguments: histogram(<column>, <interval>)";
    public static final String HISTOGRAM_INTERVAL_ERROR =
        "FACET %s: the histogram interval must be a positive %s, got '%s'";
    public static final String RANGE_ARGS_ERROR =
        "FACET %s: range takes a column and at least two bounds: range(<column>, <b0>, <b1>, ...)";
    public static final String RANGE_BOUND_ERROR =
        "FACET %s: range bounds must be %s literals, got '%s'";
    public static final String RANGE_ORDER_ERROR =
        "FACET %s: range bounds must be strictly increasing, got '%s' after '%s'";

    protected final Kind kind;
    protected final AbstractType<?> type;
    protected final int width;

    private NumericFacetFunction(Kind kind, AbstractType<?> type, int width)
    {
        this.kind = kind;
        this.type = type;
        this.width = width;
    }

    /** Whether the given column type is supported by the numeric facet functions. */
    public static boolean isSupported(AbstractType<?> type)
    {
        return isLongDomain(type) || isDoubleDomain(type);
    }

    private static boolean isLongDomain(AbstractType<?> type)
    {
        return type instanceof Int32Type || type instanceof LongType || type instanceof TimestampType;
    }

    private static boolean isDoubleDomain(AbstractType<?> type)
    {
        return type instanceof FloatType || type instanceof DoubleType;
    }

    /**
     * Validates the facet function arguments (all but the leading column) and builds the bucketing function.
     * Used by the coordinator at preparation time and by the replicas to rebuild the function from the serialized
     * facet specification.
     *
     * @param facetName the facet name, for error messages
     * @param kind the facet function kind
     * @param type the (validated, supported) column type
     * @param args the literal arguments: {@code [interval]} for histograms, {@code [b0, b1, ...]} for ranges
     * @throws InvalidRequestException if the arguments are invalid for the function/type
     */
    public static NumericFacetFunction create(String facetName, Kind kind, AbstractType<?> type, List<String> args)
    {
        boolean longDomain = isLongDomain(type);
        if (kind == Kind.HISTOGRAM)
        {
            if (args.size() != 1)
                throw new InvalidRequestException(String.format(HISTOGRAM_ARGS_ERROR, facetName));
            if (longDomain)
            {
                long interval = parseLong(args.get(0), () -> String.format(HISTOGRAM_INTERVAL_ERROR, facetName, "integer", args.get(0)));
                if (interval <= 0)
                    throw new InvalidRequestException(String.format(HISTOGRAM_INTERVAL_ERROR, facetName, "integer", args.get(0)));
                return new LongHistogram(type, interval);
            }
            double interval = parseDouble(args.get(0), () -> String.format(HISTOGRAM_INTERVAL_ERROR, facetName, "number", args.get(0)));
            if (!(interval > 0) || !Double.isFinite(interval))
                throw new InvalidRequestException(String.format(HISTOGRAM_INTERVAL_ERROR, facetName, "number", args.get(0)));
            return new DoubleHistogram(type, interval);
        }

        // RANGE
        if (args.size() < 2)
            throw new InvalidRequestException(String.format(RANGE_ARGS_ERROR, facetName));
        if (longDomain)
        {
            long[] bounds = new long[args.size()];
            for (int i = 0; i < bounds.length; i++)
            {
                String arg = args.get(i);
                bounds[i] = parseLong(arg, () -> String.format(RANGE_BOUND_ERROR, facetName, "integer", arg));
                if (i > 0 && bounds[i] <= bounds[i - 1])
                    throw new InvalidRequestException(String.format(RANGE_ORDER_ERROR, facetName, args.get(i), args.get(i - 1)));
            }
            return new LongRange(type, bounds);
        }
        double[] bounds = new double[args.size()];
        for (int i = 0; i < bounds.length; i++)
        {
            String arg = args.get(i);
            bounds[i] = parseDouble(arg, () -> String.format(RANGE_BOUND_ERROR, facetName, "number", arg));
            if (!Double.isFinite(bounds[i]))
                throw new InvalidRequestException(String.format(RANGE_BOUND_ERROR, facetName, "number", arg));
            if (i > 0 && bounds[i] <= bounds[i - 1])
                throw new InvalidRequestException(String.format(RANGE_ORDER_ERROR, facetName, args.get(i), args.get(i - 1)));
        }
        return new DoubleRange(type, bounds);
    }

    private static long parseLong(String value, java.util.function.Supplier<String> error)
    {
        try
        {
            return Long.parseLong(value);
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(error.get());
        }
    }

    private static double parseDouble(String value, java.util.function.Supplier<String> error)
    {
        try
        {
            return Double.parseDouble(value);
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(error.get());
        }
    }

    public Kind kind()
    {
        return kind;
    }

    /** The fixed width of the column's byte-comparable index encoding (kd-tree packed value / memtable trie key). */
    public int encodedWidth()
    {
        return width;
    }

    /** Whether the given bucket id denotes "no bucket" (range values below the first bound). */
    public boolean isNoBucket(long bucketId)
    {
        return kind == Kind.RANGE && bucketId == NO_BUCKET;
    }

    /**
     * The number of buckets this function can ever produce, when data-independent: the bound count for ranges
     * (including the unbounded last bucket), {@code -1} for histograms (data-dependent).
     */
    public int fixedBucketCount()
    {
        return -1;
    }

    /**
     * The bucket id of a value in its fixed-width byte-comparable index encoding (kd-tree packed value or memtable
     * trie key bytes). Ids ascend with values.
     */
    public abstract long bucketIdOfEncoded(byte[] encoded, int offset);

    /** The bucket id of a raw (serialized) column value, used when re-bucketing reconciled conflict rows. */
    public abstract long bucketIdOfValue(ByteBuffer value);

    /** Renders the bucket key (the bucket lower bound) for the {@code key} result column. */
    public abstract String renderKey(long bucketId);

    /**
     * The number of histogram buckets spanned by the closed value interval {@code [minValue, maxValue]} (raw
     * serialized values, e.g. {@code SegmentMetadata} min/max terms), saturated at {@code Long.MAX_VALUE}. This is
     * the worst-case (dense) bucket count used to fail tiny-interval-over-wide-range histograms before scanning;
     * the actual non-empty bucket count is also enforced while scanning. Only meaningful for histograms.
     */
    public long spannedBuckets(ByteBuffer minValue, ByteBuffer maxValue)
    {
        return 1;
    }

    /** Encodes a bucket id for the synthetic-row transport: 8 big-endian bytes ordered like the signed id. */
    public static ByteBuffer keyBytes(long bucketId)
    {
        ByteBuffer bytes = ByteBuffer.allocate(Long.BYTES);
        bytes.putLong(bucketId ^ Long.MIN_VALUE).flip();
        return bytes;
    }

    /** The inverse of {@link #keyBytes}. */
    public static long idFromKeyBytes(ByteBuffer keyBytes)
    {
        return keyBytes.getLong(keyBytes.position()) ^ Long.MIN_VALUE;
    }

    /**
     * Decodes a fixed-width sign-bit-flipped big-endian integer (the {@code ByteSource.signedFixedLengthNumber}
     * encoding of the LONG-domain types), sign-extending from the encoded width.
     */
    static long decodeLong(byte[] encoded, int offset, int width)
    {
        long raw = 0;
        for (int i = 0; i < width; i++)
            raw = (raw << 8) | (encoded[offset + i] & 0xFFL);
        raw ^= 1L << (width * 8 - 1);             // un-flip the sign bit
        int shift = 64 - width * 8;
        return (raw << shift) >> shift;           // sign-extend
    }

    /**
     * Decodes a fixed-width sortable IEEE float encoding (the {@code ByteSource.signedFixedLengthFloat} transform:
     * positives have the sign bit flipped on, negatives have all bits inverted) into the raw IEEE bits.
     */
    static long decodeFloatBits(byte[] encoded, int offset, int width)
    {
        long raw = 0;
        for (int i = 0; i < width; i++)
            raw = (raw << 8) | (encoded[offset + i] & 0xFFL);
        long signBit = 1L << (width * 8 - 1);
        long mask = width == 8 ? -1L : (1L << (width * 8)) - 1;
        return (raw & signBit) != 0 ? raw ^ signBit : ~raw & mask;
    }

    /** The double value of a raw serialized DOUBLE-domain column value. */
    static double doubleValue(ByteBuffer value, int width)
    {
        return width == 4 ? value.getFloat(value.position()) : value.getDouble(value.position());
    }

    /** The long value of a raw serialized LONG-domain column value. */
    static long longValue(ByteBuffer value, int width)
    {
        return width == 4 ? value.getInt(value.position()) : value.getLong(value.position());
    }

    private static abstract class LongDomain extends NumericFacetFunction
    {
        LongDomain(Kind kind, AbstractType<?> type)
        {
            super(kind, type, type instanceof Int32Type ? 4 : 8);
        }

        @Override
        public long bucketIdOfEncoded(byte[] encoded, int offset)
        {
            return bucketIdOf(decodeLong(encoded, offset, width));
        }

        @Override
        public long bucketIdOfValue(ByteBuffer value)
        {
            return bucketIdOf(longValue(value, width));
        }

        abstract long bucketIdOf(long value);
    }

    private static abstract class DoubleDomain extends NumericFacetFunction
    {
        DoubleDomain(Kind kind, AbstractType<?> type)
        {
            super(kind, type, type instanceof FloatType ? 4 : 8);
        }

        @Override
        public long bucketIdOfEncoded(byte[] encoded, int offset)
        {
            long bits = decodeFloatBits(encoded, offset, width);
            if (isSignSetNaN(bits))
                return signSetNaNBucketId();
            return bucketIdOf(width == 4 ? Float.intBitsToFloat((int) bits) : Double.longBitsToDouble(bits));
        }

        @Override
        public long bucketIdOfValue(ByteBuffer value)
        {
            // Read the raw IEEE bits (not the value: NaN payloads are lost on the double) so that sign-bit-set NaN
            // patterns bucket exactly like their index encoding does in bucketIdOfEncoded
            long bits = width == 4 ? value.getInt(value.position()) : value.getLong(value.position());
            if (isSignSetNaN(bits))
                return signSetNaNBucketId();
            return bucketIdOf(doubleValue(value, width));
        }

        /**
         * Whether the raw IEEE bits are a NaN pattern with the sign bit set (exponent all ones, mantissa non-zero,
         * sign set). The canonical Java NaN is sign-clear and sorts above +Infinity in the index encoding, but
         * sign-set NaN patterns (writable through the raw protocol: the types validate length only) sort <b>below
         * -Infinity</b>. Bucketing them as NaN — at the top — would break the required monotonicity of bucket ids
         * over the encoded order (see {@code BKDReader.BucketFunction}), so they get a dedicated bottom bucket id
         * from {@link #signSetNaNBucketId} instead.
         */
        private boolean isSignSetNaN(long bits)
        {
            if (width == 4)
            {
                int floatBits = (int) bits;
                return floatBits < 0 && (floatBits & 0x7FFFFFFF) > 0x7F800000;
            }
            return bits < 0 && (bits & 0x7FFFFFFFFFFFFFFFL) > 0x7FF0000000000000L;
        }

        abstract long bucketIdOf(double value);

        /** The dedicated bottom bucket id of sign-bit-set NaN patterns; must be ≤ every other bucket id. */
        abstract long signSetNaNBucketId();
    }

    private static final class LongHistogram extends LongDomain
    {
        private final long interval;

        LongHistogram(AbstractType<?> type, long interval)
        {
            super(Kind.HISTOGRAM, type);
            this.interval = interval;
        }

        @Override
        long bucketIdOf(long value)
        {
            return Math.floorDiv(value, interval);
        }

        @Override
        public String renderKey(long bucketId)
        {
            // Saturating multiply: only the bucket containing Long.MIN_VALUE can underflow the long lower bound
            long high = Math.multiplyHigh(bucketId, interval);
            long lower = bucketId * interval;
            return Long.toString(high != (lower >> 63) ? (bucketId < 0 ? Long.MIN_VALUE : Long.MAX_VALUE) : lower);
        }

        @Override
        public long spannedBuckets(ByteBuffer minValue, ByteBuffer maxValue)
        {
            long span = bucketIdOf(longValue(maxValue, width)) - bucketIdOf(longValue(minValue, width));
            return span < 0 ? Long.MAX_VALUE : span == Long.MAX_VALUE ? span : span + 1;
        }
    }

    private static final class DoubleHistogram extends DoubleDomain
    {
        private final double interval;

        DoubleHistogram(AbstractType<?> type, double interval)
        {
            super(Kind.HISTOGRAM, type);
            this.interval = interval;
        }

        @Override
        long bucketIdOf(double value)
        {
            // The OpenSearch histogram formula (offset 0); non-finite values keep their (sortable) identity so the
            // function stays total: -Infinity/+Infinity/NaN each land in their own extreme bucket
            return NumericUtils.doubleToSortableLong(Math.floor(value / interval) * interval);
        }

        @Override
        long signSetNaNBucketId()
        {
            // The bottom of the sortable-bits id space: below every id bucketIdOf can produce (floor(v/interval)
            // * interval is finite, ±Infinity or the canonical NaN, whose sortable bits are all above it). Renders
            // as "NaN", like the canonical-NaN top bucket, but keyed at the opposite end — mirroring where the
            // index encoding actually sorts these patterns.
            return Long.MIN_VALUE;
        }

        @Override
        public String renderKey(long bucketId)
        {
            return Double.toString(NumericUtils.sortableLongToDouble(bucketId));
        }

        @Override
        public long spannedBuckets(ByteBuffer minValue, ByteBuffer maxValue)
        {
            double min = doubleValue(minValue, width);
            double max = doubleValue(maxValue, width);

            // A non-finite endpoint makes the span pre-check inconclusive, not a breach: -Infinity/+Infinity/NaN
            // each land in a single extreme bucket of their own (see bucketIdOf), and an infinite endpoint says
            // nothing about where the finite values between the extremes lie, so no dense worst case can be
            // predicted from the min/max metadata. Return a small count (one bucket per non-finite endpoint plus
            // one for the unknown finite portion) and let the exact per-bucket enforcement during accumulation
            // (NumericFacetScan#accumulate) bound the scan instead.
            if (!Double.isFinite(min) || !Double.isFinite(max))
                return (Double.isFinite(min) ? 0 : 1) + (Double.isFinite(max) ? 0 : 1) + 1;

            double span = Math.floor(max / interval) - Math.floor(min / interval);
            if (Double.isNaN(span) || span < 0)
                return Long.MAX_VALUE;
            return span >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) span + 1;
        }
    }

    private static final class LongRange extends LongDomain
    {
        private final long[] bounds;

        LongRange(AbstractType<?> type, long[] bounds)
        {
            super(Kind.RANGE, type);
            this.bounds = bounds;
        }

        @Override
        long bucketIdOf(long value)
        {
            int idx = java.util.Arrays.binarySearch(bounds, value);
            return idx >= 0 ? idx : -idx - 2; // largest i with bounds[i] <= value, or NO_BUCKET (-1) below b0
        }

        @Override
        public String renderKey(long bucketId)
        {
            return Long.toString(bounds[(int) bucketId]);
        }

        @Override
        public int fixedBucketCount()
        {
            return bounds.length;
        }
    }

    private static final class DoubleRange extends DoubleDomain
    {
        private final double[] bounds;

        DoubleRange(AbstractType<?> type, double[] bounds)
        {
            super(Kind.RANGE, type);
            this.bounds = bounds;
        }

        @Override
        long bucketIdOf(double value)
        {
            int idx = java.util.Arrays.binarySearch(bounds, value);
            return idx >= 0 ? idx : -idx - 2;
        }

        @Override
        long signSetNaNBucketId()
        {
            // Range bucket ids are the bound ordinals, so the only id below them all is NO_BUCKET: sign-set NaN
            // patterns count in the scan total but in no bucket, like every value sorting below b0 (their index
            // encoding sorts below -Infinity). Note the asymmetry with the canonical NaN, which compares above
            // +Infinity and falls in the unbounded last bucket — the price of keeping the encoded order monotonic.
            return NO_BUCKET;
        }

        @Override
        public String renderKey(long bucketId)
        {
            return Double.toString(bounds[(int) bucketId]);
        }

        @Override
        public int fixedBucketCount()
        {
            return bounds.length;
        }
    }
}
