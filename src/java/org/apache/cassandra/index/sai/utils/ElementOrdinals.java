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
package org.apache.cassandra.index.sai.utils;

import java.nio.ByteBuffer;

import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.utils.MurmurHash;

/**
 * Element-ordinal identity for {@code values(col).field} indexes over non-frozen collections of frozen UDT
 * elements (opensearch-catchup W2-N3b, nested-data stage N3.2, design section 0).
 * <p>
 * OpenSearch nested documents are immutable, so Lucene can use positional block ids. Cassandra rows are merged
 * from cells across sstables/memtables, so the ordinal of an element must be a stable function of the element's
 * <em>identity</em>, not its position: the 32-bit Murmur hash of the element's {@link CellPath} bytes
 * (list timeuuid / set value / map key), masked to be non-negative. One element of a non-frozen collection of
 * frozen UDTs is exactly one cell, so the per-path indexes built over the same sstable or memtable always agree
 * on the ordinal of an element, and an element can never be "split" across sstables.
 * <p>
 * Hash collisions (two different elements of the same row mapping to the same ordinal) and cross-sstable
 * staleness can only produce false-positive candidates at {@code (rowId, ordinal)} intersection time, never
 * false negatives; the unconditional per-element post-filter
 * ({@link org.apache.cassandra.db.filter.RowFilter.NestedExpression#isSatisfiedBy}) removes them.
 */
public final class ElementOrdinals
{
    private static final int SEED = 0x5AE1;

    private ElementOrdinals()
    {
    }

    /**
     * @return the non-negative element ordinal for the collection cell with the given path.
     */
    public static int ordinalOf(CellPath path)
    {
        assert path != null && path.size() == 1 : "element ordinals are only defined for non-frozen collection cells";
        ByteBuffer bytes = path.get(0);
        return MurmurHash.hash32(bytes, bytes.position(), bytes.remaining(), SEED) & 0x7FFFFFFF;
    }

    /**
     * A per-element field value paired with the ordinal of the element it was extracted from; the unit flowing
     * from {@link org.apache.cassandra.index.sai.IndexContext#getValuesWithOrdinalsOf} into the memtable index
     * and the sstable index writers.
     */
    public static final class ValueWithOrdinal
    {
        public final ByteBuffer value;
        public final int ordinal;

        public ValueWithOrdinal(ByteBuffer value, int ordinal)
        {
            this.value = value;
            this.ordinal = ordinal;
        }
    }
}
