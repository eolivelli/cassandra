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
package org.apache.cassandra.index.sai.disk;

/**
 * A {@link PostingList} whose postings additionally carry the <em>element ordinal</em> of the collection element
 * the posting's term was extracted from (opensearch-catchup W2-N3b, nested-data stage N3.2).
 * <p>
 * Element ordinals exist only for {@code values(col).field} indexes over non-frozen collections of frozen UDT
 * elements. The ordinal of an element is a stable function of the element's identity — the 32-bit Murmur hash of
 * its {@link org.apache.cassandra.db.rows.CellPath} bytes (list timeuuid / set value / map key), masked to be
 * non-negative (see {@link org.apache.cassandra.index.sai.utils.ElementOrdinals}) — so the two per-path indexes of
 * one sstable/memtable always agree on the ordinal of the same element, which is what makes per-element
 * {@code (rowId, ordinal)} intersection of {@code CONTAINS ELEMENT} sub-predicates possible
 * (see {@link org.apache.cassandra.index.sai.iterators.NestedIntersectionIterator}).
 * <p>
 * Unlike ordinary posting lists, an ordinal-bearing posting list may contain the same row id several times
 * (once per matching element, in ascending ordinal order); row ids remain non-decreasing overall. Consumers that
 * only care about rows (e.g. {@link PostingListKeyRangeIterator}) already skip consecutive duplicates.
 * <p>
 * This is the carrier interface both for the write path ({@link org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter}
 * interleaves the ordinal with each posting when ordinals are enabled) and for the read path
 * ({@link org.apache.cassandra.index.sai.disk.v1.postings.PostingsReader} exposes the interleaved ordinal).
 */
public interface PostingListWithOrdinals extends PostingList
{
    /**
     * @return the element ordinal of the posting most recently returned by {@link #nextPosting()} or
     * {@link #advance(int)}. Only meaningful when ordinals are being tracked by this posting list.
     */
    int elementOrdinal();

    /**
     * @return the number of DISTINCT rows in this posting list. Ordinal-bearing lists count (rowId, ordinal)
     * pairs in {@link #size()} — row ids repeat once per matching element — so size() over-reports the
     * matching-row estimates by the per-row element multiplicity (review round 2, m25). Defaults to
     * {@link #size()} for implementations that never repeat a row id.
     */
    default int distinctRowCount()
    {
        return size();
    }
}
