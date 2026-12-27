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
package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.RoaringDocIdSet;

/**
 * The documents of the segments of a shard that have no value of a sort key, without the tombstones. A sorted search
 * looks at them first, since the order says nothing about them. They are few, so they are found once for a segment, by
 * its first search, and kept until it is closed: at most one bit for each document and sort key.
 * <p>
 * Thread-safe.
 */
final class DocumentsWithoutSortKey
{
    /** The documents examined between two questions to the stop signal, a power of two. */
    private static final int DOCUMENTS_BETWEEN_CHECKS = 4096;

    private final Map<IndexReader.CacheKey, Map<String, RoaringDocIdSet>> segments = new ConcurrentHashMap<>();

    /**
     * @param segment with a reference held by the caller
     * @param memory with the stop signal of the read
     * @return the documents without a value of the field, those replaced or removed included; null when there is none
     */
    @Nullable
    DocIdSetIterator of(LeafReader segment, String field, LuceneSearch.Memory memory) throws IOException
    {
        Terms terms = segment.terms(field);
        if (terms != null && terms.getDocCount() == segment.maxDoc())
            return null;
        Map<String, RoaringDocIdSet> found = found(segment.getCoreCacheHelper());
        RoaringDocIdSet documents = found.get(field);
        if (documents == null)
        {
            // two searches may do it at once, with the same result
            documents = find(segment, field, memory);
            found.put(field, documents);
        }
        return documents.iterator();
    }

    private Map<String, RoaringDocIdSet> found(IndexReader.CacheHelper segment)
    {
        Map<String, RoaringDocIdSet> found = segments.get(segment.getKey());
        if (found != null)
            return found;
        Map<String, RoaringDocIdSet> added = new ConcurrentHashMap<>();
        found = segments.putIfAbsent(segment.getKey(), added);
        if (found != null)
            return found;
        segment.addClosedListener(segments::remove);
        return added;
    }

    private static RoaringDocIdSet find(LeafReader segment, String field, LuceneSearch.Memory memory)
    throws IOException
    {
        SortedDocValues sortKeys = segment.getSortedDocValues(field);
        LuceneShardReader.LeafValues values = new LuceneShardReader.LeafValues(segment);
        RoaringDocIdSet.Builder documents = new RoaringDocIdSet.Builder(segment.maxDoc());
        for (int document = 0; document < segment.maxDoc(); document++)
        {
            if ((document & (DOCUMENTS_BETWEEN_CHECKS - 1)) == 0)
                memory.check();
            if ((sortKeys == null || !sortKeys.advanceExact(document)) && !LuceneSearch.isTombstone(values, document))
                documents.add(document);
        }
        return documents.build();
    }

    /** @return the segments that this keeps documents of */
    int segments()
    {
        return segments.size();
    }
}
