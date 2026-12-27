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

import com.google.common.annotations.VisibleForTesting;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.RoaringDocIdSet;

/**
 * The documents of the segments of a shard that should have a value of a sort key and have none. A sorted search looks
 * at them first, since the order says nothing about them. Those of a segment are found once, by its first search, and
 * kept until it is closed: at most one bit for each document and sort key. The documents replaced or removed are among
 * them, as after the build of a sort path, until a merge. So that a search does not pass over these, the others are
 * kept too, for each view of the segment.
 * <p>
 * Thread-safe.
 */
final class DocumentsWithoutSortKey
{
    /** The documents examined between two questions to the stop signal, a power of two. */
    private static final int DOCUMENTS_BETWEEN_CHECKS = 4096;

    private static final class SortKey
    {
        private final String field;
        private final QueryDescription sortable;

        private SortKey(String field, QueryDescription sortable)
        {
            this.field = field;
            this.sortable = sortable;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof SortKey
                   && field.equals(((SortKey) other).field)
                   && sortable.equals(((SortKey) other).sortable);
        }

        @Override
        public int hashCode()
        {
            return 31 * field.hashCode() + sortable.hashCode();
        }
    }

    /** Those replaced or removed included, by segment. */
    private final Map<IndexReader.CacheKey, Map<SortKey, RoaringDocIdSet>> all = new ConcurrentHashMap<>();
    /** Those neither replaced nor removed, by view of a segment. */
    private final Map<IndexReader.CacheKey, Map<SortKey, RoaringDocIdSet>> live = new ConcurrentHashMap<>();

    /**
     * @param segment with a reference held by the caller
     * @param stoppable the same with the stop signal of the read
     * @param sortable the documents that should have a value, see {@link ShardReader#findBest}
     * @param memory with the stop signal of the read
     * @return the documents without a value of the field that the view has; null when there is none
     */
    @Nullable
    DocIdSetIterator of(LeafReader segment, StoppableReader stoppable, String field, QueryDescription sortable,
                        LuceneSearch.Memory memory) throws IOException
    {
        Terms terms = segment.terms(field);
        if (terms != null && terms.getDocCount() == segment.maxDoc())
            return null;
        SortKey key = new SortKey(field, sortable);
        Map<SortKey, RoaringDocIdSet> ofView = kept(live, segment.getReaderCacheHelper());
        RoaringDocIdSet documents = ofView.get(key);
        if (documents == null)
        {
            // two searches may do it at once, with the same result
            Map<SortKey, RoaringDocIdSet> ofSegment = kept(all, segment.getCoreCacheHelper());
            RoaringDocIdSet found = ofSegment.get(key);
            if (found == null)
            {
                found = find(segment, stoppable, field, sortable, memory);
                ofSegment.put(key, found);
            }
            documents = live(segment, found, memory);
            ofView.put(key, documents);
        }
        return documents.iterator();
    }

    private static Map<SortKey, RoaringDocIdSet> kept(Map<IndexReader.CacheKey, Map<SortKey, RoaringDocIdSet>> sets,
                                                      IndexReader.CacheHelper owner)
    {
        Map<SortKey, RoaringDocIdSet> kept = sets.get(owner.getKey());
        if (kept != null)
            return kept;
        Map<SortKey, RoaringDocIdSet> added = new ConcurrentHashMap<>();
        kept = sets.putIfAbsent(owner.getKey(), added);
        if (kept != null)
            return kept;
        owner.addClosedListener(sets::remove);
        return added;
    }

    private static RoaringDocIdSet find(LeafReader segment, StoppableReader stoppable, String field,
                                        QueryDescription sortable, LuceneSearch.Memory memory) throws IOException
    {
        SortedDocValues sortKeys = segment.getSortedDocValues(field);
        LuceneShardReader.LeafValues values = new LuceneShardReader.LeafValues(segment);
        ShardQuery query = new ShardQuery(sortable);
        SegmentMatcher.Plan plan = null;
        SegmentMatcher matcher = null;
        RoaringDocIdSet.Builder documents = new RoaringDocIdSet.Builder(segment.maxDoc());
        try
        {
            for (int document = 0; document < segment.maxDoc(); document++)
            {
                if ((document & (DOCUMENTS_BETWEEN_CHECKS - 1)) == 0)
                    memory.check();
                if (sortKeys != null && sortKeys.advanceExact(document) || LuceneSearch.isTombstone(values, document))
                    continue;
                if (matcher == null)
                {
                    plan = query.plan(query.segment(stoppable, memory, true, -1));
                    matcher = plan.open(segment.maxDoc());
                }
                if (matcher.check(document) == document)
                    documents.add(document);
            }
        }
        finally
        {
            if (matcher != null)
                matcher.release();
            if (plan != null)
                plan.drop();
        }
        return documents.build();
    }

    private static RoaringDocIdSet live(LeafReader segment, RoaringDocIdSet documents, LuceneSearch.Memory memory)
    throws IOException
    {
        Bits live = LuceneShardReader.documentsOf(segment);
        DocIdSetIterator iterator = documents.iterator();
        if (live == null || iterator == null)
            return documents;
        RoaringDocIdSet.Builder kept = new RoaringDocIdSet.Builder(segment.maxDoc());
        int read = 0;
        for (int document = iterator.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS; document = iterator.nextDoc())
        {
            if ((read++ & (DOCUMENTS_BETWEEN_CHECKS - 1)) == 0)
                memory.check();
            if (live.get(document))
                kept.add(document);
        }
        return kept.build();
    }

    /** @return the segments that this keeps documents of */
    @VisibleForTesting
    int segments()
    {
        return all.size();
    }

    /** @return the views of segments that this keeps documents of */
    @VisibleForTesting
    int views()
    {
        return live.size();
    }
}
