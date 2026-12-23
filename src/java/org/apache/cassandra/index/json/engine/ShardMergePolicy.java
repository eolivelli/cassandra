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

import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SoftDeletesRetentionMergePolicy;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.search.MatchAllDocsQuery;

/**
 * Chooses the segments to merge. This is Lucene's tiered policy with the settings of the table. It is called while the
 * writer is locked.
 * <p>
 * Tombstones are kept by the merges until they are removed. Lucene still counts the removed ones as kept, so a segment
 * in which nothing else was removed is not merged for them.
 */
final class ShardMergePolicy extends TieredMergePolicy
{
    private final EngineSettings settings;

    private ShardMergePolicy(EngineSettings settings)
    {
        this.settings = settings;
        setNoCFSRatio(0);
        setForceMergeDeletesPctAllowed(0);
    }

    static MergePolicy create(EngineSettings settings)
    {
        return new SoftDeletesRetentionMergePolicy(LuceneDocuments.TOMBSTONE, MatchAllDocsQuery::new,
                                                   new ShardMergePolicy(settings));
    }

    private void readSettings()
    {
        setMaxMergedSegmentMB(settings.maxSegmentBytes() / (double) (1 << 20));
        setDeletesPctAllowed(settings.deletesPercentAllowed());
    }

    @Override
    public MergeSpecification findMerges(MergeTrigger trigger, SegmentInfos infos, MergeContext context)
    throws IOException
    {
        readSettings();
        return super.findMerges(trigger, infos, context);
    }

    @Override
    public MergeSpecification findForcedDeletesMerges(SegmentInfos infos, MergeContext context) throws IOException
    {
        readSettings();
        return super.findForcedDeletesMerges(infos, context);
    }
}
