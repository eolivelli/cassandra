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

package org.apache.cassandra.index.json.write;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.engine.AppliedBatch;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.shard.IndexShard;

/**
 * The step of a start of the node that turns into placeholders the documents of the memtables that the node had not
 * flushed when it stopped: the table may have lost the writes that they describe, which the documents would go on
 * describing. The replay of the commit log makes again the documents of the writes that it finds: a placeholder keeps
 * the version, by which the write is known.
 */
public final class StartupPlaceholders
{
    private static final int BATCH = 1000;

    private final QueryDescription open;

    /**
     * @param lowWaterMark every epoch up to it has ended
     * @param endedEpochs the ones above it that have ended, in order
     * @param last the last epoch that the node may have used before this start
     */
    public StartupPlaceholders(long lowWaterMark, List<Long> endedEpochs, long last)
    {
        List<QueryDescription> ranges = new ArrayList<>();
        long from = lowWaterMark + 1;
        for (long ended : endedEpochs)
        {
            addRange(from, Math.min(ended - 1, last), ranges);
            from = ended + 1;
        }
        addRange(from, last, ranges);
        this.open = ranges.isEmpty() ? QueryDescription.noDocument() : QueryDescription.or(ranges);
    }

    private static void addRange(long first, long last, List<QueryDescription> ranges)
    {
        if (first <= last)
            ranges.add(QueryDescription.longRange(Fields.EPOCH, first, last));
    }

    /**
     * Replaces the documents of a shard, tombstones included, before anything else writes to it. What it changes is
     * neither committed nor visible: the caller commits and refreshes the shard.
     *
     * @param max the documents to replace at most
     * @param stopped asked now and then, ends the replacement with an
     * {@link org.apache.cassandra.index.json.engine.OperationStoppedException}
     * @return the documents replaced, -1 when there are more than {@code max}: the shard is then to be built again
     */
    public long replace(IndexShard shard, DocumentBuilder builder, long max, BooleanSupplier stopped)
    throws IOException
    {
        long replaced = 0;
        List<DocumentUpdate> batch = new ArrayList<>();
        // the reader has the view of the opened commit, whatever is replaced meanwhile
        try (ShardReader reader = shard.engine().acquireReader();
             SearchCursor documents = reader.search(SearchRequest.builder(open, TokenIntervals.ALL, BATCH)
                                                                 .withTombstones()
                                                                 .stopped(stopped)
                                                                 .build()))
        {
            while (documents.next())
            {
                if (++replaced > max)
                    return -1;
                batch.add(DocumentUpdate.replaceKeepingVectors(placeholder(documents, builder)));
                if (batch.size() >= BATCH)
                    apply(shard, batch);
            }
        }
        if (!batch.isEmpty())
            apply(shard, batch);
        return replaced;
    }

    private static DocumentDescription placeholder(StoredDocument document, DocumentBuilder builder)
    throws IOException
    {
        DocumentKey key = DocumentBuilder.key(ByteBuffer.wrap(document.key().array()), document.token());
        VersionMap.Entry stored = VersionMap.Entry.of(document);
        return builder.placeholder(key, stored.version(), stored.isLate(), PathIndexValues.NONE);
    }

    private static void apply(IndexShard shard, List<DocumentUpdate> batch) throws IOException
    {
        AppliedBatch applied = shard.engine().apply(batch);
        batch.clear();
        if (!applied.rejections().isEmpty())
        {
            AppliedBatch.Rejection rejection = applied.rejections().get(0);
            throw new IllegalStateException("The placeholder of " + rejection.update().key() + " was rejected",
                                            rejection.cause());
        }
    }
}
