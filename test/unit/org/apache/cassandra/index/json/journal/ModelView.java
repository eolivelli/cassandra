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

package org.apache.cassandra.index.json.journal;

import java.util.Arrays;
import java.util.BitSet;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.cassandra.index.json.journal.ModelTokens.POINTS;

/**
 * A checkpoint in a form that does not depend on how a state cuts its pending set into entries: per target, source,
 * mode, cause and report, the sequence of each point and the oldest {@code since}; the known sstables, the shards and
 * the open transactions without their order. Two states that hold the same are equal in this form.
 */
final class ModelView
{
    private final TreeMap<String, String> fields = new TreeMap<>();

    ModelView(Checkpoint checkpoint)
    {
        fields.put("time", Long.toString(checkpoint.time()));
        fields.put("next ids", checkpoint.nextGenerationId() + " " + checkpoint.nextShardId());
        fields.put("generations", checkpoint.generations().toString());
        for (Shard shard : checkpoint.shards())
            fields.put("shard " + shard.id(), shard.toString());
        fields.put("epochs", checkpoint.lowWaterMark() + " " + checkpoint.endedEpochs());
        for (KnownSSTable sstable : checkpoint.known())
            fields.put("known " + sstable.id(), sstable.toString());
        fields.put("truncate", String.valueOf(checkpoint.truncate()));
        fields.put("settings", checkpoint.settings().toString());
        for (OpenTransaction transaction : checkpoint.openTransactions())
        {
            JournalRecord.TransactionRecord record = (JournalRecord.TransactionRecord) transaction.record();
            fields.put("open " + record.transaction(), transaction.sequence() + " " + record);
        }
        Map<String, long[]> sequences = new TreeMap<>();
        Map<String, Long> since = new TreeMap<>();
        for (CheckpointEntry entry : checkpoint.pending())
        {
            PendingEntry pending = entry.entry();
            String key = "pending " + pending.target() + " " + pending.source() + " "
                         + (pending.mode() == null ? "-" : pending.mode().code()) + " " + pending.cause().code() + " "
                         + pending.report().code();
            long[] points = sequences.computeIfAbsent(key, k -> new long[POINTS]);
            for (int i = 0; i < pending.ranges().size(); i++)
            {
                BitSet range = ModelTokens.points(pending.ranges().get(i));
                for (int p = range.nextSetBit(0); p >= 0; p = range.nextSetBit(p + 1))
                    points[p] = Math.max(points[p], entry.sequences().get(i));
            }
            since.merge(key, pending.since(), Math::min);
        }
        for (Map.Entry<String, long[]> entry : sequences.entrySet())
            fields.put(entry.getKey(), Arrays.toString(entry.getValue()) + " since " + since.get(entry.getKey()));
    }

    /**
     * @return the fields that differ, empty when the views are equal
     */
    String difference(ModelView other)
    {
        StringBuilder text = new StringBuilder();
        TreeMap<String, String> all = new TreeMap<>(fields);
        all.putAll(other.fields);
        for (String key : all.keySet())
        {
            String a = fields.get(key);
            String b = other.fields.get(key);
            if (a == null || !a.equals(b))
                text.append(key).append(": ").append(a).append(" / ").append(b).append('\n');
        }
        return text.toString();
    }
}
