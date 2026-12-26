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

package org.apache.cassandra.index.json.metrics;

import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Meter;
import com.codahale.metrics.Timer;

import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.metrics.SnapshottingTimer;

/**
 * What the write path of one JSON index measures and nothing else counts. An update takes no lock.
 */
public final class WriteMetrics
{
    /** From the time an entry of a write is queued to the time its batch is applied to the shard. */
    public final Timer queueDelay = timer();
    /** The commits of the shards that wrote something, those that failed included. */
    public final Timer shardCommitTime = timer();
    /** The writes that this node refused as their coordinator because the index had no room for them. */
    public final Meter writesRefused = new Meter();

    private static Timer timer()
    {
        return new SnapshottingTimer(CassandraMetricsRegistry.createReservoir(TimeUnit.MICROSECONDS));
    }
}
