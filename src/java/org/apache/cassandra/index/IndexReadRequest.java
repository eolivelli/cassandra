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

package org.apache.cassandra.index;

/**
 * What the coordinator of an index read asks of one replica, beside the {@link org.apache.cassandra.db.ReadCommand}:
 * how much to return before it stops and reports where, in an {@link IndexReadResult}. Sent only for the query plans
 * that {@linkplain Index.QueryPlan#usesStopPositions() use stop positions}.
 */
public final class IndexReadRequest
{
    /** The number of rows after which the replica stops. */
    public final int rowLimit;

    /**
     * The size of the rows after which the replica stops, in bytes: the sum of their
     * {@link org.apache.cassandra.db.rows.Row#dataSize()}. The coordinator measures the rows it holds in the same way.
     */
    public final long byteLimit;

    /** The time since the start of the query on the coordinator, when the request was sent. */
    public final long elapsedMillis;

    public IndexReadRequest(int rowLimit, long byteLimit, long elapsedMillis)
    {
        this.rowLimit = rowLimit;
        this.byteLimit = byteLimit;
        this.elapsedMillis = elapsedMillis;
    }
}
