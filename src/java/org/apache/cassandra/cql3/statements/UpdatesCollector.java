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

package org.apache.cassandra.cql3.statements;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.Clock;

public interface UpdatesCollector
{
    PartitionUpdate.Builder getPartitionUpdateBuilder(TableMetadata metadata, DecoratedKey dk, ConsistencyLevel consistency);
    /**
     * @param deadlineNanos the deadline of the request, by which the indexes validate the updates
     */
    List<IMutation> toMutations(ClientState state, long deadlineNanos);

    /**
     * As {@link #toMutations(ClientState, long)}, for a caller without a request: the deadline is the write timeout
     * from now.
     */
    default List<IMutation> toMutations(ClientState state)
    {
        long timeoutNanos = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS);
        return toMutations(state, Clock.Global.nanoTime() + timeoutNanos);
    }
}
