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

import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.partitions.PartitionUpdate;

/**
 * What the tests of other packages do to the queues of a table.
 */
public final class TableQueuesAccess
{
    private TableQueuesAccess()
    {
    }

    /** Asks for the refresh of a key, as a write that did not read its row does. */
    public static void refresh(TableQueues queues, DecoratedKey key, long epoch)
    {
        queues.enqueueRefresh(key, epoch);
    }

    /**
     * Takes the room of the queued writes, for writes like this one that never come.
     *
     * @return gives the room back
     */
    public static Runnable takeRoom(TableQueues queues, PartitionUpdate update)
    {
        List<PreparedEntry> prepared = new ArrayList<>();
        do
            prepared.add(queues.prepare(update));
        while (prepared.get(prepared.size() - 1).isReserved());
        return () -> prepared.forEach(PreparedEntry::writeContextClosed);
    }
}
