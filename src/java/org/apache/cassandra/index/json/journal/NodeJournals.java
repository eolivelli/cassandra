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

import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * The journal threads of the node, started with its first JSON index.
 */
public final class NodeJournals
{
    private static final class Holder
    {
        static final JournalDisks DISKS =
            new JournalDisks(Clock.Global.clock(), executorFactory().scheduled(false, "JsonIndexJournalCheck"));
    }

    private NodeJournals()
    {
    }

    /**
     * @return the threads that write the journals of every table, one per data directory
     */
    public static JournalDisks disks()
    {
        return Holder.DISKS;
    }
}
