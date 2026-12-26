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

import java.util.Collection;
import javax.annotation.Nullable;

import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The changes of the sstables of a table other than its flushes, which the journal records. None is recorded yet.
 */
public final class SSTableEvents
{
    /** @see Index.Group#observesSSTableTransactions() */
    public boolean observesSSTableTransactions()
    {
        return true;
    }

    /** @see Index.Group#onSSTablesCommitting */
    public void onSSTablesCommitting(TimeUUID transactionId,
                                     OperationType operation,
                                     @Nullable StreamOperation stream,
                                     Collection<SSTableReader> inputs,
                                     Collection<SSTableReader> outputs,
                                     @Nullable Memtable memtable)
    {
    }

    /** @see Index.Group#onTransactionAborted(TimeUUID) */
    public void onTransactionAborted(TimeUUID transactionId)
    {
    }

    /** @see Index.Group#requiresCompactionCallbacks() */
    public boolean requiresCompactionCallbacks()
    {
        return true;
    }
}
