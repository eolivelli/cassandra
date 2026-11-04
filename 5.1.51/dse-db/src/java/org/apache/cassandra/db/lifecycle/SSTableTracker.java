/**
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.db.lifecycle;

import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.io.sstable.SSTable;

/**
 * A class for tracking sstables during transactions.
 */
public interface SSTableTracker
{
    /**
     * Called when a new table is about to be created, so that this table can be tracked by a transaction.
     * @param table - the new table to be tracked
     */
    void trackNew(SSTable table);


    /**
     * Called when a new table is no longer required, so that this table can be untracked by a transaction.
     * @param table - the table to be untracked
     */
    void untrackNew(SSTable table);

    /**
     * @return the type of operation tracking these sstables
     */
    OperationType opType();
}
