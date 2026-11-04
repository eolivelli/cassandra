/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.tools;

import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.io.sstable.format.SSTableFormat;

public class StandaloneDowngrader extends StandaloneRegrader
{
    /**
     * Called from {@code com.datastax.bdp.tools.ShellToolWrapper} before {@link org.apache.cassandra.config.DatabaseDescriptor}
     * is being initialized, so {@link StandaloneRegrader} can do its thing.
     */
    public static Options init(String[] args)
    {
        return init(args, "sstabledowngrade");
    }

    /**
     * Called by the sstabledowngrade script in resources/cassandra/bin via SheellToolWrapper
     */
    public static void run(Options options)
    {
        run(options, SSTableFormat.ossDowngradeVersion(), OperationType.DOWNGRADE_SSTABLES);
    }

    /**
     * Called by the sstabledowngrade script in dse-db/bin
     */
    public static void main(String[] args)
    {
        Options options = init(args);
        run(options);
    }
}
