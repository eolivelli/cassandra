/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.tools;

import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.io.sstable.format.SSTableFormat;

public class StandaloneUpgrader extends StandaloneRegrader
{
    /**
     * Called from {@code com.datastax.bdp.tools.ShellToolWrapper} before {@link org.apache.cassandra.config.DatabaseDescriptor}
     * is being initialized, so {@link StandaloneRegrader} can do its thing.
     */
    public static Options init(String[] args)
    {
        return init(args, "sstableupgrade");
    }

    /**
     * Called by the sstabledowngrade script in resources/cassandra/bin via SheellToolWrapper
     */
    public static void run(Options options)
    {
        run(options, SSTableFormat.current().getLatestVersion(), OperationType.UPGRADE_SSTABLES);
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

