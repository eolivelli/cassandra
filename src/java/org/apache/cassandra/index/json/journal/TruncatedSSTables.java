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

import java.util.List;
import java.util.Objects;

import org.apache.cassandra.io.sstable.SSTableId;

/**
 * Sstables of one data directory that a truncate drops. Startup does not count the ids of a data directory that is
 * missing.
 */
public final class TruncatedSSTables extends JournalValue
{
    private final String dataDirectory;
    private final List<SSTableId> ids;

    /**
     * @param dataDirectory the data directory of the table where the sstables are, as the node configured it
     */
    public TruncatedSSTables(String dataDirectory, List<SSTableId> ids)
    {
        this.dataDirectory = Objects.requireNonNull(dataDirectory);
        this.ids = Ids.list(ids);
    }

    public String dataDirectory()
    {
        return dataDirectory;
    }

    public List<SSTableId> ids()
    {
        return ids;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "dataDirectory", dataDirectory, "ids", ids };
    }
}
