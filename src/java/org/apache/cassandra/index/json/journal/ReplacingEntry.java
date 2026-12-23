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
 * An entry that a {@code pending} record adds, and the sources whose entries of the same target it replaces.
 */
public final class ReplacingEntry extends JournalValue
{
    private final PendingEntry entry;
    private final List<SSTableId> replaces;

    public ReplacingEntry(PendingEntry entry, List<SSTableId> replaces)
    {
        this.entry = Objects.requireNonNull(entry);
        this.replaces = Ids.list(replaces);
    }

    public PendingEntry entry()
    {
        return entry;
    }

    public List<SSTableId> replaces()
    {
        return replaces;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "entry", entry, "replaces", replaces };
    }
}
