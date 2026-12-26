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

import java.nio.file.Path;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;

/**
 * The rows of the base table, as a refresh entry reads them.
 */
interface BaseRows
{
    /**
     * @return the data directories of the sstables that a read of the key opens now
     */
    Set<Path> directoriesOf(DecoratedKey key);

    /**
     * Reads what the base table holds for the key, memtables, sstables and tombstones included, without the expiration
     * evaluated.
     *
     * @return the write entry of the version that the base table keeps, with the epoch of its source: 0 when an sstable
     * holds it, otherwise the oldest memtable that holds it; null when the table holds nothing for the key
     */
    @Nullable
    QueueEntry read(DecoratedKey key);

    /**
     * @return the time in seconds before which the table may have purged its deletions
     */
    long gcBefore(long nowInSeconds);
}
