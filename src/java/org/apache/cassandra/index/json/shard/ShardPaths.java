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

package org.apache.cassandra.index.json.shard;

import java.nio.file.Path;

import org.apache.cassandra.db.Directories;
import org.apache.cassandra.index.json.lifecycle.IndexLifecycle;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;

/**
 * Where the files of the index are, under the directory of the table in each data directory:
 * {@code json_index/<nonce>/<generation>/<shard>/} for a shard. The nonce is that of the document index, so the
 * files of an index dropped and created again are never taken for those of the new one.
 */
public final class ShardPaths
{
    private ShardPaths()
    {
    }

    /**
     * @return the directory of the table in a data directory
     */
    public static Path tableDirectory(Directories directories, Directories.DataDirectory dataDirectory)
    {
        return directories.getLocationForDisk(dataDirectory).toPath();
    }

    /**
     * @return the directory of all the files of the index with this nonce in one data directory
     */
    public static Path indexDirectory(Path tableDirectory, String nonce)
    {
        if (!IndexOptions.isNonce(nonce))
            throw new IllegalArgumentException("Not a nonce: " + nonce);
        return tableDirectory.resolve(IndexLifecycle.DIRECTORY).resolve(nonce);
    }

    /**
     * @return the directory of a shard
     */
    public static Path shardDirectory(Path tableDirectory, String nonce, long generation, long shard)
    {
        if (generation < 0 || shard < 0)
            throw new IllegalArgumentException("Not a generation and a shard: " + generation + ", " + shard);
        return indexDirectory(tableDirectory, nonce).resolve(Long.toString(generation)).resolve(Long.toString(shard));
    }
}
