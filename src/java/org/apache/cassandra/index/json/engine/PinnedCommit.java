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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.function.BooleanSupplier;

/**
 * A commit whose files are kept, also after later commits and merges, until it is closed.
 * <p>
 * It belongs to who pinned it, and is closed by any thread. When the engine is closed, or fails, the files stay as they
 * are until the directory of the shard is opened again: opening it ends the pins of the previous engine.
 */
public interface PinnedCommit extends AutoCloseable
{
    CommitData data();

    /**
     * @return the files of the commit, all of them immutable and synced: linked or copied into an empty directory they
     * are a shard that can be opened at this commit. Who does so syncs them, and the directory, before the shard is
     * opened, see {@link ShardEngine.Factory#open}.
     */
    Collection<Path> files();

    /**
     * @return a view of the documents of this commit, which the caller closes. It stays usable when the pin is closed.
     * @throws EngineFailedException as {@link #verify}
     */
    ShardReader openReader() throws IOException;

    /**
     * Reads all the files of the commit and compares their checksums.
     *
     * @param stopped asked again and again meanwhile, also inside a large file
     * @throws EngineFailedException when a damaged file is also used by the last commit of the engine, or by a reader
     * of the engine that is open. The engine fails too, unless it has failed before or is closed.
     * @throws IOException when a damaged file is used by pinned commits only, or when a file cannot be read, which
     * another attempt may be able to do. The message names the file, and the engine goes on.
     * @throws OperationStoppedException when {@code stopped} answers true
     */
    void verify(BooleanSupplier stopped) throws IOException;

    /**
     * Releases the files. Closing twice has no effect. {@link #files}, {@link #openReader} and {@link #verify} throw an
     * {@link IllegalStateException} afterwards.
     */
    @Override
    void close() throws IOException;
}
