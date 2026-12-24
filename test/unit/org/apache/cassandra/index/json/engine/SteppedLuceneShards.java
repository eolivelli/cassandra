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

import org.apache.lucene.store.Directory;

/**
 * Lucene shards for the tests outside this package: their files are written through the file system of their path,
 * a {@code FaultyFileSystem}, whose hooks see every write, and large files are synced in steps of 32 KiB.
 */
public final class SteppedLuceneShards extends LuceneShards
{
    public static final long SYNC_STEP_BYTES = 32 << 10;

    public SteppedLuceneShards(EngineSettings settings, IoListener listener, MergeExecutor merges)
    {
        super(settings, listener, merges, SYNC_STEP_BYTES);
    }

    @Override
    Directory openLuceneDirectory(Path path) throws IOException
    {
        return new FaultDirectory(path);
    }
}
