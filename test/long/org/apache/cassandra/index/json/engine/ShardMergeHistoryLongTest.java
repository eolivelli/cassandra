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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.index.json.engine.ShardMergeHistoryTest.History;

/**
 * The histories of {@link ShardMergeHistoryTest} with larger segments, so with more tiers.
 */
public class ShardMergeHistoryLongTest
{
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testInserts() throws IOException, InterruptedException
    {
        ShardMergeHistoryTest.run(History.INSERTS, 5 << 20, folder.newFolder().toPath());
    }

    @Test
    public void testUpdates() throws IOException, InterruptedException
    {
        ShardMergeHistoryTest.run(History.UPDATES, 5 << 20, folder.newFolder().toPath());
    }

    @Test
    public void testDeletes() throws IOException, InterruptedException
    {
        ShardMergeHistoryTest.run(History.DELETES, 5 << 20, folder.newFolder().toPath());
    }
}
