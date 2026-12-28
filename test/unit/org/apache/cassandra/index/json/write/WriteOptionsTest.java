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

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.WriteOrigin;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which writes wait for room in the queues: those of the commit log replay alone, when nothing else uses the mutation
 * stage. Every other write is applied without waiting, and what finds no room is dropped with a gap. A new kind of
 * write fails this test until it is decided here.
 */
public class WriteOptionsTest
{
    private static final Map<WriteOptions, Boolean> WAITS = new EnumMap<>(WriteOptions.class);

    static
    {
        WAITS.put(WriteOptions.DEFAULT, false);
        WAITS.put(WriteOptions.DEFAULT_WITHOUT_COMMITLOG, false);
        WAITS.put(WriteOptions.FOR_READ_REPAIR, false);
        WAITS.put(WriteOptions.FOR_BOOTSTRAP_STREAMING, false);
        WAITS.put(WriteOptions.FOR_STREAMING, false);
        WAITS.put(WriteOptions.FOR_STREAMING_WITH_MV, false);
        WAITS.put(WriteOptions.FOR_COMMITLOG_REPLAY, true);
        WAITS.put(WriteOptions.FOR_PAXOS_COMMIT, false);
        WAITS.put(WriteOptions.FOR_VIEW_BUILD, false);
        WAITS.put(WriteOptions.SKIP_INDEXES_AND_COMMITLOG, false);
        WAITS.put(WriteOptions.FOR_BATCH_REPLAY, false);
        WAITS.put(WriteOptions.FOR_BATCH_CNDB_REPLAY, false);
        WAITS.put(WriteOptions.FOR_HINT_REPLAY, false);
    }

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testEveryKindOfWriteIsDecided()
    {
        assertThat(WAITS.keySet()).isEqualTo(EnumSet.allOf(WriteOptions.class));
    }

    @Test
    public void testDefault()
    {
        check(WriteOptions.DEFAULT);
    }

    @Test
    public void testDefaultWithoutCommitlog()
    {
        check(WriteOptions.DEFAULT_WITHOUT_COMMITLOG);
    }

    @Test
    public void testReadRepair()
    {
        check(WriteOptions.FOR_READ_REPAIR);
    }

    @Test
    public void testBootstrapStreaming()
    {
        check(WriteOptions.FOR_BOOTSTRAP_STREAMING);
    }

    @Test
    public void testStreaming()
    {
        check(WriteOptions.FOR_STREAMING);
    }

    @Test
    public void testStreamingWithViews()
    {
        check(WriteOptions.FOR_STREAMING_WITH_MV);
    }

    @Test
    public void testCommitLogReplay()
    {
        check(WriteOptions.FOR_COMMITLOG_REPLAY);
    }

    @Test
    public void testPaxosCommit()
    {
        check(WriteOptions.FOR_PAXOS_COMMIT);
    }

    @Test
    public void testViewBuild()
    {
        check(WriteOptions.FOR_VIEW_BUILD);
    }

    @Test
    public void testSkipIndexesAndCommitlog()
    {
        check(WriteOptions.SKIP_INDEXES_AND_COMMITLOG);
    }

    @Test
    public void testBatchReplay()
    {
        check(WriteOptions.FOR_BATCH_REPLAY);
    }

    @Test
    public void testBatchReplayOfCndb()
    {
        check(WriteOptions.FOR_BATCH_CNDB_REPLAY);
    }

    @Test
    public void testHintReplay()
    {
        check(WriteOptions.FOR_HINT_REPLAY);
    }

    /** Only the writes of the clients of this node, and its commits of LWTs, have passed its admission. */
    @Test
    public void testAdmittedWrites()
    {
        for (WriteOptions options : WriteOptions.values())
        {
            assertThat(IndexWrites.isAdmitted(options, WriteOrigin.LOCAL))
            .as("%s", options)
            .isEqualTo(options == WriteOptions.DEFAULT || options == WriteOptions.FOR_PAXOS_COMMIT);
            assertThat(IndexWrites.isAdmitted(options, WriteOrigin.UNKNOWN)).as("%s", options).isFalse();
            assertThat(IndexWrites.isAdmitted(options, null)).as("%s", options).isFalse();
        }
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        settings.skip_validation = true;
        try
        {
            assertThat(IndexWrites.isAdmitted(WriteOptions.DEFAULT, WriteOrigin.LOCAL)).isFalse();
        }
        finally
        {
            settings.skip_validation = false;
        }
    }

    private static void check(WriteOptions options)
    {
        assertThat(IndexWrites.waitsForRoom(options)).as("%s", options).isEqualTo(WAITS.get(options));
    }
}
