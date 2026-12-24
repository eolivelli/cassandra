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

package org.apache.cassandra.index.json;

import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index whose initialization fails reports it, with the reason.
 */
@RunWith(BMUnitRunner.class)
@BMRule(name = "check of the table",
        targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
        targetMethod = "checkTable()",
        targetLocation = FaultPointRule.AT_ENTRY,
        action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"check table\")")
public class JsonIndexInitializationTest extends CQLTester
{
    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    @Test
    public void testFailedInitializationIsReported() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        try (Fault fault = FaultPoints.fail("check table", () -> new IllegalStateException("broken disk")))
        {
            createIndexAsync("CREATE CUSTOM INDEX i ON %s (doc) USING 'JsonIndex'");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status() == Index.Status.BUILD_FAILED);
        }
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("i");
        assertThat(index.status().failure())
        .isEqualTo("The initialization of the index failed: java.lang.IllegalStateException: broken disk");

        // an unrelated change of the table checks it again, which keeps the failure
        schemaChange(formatQuery("ALTER TABLE %s WITH comment = 'unrelated'"));
        index.lifecycle().checkTable();
        assertThat(status()).isEqualTo(Index.Status.BUILD_FAILED);
        assertThat(index.status().failure())
        .isEqualTo("The initialization of the index failed: java.lang.IllegalStateException: broken disk");

        // only an initialization that succeeds clears it: the shards open on the empty table, which they cover
        index.lifecycle().getInitializationTask().call();
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(status()).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(index.status().failure()).isNull();
    }

    private Index.Status status()
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, "i");
    }
}
