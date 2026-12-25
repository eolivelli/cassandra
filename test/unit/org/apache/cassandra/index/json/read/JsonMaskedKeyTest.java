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

package org.apache.cassandra.index.json.read;

import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.lifecycle.LiveShards;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.awaitility.Awaitility;

import static java.lang.String.format;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The permission on a masked partition key, for the statements with an expression of a JSON index, with authentication
 * and authorization on.
 */
public class JsonMaskedKeyTest extends CQLTester
{
    private static final String USER = "json_masked_key_user";
    private static final String PASSWORD = "json_masked_key_password";
    private static final int ROWS = 20;
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);

    private static final String[] USING_ID = { "{\"_id\": 7}",
                                               "{\"_id\": {\"$gt\": 5}}",
                                               "{\"_id\": {\"$ne\": 5}}",
                                               "{\"_id\": {\"$in\": []}}",
                                               "{\"_id\": {\"$exists\": true}}",
                                               "{\"\\u005fid\": 7}",
                                               "{\"$or\": [{\"name\": \"n1\"}, {\"_id\": 1}]}",
                                               "{\"$or\": [{}, {\"_id\": 1}]}",
                                               "{\"$not\": {\"_id\": 1}}",
                                               "{\"name\": {\"$in\": []}, \"_id\": 1}" };

    private static final String[] WITHOUT_ID = { "{\"name\": \"n1\"}",
                                                 "{\"name\": \"_id\"}",
                                                 "{\"a._id\": 1}",
                                                 "{\"a\": {\"_id\": 1}}",
                                                 "{}" };

    /** The time of the last tick that the test made. */
    private static long lastTick;

    private boolean allowCreate;
    private String indexName;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            return config;
        });
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        prePrepareServer();
        prepareServer();
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void createTableAndUser() throws Throwable
    {
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        superUser();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                          KEYSPACE, indexName)
                               == Index.Status.BUILD_SUCCEEDED);
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"name\": \"n" + k % 5 + "\", \"a\": {\"_id\": 1}}");
        refresh(index.lifecycle().shards());
        executeNet(format("CREATE USER %s WITH PASSWORD '%s'", USER, PASSWORD));
        executeNet(format("GRANT SELECT ON ALL KEYSPACES TO %s", USER));
        alterTable("ALTER TABLE %s ALTER k MASKED WITH DEFAULT");
    }

    @After
    public void dropUser() throws Throwable
    {
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        superUser();
        executeNet("DROP USER IF EXISTS " + USER);
    }

    /** Applies the writes that the shards have queued and makes them visible; the timer does not tick meanwhile. */
    private static void refresh(LiveShards shards) throws Exception
    {
        for (ShardQueue queue : shards.queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        lastTick = Math.max(nanoTime(), lastTick) + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    /** Switching the user resets the masking. */
    private void superUser()
    {
        useSuperUser();
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
    }

    private void restrictedUser()
    {
        useUser(USER, PASSWORD);
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
    }

    private String literal(String filter)
    {
        return format("SELECT doc FROM %%s WHERE expr(%s, '{\"filter\": %s}')", indexName, filter);
    }

    private static Object bound(String filter)
    {
        return "{\"filter\": " + filter + '}';
    }

    @Test
    public void testUserWithSelectOnly() throws Throwable
    {
        restrictedUser();
        PreparedStatement prepared = sessionNet().prepare(formatQuery("SELECT doc FROM %s WHERE expr(" + indexName +
                                                                      ", ?)"));
        String message = format("User %s has no UNMASK nor SELECT_MASKED permission on table %s.%s, cannot query " +
                                "masked columns [k]", USER, KEYSPACE, currentTable());
        for (String filter : USING_ID)
        {
            assertThatThrownBy(() -> executeNet(literal(filter))).as(filter)
                                                                 .isInstanceOf(UnauthorizedException.class)
                                                                 .hasMessage(message);
            assertThatThrownBy(() -> sessionNet().execute(prepared.bind(bound(filter))))
            .as(filter)
            .isInstanceOf(UnauthorizedException.class)
            .hasMessage(message);
        }
        for (String filter : WITHOUT_ID)
        {
            int size = executeNet(literal(filter)).all().size();
            assertThat(sessionNet().execute(prepared.bind(bound(filter))).all()).as(filter).hasSize(size);
        }
        assertThat(executeNet(literal(WITHOUT_ID[0])).all()).hasSize(ROWS / 5);
    }

    @Test
    public void testUsersWhoMayUseTheKey() throws Throwable
    {
        for (String permission : new String[]{ "SELECT_MASKED", "UNMASK" })
        {
            executeNet(format("GRANT %s ON ALL KEYSPACES TO %s", permission, USER));
            restrictedUser();
            for (String filter : USING_ID)
                executeNet(literal(filter));
            assertThat(executeNet(literal(USING_ID[0])).all()).as(permission).hasSize(1);
            superUser();
            executeNet(format("REVOKE %s ON ALL KEYSPACES FROM %s", permission, USER));
        }
        assertThat(executeNet(literal(USING_ID[0])).all()).hasSize(1);
        restrictedUser();
        assertThatThrownBy(() -> executeNet(literal(USING_ID[0]))).isInstanceOf(UnauthorizedException.class);
    }
}
