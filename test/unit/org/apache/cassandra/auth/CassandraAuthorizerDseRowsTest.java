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

package org.apache.cassandra.auth;

import java.util.Map;
import java.util.Set;

import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.utils.Pair;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code system_auth.role_permissions} rows as DataStax Enterprise leaves them after an in-place upgrade (A21):
 * permission names and resource types this software does not have. They must be ignored, not break the
 * authorization of the role, the listing of its permissions, or the warm-up of the permissions cache.
 */
public class CassandraAuthorizerDseRowsTest extends CQLTester
{
    private static final String ROLE = "dse_app";
    private static final String PASSWORD = "secret";

    @BeforeClass
    public static void setupClass()
    {
        CassandraRelevantProperties.ORG_APACHE_CASSANDRA_DISABLE_MBEAN_REGISTRATION.setBoolean(true);
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @Test
    public void dseGrantsAreIgnoredAndStandardGrantsStillWork() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", ROLE, PASSWORD));
        executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, ROLE));

        // What DSE writes: its own permission names mixed into a standard row, and its own resource types
        String dataResource = "data/" + KEYSPACE + '/' + table;
        execute(format("UPDATE system_auth.role_permissions SET permissions = permissions + {'UPDATE', 'TRUNCATE', 'SEARCH.SEARCH'} WHERE role = '%s' AND resource = '%s'", ROLE, dataResource));
        for (String resource : new String[]{ "rows/" + KEYSPACE + '/' + table + "/1", "rpc/DseClientTool", "authentication_schemes/internal",
                                             "any_work_pool_in_any_dc", "any_submission_in_any_workpool_in_any_dc", "search/" + KEYSPACE + '/' + table })
            execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', '%s', {'SELECT', 'READ', 'WRITE', 'PROXY.LOGIN', 'BACKUP'})", ROLE, resource));

        // the listing shows only what exists here
        ResultSet listed = executeNet(format("LIST ALL PERMISSIONS OF %s", ROLE));
        int rows = 0;
        for (Row row : listed)
        {
            rows++;
            assertThat(row.getString("resource")).isEqualTo("<table " + KEYSPACE + '.' + table + '>');
            assertThat(row.getString("permission")).isEqualTo("SELECT");
        }
        assertThat(rows).isEqualTo(1);

        // the cache warm-up reads every row and must not throw
        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        assertThat(authorizer).isInstanceOf(CassandraAuthorizer.class);
        Map<Pair<AuthenticatedUser, IResource>, Set<Permission>> warm = ((CassandraAuthorizer) authorizer).bulkLoader().get();
        Set<Permission> fromWarmUp = warm.get(Pair.create(new AuthenticatedUser(ROLE), DataResource.table(KEYSPACE, table)));
        assertThat(fromWarmUp).containsExactly(Permission.SELECT);

        // and the role can do what it was granted, and only that
        useUser(ROLE, PASSWORD);
        executeNet(format("SELECT * FROM %s.%s", KEYSPACE, table));
        assertThatThrownBy(() -> executeNet(format("INSERT INTO %s.%s (k, v) VALUES (1, 1)", KEYSPACE, table))).isInstanceOf(UnauthorizedException.class);

        // granting and revoking on the row that carries DSE names still works (the row is re-read, so its DSE names go through the tolerant parser)
        useSuperUser();
        executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, ROLE));
        executeNet(format("REVOKE SELECT ON %s.%s FROM %s", KEYSPACE, table, ROLE));
        AuthenticatedUser.permissionsCache.invalidate();
        useUser(ROLE, PASSWORD);
        executeNet(format("INSERT INTO %s.%s (k, v) VALUES (1, 1)", KEYSPACE, table));
        assertThatThrownBy(() -> executeNet(format("SELECT * FROM %s.%s", KEYSPACE, table))).isInstanceOf(UnauthorizedException.class);
    }

    @Test
    public void unknownResourceNamesAreNullNotErrors()
    {
        assertThat(Resources.tryFromName("rows/ks/t/1")).isNull();
        assertThat(Resources.tryFromName("search/ks/t")).isNull();
        assertThat(Resources.tryFromName("data/ks/t")).isEqualTo(DataResource.table("ks", "t"));
        assertThat(Resources.tryFromName("roles/r")).isEqualTo(RoleResource.role("r"));
    }
}
