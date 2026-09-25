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

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.Pair;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code system_auth.role_permissions} rows as DataStax Enterprise leaves them after an in-place upgrade (A21):
 * permission names and resource types this software does not have, and names of known types it cannot parse.
 * They must be ignored, not break the authorization of the role, the listing of permissions, the warm-up of the
 * permissions cache or the removal of the role.
 * <p>
 * The unknown names are logged once per JVM, so the two tests that go through the tolerant parsing use disjoint
 * names, and each asserts the logging of its own names only.
 */
public class CassandraAuthorizerDseRowsTest extends CQLTester
{
    private static final String PASSWORD = "secret";

    private static WithProperties properties;

    @BeforeClass
    public static void setupClass()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.ORG_APACHE_CASSANDRA_DISABLE_MBEAN_REGISTRATION, true);
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @AfterClass
    public static void resetProperties()
    {
        properties.close();
    }

    @Test
    public void dseGrantsAreIgnoredAndStandardGrantsStillWork() throws Throwable
    {
        String role = "dse_app";
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", role, PASSWORD));
        executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));

        // What DSE writes (A21): its own permission names mixed into a standard data row...
        String dataResource = "data/" + KEYSPACE + '/' + table;
        execute(format("UPDATE system_auth.role_permissions SET permissions = permissions + {'UPDATE', 'TRUNCATE', 'PROXY.EXECUTE', 'READ', 'WRITE', 'BACKUP'} " +
                       "WHERE role = '%s' AND resource = '%s'", role, dataResource));
        // ...its own resource types...
        String rowsResource = "rows/top_secret/data/" + KEYSPACE + '/' + table;
        String searchResource = "search/" + KEYSPACE + '.' + table;
        insertGrant(role, rowsResource, "'SELECT', 'MODIFY'");
        insertGrant(role, searchResource, "'SEARCH.CREATE', 'SEARCH.ALTER', 'SEARCH.DROP', 'SEARCH.RELOAD', 'SEARCH.REBUILD', 'SEARCH.COMMIT'");
        insertGrant(role, "rpc/DseClientTool/getData", "'EXECUTE'");
        insertGrant(role, "authentication_schemes/internal", "'EXECUTE'");
        // ...and names of known types that this software cannot parse
        String functionNoArgs = "functions/" + KEYSPACE + "/dse_function";
        String functionUnknownType = "functions/" + KEYSPACE + "/dse_function[org.apache.cassandra.db.marshal.NoSuchDseType]";
        insertGrant(role, functionNoArgs, "'EXECUTE'");
        insertGrant(role, functionUnknownType, "'EXECUTE'");

        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        assertThat(authorizer).isInstanceOf(CassandraAuthorizer.class);
        withLogAppender(CassandraAuthorizer.class, appender -> {
            // read everything twice: each unknown name is logged once, with the role and the resource of the first row found
            for (int i = 0; i < 2; i++)
            {
                // the listing shows only what exists here
                assertOnlySelectOnTable(executeNet(format("LIST ALL PERMISSIONS OF %s", role)), role, table);

                // the cache warm-up reads every row and must not throw
                Map<Pair<AuthenticatedUser, IResource>, Set<Permission>> warm = ((CassandraAuthorizer) authorizer).bulkLoader().get();
                assertThat(warm.get(Pair.create(new AuthenticatedUser(role), DataResource.table(KEYSPACE, table)))).containsExactly(Permission.SELECT);
            }

            List<ILoggingEvent> events = appender.list;
            for (String permission : new String[]{ "UPDATE", "TRUNCATE", "PROXY.EXECUTE", "READ", "WRITE", "BACKUP" })
                assertLoggedOnce(events, "Ignoring the unknown permission '" + permission + "' granted to role '" + role + "' on resource '");
            // the permissions of a row whose resource is unknown are dropped with it, without being parsed
            assertThat(events).noneMatch(e -> e.getFormattedMessage().contains("Ignoring the unknown permission 'SEARCH."));
            assertLoggedOnce(events, "Ignoring the unknown permission 'UPDATE' granted to role '" + role + "' on resource '" + dataResource +
                                     "' in system_auth.role_permissions");
            assertLoggedOnce(events, "Ignoring the grants to role '" + role + "' on resource '" + rowsResource +
                                     "' found in system_auth.role_permissions: resources of type 'rows' do not exist here");
            assertLoggedOnce(events, "Ignoring the grants to role '" + role + "' on resource '" + searchResource +
                                     "' found in system_auth.role_permissions: resources of type 'search' do not exist here");
            assertLoggedOnce(events, "resources of type 'rpc' do not exist here");
            assertLoggedOnce(events, "resources of type 'authentication_schemes' do not exist here");
            assertLoggedOnce(events, "Ignoring the grants to role '" + role + "' on resource '" + functionNoArgs +
                                     "' found in system_auth.role_permissions: the name cannot be parsed");
            assertLoggedOnce(events, "Ignoring the grants to role '" + role + "' on resource '" + functionUnknownType +
                                     "' found in system_auth.role_permissions: the name cannot be parsed");
        });

        // and the role can do what it was granted, and only that
        useUser(role, PASSWORD);
        executeNet(format("SELECT * FROM %s.%s", KEYSPACE, table));
        assertThatThrownBy(() -> executeNet(format("INSERT INTO %s.%s (k, v) VALUES (1, 1)", KEYSPACE, table))).isInstanceOf(UnauthorizedException.class);

        // granting and revoking on the row that carries DSE names still works (the row is re-read, so its DSE names go through the tolerant parser)
        useSuperUser();
        executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));
        executeNet(format("REVOKE SELECT ON %s.%s FROM %s", KEYSPACE, table, role));
        AuthenticatedUser.permissionsCache.invalidate();
        useUser(role, PASSWORD);
        executeNet(format("INSERT INTO %s.%s (k, v) VALUES (1, 1)", KEYSPACE, table));
        assertThatThrownBy(() -> executeNet(format("SELECT * FROM %s.%s", KEYSPACE, table))).isInstanceOf(UnauthorizedException.class);
    }

    @Test
    public void listAllPermissionsAndDropRoleWithDseRows() throws Throwable
    {
        String role = "dse_analytics";
        String proxied = "dse_proxied";
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", role, PASSWORD));
        executeNet(format("CREATE ROLE %s", proxied));
        executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
        // names disjoint from the other test (whose rows, if it ran first, were already logged): the proxy login on a
        // role, the resource manager resources, with their current and their legacy (pre-6) roots
        insertGrant(role, "roles/" + proxied, "'PROXY.LOGIN'");
        insertGrant(role, "any_work_pool_in_any_dc/DC1/Analytics", "'CREATE', 'DESCRIBE'");
        insertGrant(role, "any_submission_in_any_workpool_in_any_dc/DC1/Analytics/app-123", "'MODIFY'");
        insertGrant(role, "any_work_pool/Analytics", "'CREATE'");
        insertGrant(role, "any_submission/Analytics/app-123", "'MODIFY'");

        withLogAppender(CassandraAuthorizer.class, appender -> {
            // LIST ALL PERMISSIONS with no grantee reads every row of role_permissions, the DSE ones included
            int rowsOfRole = 0;
            for (Row row : executeNet("LIST ALL PERMISSIONS"))
            {
                if (!role.equals(row.getString("role")))
                    continue;
                rowsOfRole++;
                assertThat(row.getString("resource")).isEqualTo("<table " + KEYSPACE + '.' + table + '>');
                assertThat(row.getString("permission")).isEqualTo("SELECT");
            }
            assertThat(rowsOfRole).isEqualTo(1);

            List<ILoggingEvent> events = appender.list;
            assertLoggedOnce(events, "Ignoring the unknown permission 'PROXY.LOGIN' granted to role '" + role + "' on resource 'roles/" + proxied + "'");
            for (String type : new String[]{ "any_work_pool_in_any_dc", "any_submission_in_any_workpool_in_any_dc", "any_work_pool", "any_submission" })
                assertLoggedOnce(events, "' found in system_auth.role_permissions: resources of type '" + type + "' do not exist here");
        });

        // DROP ROLE removes every row of the role, the DSE ones included
        assertThat(execute("SELECT resource FROM system_auth.role_permissions WHERE role = ?", role).size()).isEqualTo(6);
        executeNet(format("DROP ROLE %s", role));
        assertThat(execute("SELECT resource FROM system_auth.role_permissions WHERE role = ?", role).size()).isZero();
        assertThat(execute("SELECT role FROM system_auth.roles WHERE role = ?", role).size()).isZero();
    }

    @Test
    public void unknownResourceNamesAreNullNotErrors()
    {
        assertThat(Resources.tryFromName("rows/top_secret/data/ks/t")).isNull();
        assertThat(Resources.tryFromName("search/ks.t")).isNull();
        assertThat(Resources.tryFromName("data/ks/t")).isEqualTo(DataResource.table("ks", "t"));
        assertThat(Resources.tryFromName("roles/r")).isEqualTo(RoleResource.role("r"));
        // a known type with a name that does not parse still throws; the authorizer catches it
        assertThatThrownBy(() -> Resources.tryFromName("functions/ks/f")).isInstanceOf(IllegalArgumentException.class);
    }

    private void insertGrant(String role, String resource, String permissions) throws Throwable
    {
        execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', '%s', {%s})", role, resource, permissions));
    }

    private static void assertOnlySelectOnTable(ResultSet listed, String role, String table)
    {
        int rows = 0;
        for (Row row : listed)
        {
            rows++;
            assertThat(row.getString("role")).isEqualTo(role);
            assertThat(row.getString("resource")).isEqualTo("<table " + KEYSPACE + '.' + table + '>');
            assertThat(row.getString("permission")).isEqualTo("SELECT");
        }
        assertThat(rows).isEqualTo(1);
    }

    private static void assertLoggedOnce(List<ILoggingEvent> events, String text)
    {
        assertThat(events.stream().filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains(text)).count())
        .as("warnings containing \"%s\" in %s", text, events)
        .isEqualTo(1);
    }
}
