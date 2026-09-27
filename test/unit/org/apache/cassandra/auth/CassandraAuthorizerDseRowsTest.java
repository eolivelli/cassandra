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

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.net.MessagingService;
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
 * <p>
 * DSE stores {@code GRANT MODIFY} as {@code UPDATE} + {@code TRUNCATE}: the pair is read as {@code MODIFY}, one of
 * them alone is dropped and listed, and GRANT and REVOKE of {@code MODIFY} keep DSE's names consistent (decision 3f).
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

    // the lone grants, the source of their listing and the one-off message are static: each test starts afresh
    @Before
    @After
    public void resetLoneGrants()
    {
        CassandraAuthorizer.resetLoneDseWriteGrants();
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
        // (UPDATE and TRUNCATE, DSE's split of MODIFY, have their own tests below: together they read as MODIFY)
        execute(format("UPDATE system_auth.role_permissions SET permissions = permissions + {'PROXY.EXECUTE', 'READ', 'WRITE', 'BACKUP'} " +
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
            for (String permission : new String[]{ "PROXY.EXECUTE", "READ", "WRITE", "BACKUP" })
                assertLoggedOnce(events, "Ignoring the unknown permission '" + permission + "' granted to role '" + role + "' on resource '");
            // the permissions of a row whose resource is unknown are dropped with it, without being parsed
            assertThat(events).noneMatch(e -> e.getFormattedMessage().contains("Ignoring the unknown permission 'SEARCH."));
            assertLoggedOnce(events, "Ignoring the unknown permission 'BACKUP' granted to role '" + role + "' on resource '" + dataResource +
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

    /**
     * DSE stores {@code GRANT MODIFY} as {@code UPDATE} + {@code TRUNCATE} (lab M1 on 6.8.65): the pair is read as
     * {@code MODIFY}, and only that, whatever the mode (the rows outlive the flag).
     */
    @Test
    public void dseModifyPairReadsAsModifyInEveryMode() throws Throwable
    {
        for (InternodeCompatibilityMode mode : InternodeCompatibilityMode.values())
        {
            String role = "dse_writer_" + mode.name().toLowerCase();
            useSuperUser();
            String table = createRoleAndTable(role);
            insertGrant(role, dataResource(table), "'UPDATE', 'TRUNCATE'");
            CassandraAuthorizer.resetLoneDseWriteGrants();

            withMode(mode, () -> withLogAppender(CassandraAuthorizer.class, appender -> {
                ResultSet listed = executeNet(format("LIST ALL PERMISSIONS OF %s", role));
                assertOnlyPermissionOnTable(listed, role, table, "MODIFY");
                Map<Pair<AuthenticatedUser, IResource>, Set<Permission>> warm = ((CassandraAuthorizer) DatabaseDescriptor.getAuthorizer()).bulkLoader().get();
                assertThat(warm.get(Pair.create(new AuthenticatedUser(role), DataResource.table(KEYSPACE, table)))).containsExactly(Permission.MODIFY);

                useUser(role, PASSWORD);
                assertWrites(table, true);
                assertThatThrownBy(() -> executeNet(format("SELECT * FROM %s.%s", KEYSPACE, table))).isInstanceOf(UnauthorizedException.class);
                assertThatThrownBy(() -> executeNet(format("ALTER TABLE %s.%s WITH comment = 'x'", KEYSPACE, table))).isInstanceOf(UnauthorizedException.class);
                assertThatThrownBy(() -> executeNet(format("DROP TABLE %s.%s", KEYSPACE, table))).isInstanceOf(UnauthorizedException.class);

                // the warm-up read the rows of the other tests too: only this role's row matters here
                assertThat(CassandraAuthorizer.loneDseWriteGrants()).noneMatch(entry -> entry.startsWith("role '" + role + "'"));
                // LIST read this role's row first, so the one-off message names it
                assertThat(appender.list.stream().filter(e -> e.getLevel() == Level.INFO && e.getFormattedMessage().equals(
                    "Reading the permissions UPDATE and TRUNCATE granted together to role '" + role + "' on resource '" + dataResource(table) +
                    "' in system_auth.role_permissions as MODIFY: DataStax Enterprise stores GRANT MODIFY this way (logged once)")).count())
                .isEqualTo(1);
                assertThat(appender.list).noneMatch(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("role '" + role + "'"));
            }));
        }
    }

    /** {@code UPDATE} alone is never widened to {@code MODIFY} (which would also grant truncate): dropped, logged once and listed. */
    @Test
    public void dseUpdateAloneIsDroppedAndListed() throws Throwable
    {
        String role = "dse_updater";
        useSuperUser();
        String table = createRoleAndTable(role);
        executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
        addNames(role, dataResource(table), "'UPDATE'");

        withLogAppender(CassandraAuthorizer.class, appender -> {
            for (int i = 0; i < 2; i++)
                assertOnlyPermissionOnTable(executeNet(format("LIST ALL PERMISSIONS OF %s", role)), role, table, "SELECT");
            useUser(role, PASSWORD);
            executeNet(format("SELECT * FROM %s.%s", KEYSPACE, table));
            assertWrites(table, false);

            assertLoggedOnce(appender.list, "Ignoring the permission 'UPDATE' granted alone to role '" + role + "' on resource '" + dataResource(table) +
                                            "' in system_auth.role_permissions: DataStax Enterprise grants it without TRUNCATE, and this software " +
                                            "has MODIFY only, which grants both, so the role loses inserts, updates and deletes. GRANT MODIFY if the " +
                                            "role should also truncate, or accept the loss (logged once per role and resource; nodetool compatstatus lists them)");
        });

        String entry = "role '" + role + "' on " + dataResource(table) + ": UPDATE";
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).containsExactly(entry);
        // what nodetool compatstatus reads, without the mode: only the rows read so far
        assertThat(MessagingService.instance().getDseLoneWriteGrants()).containsExactly(entry);
        assertThat(MessagingService.instance().getDseLoneWriteGrantsSource())
        .isEqualTo("the rows read since startup; no startup scan with internode_compatibility_mode NONE");

        // DROP ROLE forgets the role's entries
        useSuperUser();
        executeNet(format("DROP ROLE %s", role));
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();
    }

    /** {@code TRUNCATE} alone does not grant truncate here, which CQL grants only with {@code MODIFY}. */
    @Test
    public void dseTruncateAloneIsDroppedAndListed() throws Throwable
    {
        String role = "dse_truncater";
        useSuperUser();
        String table = createRoleAndTable(role);
        insertGrant(role, dataResource(table), "'TRUNCATE'");

        withLogAppender(CassandraAuthorizer.class, appender -> {
            useUser(role, PASSWORD);
            assertWrites(table, false);
            assertLoggedOnce(appender.list, "Ignoring the permission 'TRUNCATE' granted alone to role '" + role + "' on resource '" + dataResource(table) +
                                            "' in system_auth.role_permissions: DataStax Enterprise grants it without UPDATE, and this software " +
                                            "has MODIFY only, which grants both, so the role loses truncate. GRANT MODIFY if the role should also " +
                                            "insert, update and delete, or accept the loss");
        });
        useSuperUser();
        assertThat(executeNet(format("LIST ALL PERMISSIONS OF %s", role)).all()).isEmpty();
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).containsExactly("role '" + role + "' on " + dataResource(table) + ": TRUNCATE");

        // DROP TABLE forgets the table's entries
        executeNet(format("DROP TABLE %s.%s", KEYSPACE, table));
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();
    }

    /**
     * What DSE stores for MODIFY is known on data resources only: elsewhere UPDATE and TRUNCATE are unknown names, never
     * read as MODIFY (on an MBean it would allow setting attributes) and never listed.
     */
    @Test
    public void dseNamesOnOtherResourcesAreUnknown() throws Throwable
    {
        String role = "dse_jmx";
        String other = "dse_other_role";
        useSuperUser();
        createRoleAndTable(role);
        executeNet(format("CREATE ROLE %s", other));
        String mbean = "org.apache.cassandra.db:type=Tables,*";
        insertGrant(role, "mbean/" + mbean, "'SELECT', 'UPDATE', 'TRUNCATE'");
        insertGrant(role, "roles/" + other, "'DESCRIBE', 'TRUNCATE'");
        insertGrant(role, "functions/" + KEYSPACE, "'EXECUTE', 'UPDATE'");

        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        AuthenticatedUser user = new AuthenticatedUser(role);
        withLogAppender(CassandraAuthorizer.class, appender -> {
            assertThat(authorizer.authorize(user, JMXResource.mbean(mbean))).containsExactly(Permission.SELECT);
            assertThat(authorizer.authorize(user, RoleResource.role(other))).containsExactly(Permission.DESCRIBE);
            assertThat(authorizer.authorize(user, FunctionResource.keyspace(KEYSPACE))).containsExactly(Permission.EXECUTE);
            // no other test puts these names on a resource other than data: this one logs them first, once each
            assertLoggedOnce(appender.list, "Ignoring the unknown permission 'UPDATE' granted to role '" + role + "' on resource 'mbean/" + mbean + "'");
            assertLoggedOnce(appender.list, "Ignoring the unknown permission 'TRUNCATE' granted to role '" + role + "' on resource 'mbean/" + mbean + "'");
        });
        Set<String> listed = new HashSet<>();
        for (Row row : executeNet(format("LIST ALL PERMISSIONS OF %s", role)))
            listed.add(row.getString("permission"));
        assertThat(listed).containsExactlyInAnyOrder("SELECT", "DESCRIBE", "EXECUTE");
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).noneMatch(entry -> entry.startsWith("role '" + role + "'"));

        // REVOKE MODIFY on the MBean leaves them alone, like any unknown name
        ResultSet revoked = executeNet(format("REVOKE MODIFY ON MBEAN '%s' FROM %s", mbean, role));
        assertThat(revoked.getExecutionInfo().getWarnings()).containsExactly("Role '" + role + "' was not granted MODIFY on <mbean " + mbean + '>');
        assertThat(storedNamesOf(role, "mbean/" + mbean)).containsExactlyInAnyOrder("SELECT", "UPDATE", "TRUNCATE");
    }

    /**
     * Without the mode: GRANT MODIFY leaves a DSE pair as DSE wrote it (held already); REVOKE MODIFY removes DSE's names,
     * paired or alone, so that neither this node nor a DSE node grants the writes any more; GRANT MODIFY on a lone name
     * writes MODIFY only.
     */
    @Test
    public void grantAndRevokeModifyOnDseRowsWithoutTheMode() throws Throwable
    {
        assertThat(DatabaseDescriptor.isDse6CompatibilityMode()).isFalse();
        String role = "dse_granted";
        useSuperUser();
        String pairTable = createRoleAndTable(role);
        String updateTable = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String truncateTable = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        insertGrant(role, dataResource(pairTable), "'UPDATE', 'TRUNCATE'");
        insertGrant(role, dataResource(updateTable), "'UPDATE'");
        insertGrant(role, dataResource(truncateTable), "'SELECT', 'TRUNCATE'");
        insertIndexEntry(role, dataResource(updateTable));

        // the pair already is MODIFY: nothing is written
        ResultSet granted = executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, pairTable, role));
        assertThat(granted.getExecutionInfo().getWarnings()).containsExactly("Role '" + role + "' was already granted MODIFY on <table " + KEYSPACE + '.' + pairTable + '>');
        assertThat(storedNames(role, pairTable)).containsExactlyInAnyOrder("UPDATE", "TRUNCATE");

        // revoking MODIFY removes both DSE names
        ResultSet revoked = executeNet(format("REVOKE MODIFY ON %s.%s FROM %s", KEYSPACE, pairTable, role));
        assertThat(revoked.getExecutionInfo().getWarnings()).isEmpty();
        assertThat(storedNames(role, pairTable)).isEmpty();

        // a lone UPDATE is removed too, with a warning: the role did not hold MODIFY here, but a DSE node honours UPDATE;
        // the row is left empty, so its entry in the reverse index goes as well
        withLogAppender(CassandraAuthorizer.class, appender -> {
            ResultSet revokedLone = executeNet(format("REVOKE MODIFY ON %s.%s FROM %s", KEYSPACE, updateTable, role));
            String message = "Revoked UPDATE, granted by DataStax Enterprise to role '" + role + "' on " + dataResource(updateTable) +
                             ", which this software did not honour";
            assertThat(revokedLone.getExecutionInfo().getWarnings())
            .containsExactlyInAnyOrder(message, "Role '" + role + "' was not granted MODIFY on <table " + KEYSPACE + '.' + updateTable + '>');
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.INFO && e.getFormattedMessage().equals(message));
        });
        assertThat(storedNames(role, updateTable)).isEmpty();
        assertThat(indexEntries(role, dataResource(updateTable))).isZero();

        // GRANT MODIFY on a lone TRUNCATE writes this software's name only, and keeps DSE's
        listPermissions(role); // reads every row of the role: the lone TRUNCATE is listed
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).containsExactly("role '" + role + "' on " + dataResource(truncateTable) + ": TRUNCATE");
        executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, truncateTable, role));
        assertThat(storedNames(role, truncateTable)).containsExactlyInAnyOrder("SELECT", "TRUNCATE", "MODIFY");
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();
        assertThat(indexEntries(role, dataResource(truncateTable))).isEqualTo(1);

        AuthenticatedUser.permissionsCache.invalidate();
        useUser(role, PASSWORD);
        assertWrites(truncateTable, true);
        assertWrites(pairTable, false);
        assertWrites(updateTable, false);
        useSuperUser();
        listPermissions(role);
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();
    }

    /**
     * In the mode, GRANT MODIFY on a data resource writes DSE's form, UPDATE + TRUNCATE, so that the DSE nodes of the
     * cluster and a node rolled back to DSE grant it, and a REVOKE MODIFY issued on a DSE node revokes it here too;
     * REVOKE MODIFY always removes both.
     */
    @Test
    public void grantAndRevokeModifyInTheModeWriteDseNames() throws Throwable
    {
        String role = "dse_granted_in_mode";
        useSuperUser();
        String table = createRoleAndTable(role);
        String updateTable = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String truncateTable = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String pairTable = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String allTable = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        insertGrant(role, dataResource(updateTable), "'UPDATE'");
        insertGrant(role, dataResource(truncateTable), "'TRUNCATE'");
        insertGrant(role, dataResource(pairTable), "'UPDATE', 'TRUNCATE'");

        withMode(InternodeCompatibilityMode.DSE_6, () -> {
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(storedNames(role, table)).containsExactlyInAnyOrder("UPDATE", "TRUNCATE");
            assertThat(indexEntries(role, dataResource(table))).isEqualTo(1);

            listPermissions(role);
            assertThat(CassandraAuthorizer.loneDseWriteGrants()).contains("role '" + role + "' on " + dataResource(updateTable) + ": UPDATE");
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, updateTable, role));
            assertThat(storedNames(role, updateTable)).containsExactlyInAnyOrder("UPDATE", "TRUNCATE");
            assertThat(CassandraAuthorizer.loneDseWriteGrants()).noneMatch(entry -> entry.contains(dataResource(updateTable)));

            // the pair is MODIFY already: the client is told so, and no literal MODIFY is written
            ResultSet granted = executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, pairTable, role));
            assertThat(granted.getExecutionInfo().getWarnings()).containsExactly("Role '" + role + "' was already granted MODIFY on <table " + KEYSPACE + '.' + pairTable + '>');
            assertThat(storedNames(role, pairTable)).containsExactlyInAnyOrder("UPDATE", "TRUNCATE");

            executeNet(format("GRANT ALL ON %s.%s TO %s", KEYSPACE, allTable, role));
            assertThat(storedNames(role, allTable)).contains("UPDATE", "TRUNCATE", "SELECT", "ALTER").doesNotContain("MODIFY");
            // DSE's form of MODIFY is known on data resources only: elsewhere this software's name alone is written
            String mbean = "org.apache.cassandra.db:type=Tables,*";
            executeNet(format("GRANT MODIFY ON MBEAN '%s' TO %s", mbean, role));
            assertThat(storedNamesOf(role, "mbean/" + mbean)).containsExactly("MODIFY");

            AuthenticatedUser.permissionsCache.invalidate();
            useUser(role, PASSWORD);
            assertWrites(table, true);
            assertWrites(allTable, true);
            useSuperUser();

            // a DSE node's REVOKE MODIFY removes its two names: nothing is left that grants MODIFY here
            execute(format("UPDATE system_auth.role_permissions SET permissions = permissions - {'UPDATE', 'TRUNCATE'} WHERE role = '%s' AND resource = '%s'",
                           role, dataResource(table)));
            // a lone TRUNCATE revoked in the mode: reported, and removed
            ResultSet revokedLone = executeNet(format("REVOKE MODIFY ON %s.%s FROM %s", KEYSPACE, truncateTable, role));
            assertThat(revokedLone.getExecutionInfo().getWarnings())
            .contains("Revoked TRUNCATE, granted by DataStax Enterprise to role '" + role + "' on " + dataResource(truncateTable) + ", which this software did not honour");
            assertThat(storedNames(role, truncateTable)).isEmpty();
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, allTable, role));
            assertThat(storedNames(role, allTable)).isEmpty();
            AuthenticatedUser.permissionsCache.invalidate();
            useUser(role, PASSWORD);
            assertWrites(table, false);
            assertWrites(allTable, false);
            assertWrites(truncateTable, false);
            useSuperUser();
        });
    }

    /**
     * In the mode, what GRANT and REVOKE MODIFY write on a data resource does not depend on the LOCAL_ONE read of the
     * row: REVOKE removes DSE's two names even when the read saw none (a DSE node may just have granted them), and
     * GRANT writes them even when the row read already holds MODIFY.
     */
    @Test
    public void grantAndRevokeModifyStatementsInTheMode() throws Throwable
    {
        String role = "dse_statements";
        useSuperUser();
        String table = createRoleAndTable(role);
        String resource = dataResource(table);
        insertGrant(role, resource, "'UPDATE', 'TRUNCATE'");
        List<String> queries = new ArrayList<>();
        AtomicBoolean readsNothing = new AtomicBoolean();
        CassandraAuthorizer recording = new AuthTestUtils.LocalCassandraAuthorizer()
        {
            @Override
            UntypedResultSet process(String query, ConsistencyLevel cl)
            {
                queries.add(query);
                if (readsNothing.get() && query.startsWith("SELECT permissions FROM"))
                    return super.process("SELECT permissions FROM system_auth.role_permissions WHERE role = 'no_such_role' AND resource = 'data'", cl);
                return super.process(query, cl);
            }
        };
        String read = format("SELECT permissions FROM system_auth.role_permissions WHERE role = '%s' AND resource = '%s'", role, resource);
        DataResource data = DataResource.table(KEYSPACE, table);

        withMode(InternodeCompatibilityMode.DSE_6, () -> withLogAppender(CassandraAuthorizer.class, appender -> {
            // the row read holds the pair: MODIFY is held, and DSE's form is written again
            assertThat(recording.grant(AuthenticatedUser.SYSTEM_USER, EnumSet.of(Permission.MODIFY), data, RoleResource.role(role))).isEmpty();
            assertThat(queries).containsExactly(read,
                                                format("UPDATE system_auth.role_permissions SET permissions = permissions + {'UPDATE','TRUNCATE'} WHERE role = '%s' AND resource = '%s'", role, resource),
                                                format("INSERT INTO system_auth.resource_role_permissons_index (resource, role) VALUES ('%s','%s')", resource, role));

            // the read sees nothing: both names are removed all the same, silently, and the reverse index is left as it is
            queries.clear();
            readsNothing.set(true);
            assertThat(recording.revoke(AuthenticatedUser.SYSTEM_USER, EnumSet.of(Permission.MODIFY), data, RoleResource.role(role))).isEmpty();
            assertThat(queries).containsExactly(read,
                                                format("UPDATE system_auth.role_permissions SET permissions = permissions - {'UPDATE','TRUNCATE'} WHERE role = '%s' AND resource = '%s'", role, resource));
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().startsWith("Revoked "));
            assertThat(storedNamesOf(role, resource)).isEmpty();
        }));
    }

    /** Without the mode, GRANT and REVOKE send the same statements as before for rows without DSE's names. */
    @Test
    public void plainGrantAndRevokeStatementsAreUnchangedWithoutTheMode() throws Throwable
    {
        assertThat(DatabaseDescriptor.isDse6CompatibilityMode()).isFalse();
        String role = "plain_statements";
        useSuperUser();
        String table = createRoleAndTable(role);
        String resource = dataResource(table);
        List<String> queries = new ArrayList<>();
        CassandraAuthorizer recording = new AuthTestUtils.LocalCassandraAuthorizer()
        {
            @Override
            UntypedResultSet process(String query, ConsistencyLevel cl)
            {
                queries.add(query);
                return super.process(query, cl);
            }
        };
        String read = format("SELECT permissions FROM system_auth.role_permissions WHERE role = '%s' AND resource = '%s'", role, resource);

        Set<Permission> granted = recording.grant(AuthenticatedUser.SYSTEM_USER, EnumSet.of(Permission.SELECT, Permission.MODIFY), DataResource.table(KEYSPACE, table), RoleResource.role(role));
        assertThat(granted).containsExactlyInAnyOrder(Permission.SELECT, Permission.MODIFY);
        assertThat(queries).containsExactly(read,
                                            format("UPDATE system_auth.role_permissions SET permissions = permissions + {'SELECT','MODIFY'} WHERE role = '%s' AND resource = '%s'", role, resource),
                                            format("INSERT INTO system_auth.resource_role_permissons_index (resource, role) VALUES ('%s','%s')", resource, role));

        queries.clear();
        Set<Permission> revoked = recording.revoke(AuthenticatedUser.SYSTEM_USER, EnumSet.of(Permission.SELECT, Permission.MODIFY), DataResource.table(KEYSPACE, table), RoleResource.role(role));
        assertThat(revoked).containsExactlyInAnyOrder(Permission.SELECT, Permission.MODIFY);
        assertThat(queries.get(0)).isEqualTo(read);
        assertThat(queries.get(1)).isIn(format("UPDATE system_auth.role_permissions SET permissions = permissions - {'SELECT','MODIFY'} WHERE role = '%s' AND resource = '%s'", role, resource),
                                        format("UPDATE system_auth.role_permissions SET permissions = permissions - {'MODIFY','SELECT'} WHERE role = '%s' AND resource = '%s'", role, resource));
        assertThat(queries.subList(2, queries.size()))
        .containsExactly(format("DELETE FROM system_auth.resource_role_permissons_index WHERE resource = '%s' and role = '%s'", resource, role));
    }

    /** Rows without DSE's names are written and read as before without the mode, and nothing about DSE is logged. */
    @Test
    public void plainRowsAreUnchangedWithoutTheMode() throws Throwable
    {
        assertThat(DatabaseDescriptor.isDse6CompatibilityMode()).isFalse();
        String role = "plain_writer";
        useSuperUser();
        String table = createRoleAndTable(role);
        withLogAppender(CassandraAuthorizer.class, appender -> {
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));
            executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(storedNames(role, table)).containsExactlyInAnyOrder("MODIFY", "SELECT");
            AuthenticatedUser.permissionsCache.invalidate();
            useUser(role, PASSWORD);
            assertWrites(table, true);
            useSuperUser();
            ResultSet revoked = executeNet(format("REVOKE MODIFY ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(revoked.getExecutionInfo().getWarnings()).isEmpty();
            assertThat(storedNames(role, table)).containsExactly("SELECT");
            assertOnlyPermissionOnTable(executeNet(format("LIST ALL PERMISSIONS OF %s", role)), role, table, "SELECT");
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().contains("DataStax Enterprise"));
        });
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();
    }

    /** In the mode, setup() scans role_permissions once in the background and lists the lone grants in one warning. */
    @Test
    public void startupScanListsLoneGrantsInTheMode() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        insertGrant("dse_scan_update", dataResource(table), "'SELECT', 'UPDATE'");
        insertGrant("dse_scan_truncate", dataResource(table), "'TRUNCATE'");
        insertGrant("dse_scan_pair", dataResource(table), "'UPDATE', 'TRUNCATE'");
        insertGrant("dse_scan_covered", dataResource(table), "'UPDATE', 'MODIFY'");
        String updateEntry = "role 'dse_scan_update' on " + dataResource(table) + ": UPDATE";
        String truncateEntry = "role 'dse_scan_truncate' on " + dataResource(table) + ": TRUNCATE";

        // without the mode, setup() reads nothing
        List<String> queries = new ArrayList<>();
        CassandraAuthorizer recording = new AuthTestUtils.LocalCassandraAuthorizer()
        {
            @Override
            UntypedResultSet process(String query, ConsistencyLevel cl)
            {
                queries.add(query);
                return super.process(query, cl);
            }
        };
        recording.setup();
        // a scan would have been submitted before this task
        ScheduledExecutors.nonPeriodicTasks.submit(() -> {}).get();
        assertThat(queries).isEmpty();
        assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("the rows read since startup; no startup scan with internode_compatibility_mode NONE");

        String scanned = "a " + CassandraAuthorizer.authReadConsistencyLevel() + " scan at startup, then the rows read since";
        CountDownLatch release = new CountDownLatch(1);
        CassandraAuthorizer held = new AuthTestUtils.LocalCassandraAuthorizer()
        {
            @Override
            UntypedResultSet process(String query, ConsistencyLevel cl)
            {
                Uninterruptibles.awaitUninterruptibly(release);
                return super.process(query, cl);
            }
        };
        withMode(InternodeCompatibilityMode.DSE_6, () -> withLogAppender(CassandraAuthorizer.class, appender -> {
            assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("startup scan not started yet; only the rows read so far");
            try
            {
                held.setup();
                // what compatstatus shows while the scan runs
                assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo(CassandraAuthorizer.LONE_GRANTS_SCAN_RUNNING);
            }
            finally
            {
                release.countDown();
            }
            // set last by the scan, after its warning
            Util.spinAssertEquals(scanned, CassandraAuthorizer::loneDseWriteGrantsSource, 30);
            List<String> lone = CassandraAuthorizer.loneDseWriteGrants();
            assertThat(lone).contains(updateEntry, truncateEntry);
            assertThat(lone).noneMatch(entry -> entry.contains("dse_scan_pair") || entry.contains("dse_scan_covered"));
            List<ILoggingEvent> events = new ArrayList<>(appender.list);
            assertLoggedOnce(events, "Found " + lone.size() + " grant(s) of UPDATE or TRUNCATE alone in system_auth.role_permissions, " +
                                     "written by DataStax Enterprise: this software has MODIFY only, which grants both, so they are " +
                                     "dropped and these roles lose the access they gave: " + lone + ". GRANT MODIFY where the role " +
                                     "should also have the other, or accept the loss (nodetool compatstatus lists them)");
            // one warning in all: not one per row as well
            assertThat(events).noneMatch(e -> e.getFormattedMessage().startsWith("Ignoring the permission '"));
        }));
    }

    /** A scan that cannot read is retried, then gives up and leaves the listing to the rows read afterwards. */
    @Test
    public void startupScanRetriesThenGivesUp() throws Throwable
    {
        CassandraAuthorizer failing = new AuthTestUtils.LocalCassandraAuthorizer()
        {
            @Override
            UntypedResultSet process(String query, ConsistencyLevel cl)
            {
                throw new ReadTimeoutException(cl, 0, 1, false);
            }

            @Override
            long loneGrantsScanRetryDelayMillis()
            {
                return 1;
            }
        };
        ConsistencyLevel consistency = CassandraAuthorizer.authReadConsistencyLevel();
        withLogAppender(CassandraAuthorizer.class, appender -> {
            failing.scanForLoneDseWriteGrants(1);
            Util.spinAssertEquals("not scanned at startup (Operation timed out - received only 0 responses.); only the rows read since startup",
                                  CassandraAuthorizer::loneDseWriteGrantsSource, 30);
            List<ILoggingEvent> events = new ArrayList<>(appender.list);
            // the delay doubles: 1, 2, 4 and 8 ms here
            for (int attempt = 1; attempt < CassandraAuthorizer.LONE_GRANTS_SCAN_ATTEMPTS; attempt++)
            {
                String retry = "Could not scan system_auth.role_permissions at " + consistency + " for grants of UPDATE or TRUNCATE alone " +
                               "(Operation timed out - received only 0 responses.); retrying in " + (1 << (attempt - 1)) + " ms (attempt " + attempt + " of 5)";
                assertThat(events).anyMatch(e -> e.getLevel() == Level.INFO && e.getFormattedMessage().equals(retry));
            }
            assertLoggedOnce(events, "Could not scan system_auth.role_permissions at " + consistency + " for grants of UPDATE or TRUNCATE alone, " +
                                     "written by DataStax Enterprise and dropped here, in 5 attempts (Operation timed out - received only 0 responses.); " +
                                     "they are logged and listed by nodetool compatstatus as their rows are read");
        });
    }

    /** A scan whose first read fails succeeds on the second attempt. */
    @Test
    public void startupScanSucceedsOnRetry() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        // named to sort first: the warning names the first 20 lone grants only
        insertGrant("a_dse_retry_update", dataResource(table), "'UPDATE'");
        String entry = "role 'a_dse_retry_update' on " + dataResource(table) + ": UPDATE";
        AtomicInteger reads = new AtomicInteger();
        CassandraAuthorizer flaky = new AuthTestUtils.LocalCassandraAuthorizer()
        {
            @Override
            UntypedResultSet process(String query, ConsistencyLevel cl)
            {
                if (reads.incrementAndGet() == 1)
                    throw new ReadTimeoutException(cl, 0, 1, false);
                return super.process(query, cl);
            }

            @Override
            long loneGrantsScanRetryDelayMillis()
            {
                return 1;
            }
        };
        ConsistencyLevel consistency = CassandraAuthorizer.authReadConsistencyLevel();
        withLogAppender(CassandraAuthorizer.class, appender -> {
            flaky.scanForLoneDseWriteGrants(1);
            Util.spinAssertEquals("a " + consistency + " scan at startup, then the rows read since", CassandraAuthorizer::loneDseWriteGrantsSource, 30);
            List<ILoggingEvent> events = new ArrayList<>(appender.list);
            assertThat(reads.get()).isEqualTo(2);
            assertThat(events.stream().filter(e -> e.getFormattedMessage().startsWith("Could not scan ")).map(ILoggingEvent::getFormattedMessage))
            .containsExactly("Could not scan system_auth.role_permissions at " + consistency + " for grants of UPDATE or TRUNCATE alone " +
                             "(Operation timed out - received only 0 responses.); retrying in 1 ms (attempt 1 of 5)");
            assertThat(CassandraAuthorizer.loneDseWriteGrants()).contains(entry);
            assertThat(events.stream().filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().startsWith("Found ") &&
                                                   e.getFormattedMessage().contains(entry))
                             .count()).isEqualTo(1);
            assertThat(events).noneMatch(e -> e.getFormattedMessage().startsWith("No grant of UPDATE"));
        });
    }

    /** The summary warning of the scan names the first 20 lone grants and counts the others. */
    @Test
    public void startupScanWarningIsBounded() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        for (int i = 0; i < 21; i++)
            insertGrant(format("dse_bounded_%02d", i), dataResource(table), "'TRUNCATE'");
        withLogAppender(CassandraAuthorizer.class, appender -> {
            ((CassandraAuthorizer) DatabaseDescriptor.getAuthorizer()).scanForLoneDseWriteGrants(1);
            List<String> lone = CassandraAuthorizer.loneDseWriteGrants();
            assertThat(lone.size()).isGreaterThanOrEqualTo(21);
            assertLoggedOnce(appender.list, "Found " + lone.size() + " grant(s) of UPDATE or TRUNCATE alone in system_auth.role_permissions, " +
                                            "written by DataStax Enterprise: this software has MODIFY only, which grants both, so they are " +
                                            "dropped and these roles lose the access they gave: " + lone.subList(0, 20) + " and " +
                                            (lone.size() - 20) + " more. GRANT MODIFY where the role should also have the other, or accept " +
                                            "the loss (nodetool compatstatus lists them)");
        });
    }

    /**
     * DSE writes its rows with INSERT, so a row can be left with a null permissions set; GRANT and REVOKE used to fail
     * on it with a NullPointerException.
     */
    @Test
    public void grantAndRevokeOnRowWithoutPermissions() throws Throwable
    {
        String role = "dse_emptied";
        useSuperUser();
        String table = createRoleAndTable(role);
        insertGrant(role, dataResource(table), "'SELECT'");
        execute(format("UPDATE system_auth.role_permissions SET permissions = permissions - {'SELECT'} WHERE role = '%s' AND resource = '%s'", role, dataResource(table)));
        UntypedResultSet row = execute("SELECT permissions FROM system_auth.role_permissions WHERE role = ? AND resource = ?", role, dataResource(table));
        assertThat(row.size()).isEqualTo(1);
        assertThat(row.one().has("permissions")).isFalse();

        executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
        assertThat(storedNames(role, table)).containsExactly("SELECT");
        executeNet(format("REVOKE SELECT ON %s.%s FROM %s", KEYSPACE, table, role));
        ResultSet revoked = executeNet(format("REVOKE SELECT ON %s.%s FROM %s", KEYSPACE, table, role));
        assertThat(revoked.getExecutionInfo().getWarnings()).containsExactly("Role '" + role + "' was not granted SELECT on <table " + KEYSPACE + '.' + table + '>');
        assertThat(storedNames(role, table)).isEmpty();
    }

    private String createRoleAndTable(String role) throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", role, PASSWORD));
        return table;
    }

    private static String dataResource(String table)
    {
        return "data/" + KEYSPACE + '/' + table;
    }

    private void addNames(String role, String resource, String names) throws Throwable
    {
        execute(format("UPDATE system_auth.role_permissions SET permissions = permissions + {%s} WHERE role = '%s' AND resource = '%s'", names, role, resource));
    }

    private void insertIndexEntry(String role, String resource) throws Throwable
    {
        execute(format("INSERT INTO system_auth.resource_role_permissons_index (resource, role) VALUES ('%s', '%s')", resource, role));
    }

    private int indexEntries(String role, String resource) throws Throwable
    {
        return execute("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = ? AND role = ?", resource, role).size();
    }

    private Set<String> storedNames(String role, String table) throws Throwable
    {
        return storedNamesOf(role, dataResource(table));
    }

    private Set<String> storedNamesOf(String role, String resource) throws Throwable
    {
        UntypedResultSet rows = execute("SELECT permissions FROM system_auth.role_permissions WHERE role = ? AND resource = ?", role, resource);
        if (rows.isEmpty() || !rows.one().has("permissions"))
            return Collections.emptySet();
        return rows.one().getSet("permissions", UTF8Type.instance);
    }

    private void listPermissions(String role) throws Throwable
    {
        executeNet(format("LIST ALL PERMISSIONS OF %s", role));
    }

    // INSERT, UPDATE, DELETE and TRUNCATE, the operations MODIFY covers, as the current user
    private void assertWrites(String table, boolean allowed) throws Throwable
    {
        String[] statements = { format("INSERT INTO %s.%s (k, v) VALUES (1, 1)", KEYSPACE, table),
                                format("UPDATE %s.%s SET v = 2 WHERE k = 1", KEYSPACE, table),
                                format("DELETE FROM %s.%s WHERE k = 1", KEYSPACE, table),
                                format("TRUNCATE %s.%s", KEYSPACE, table) };
        for (String statement : statements)
        {
            if (allowed)
                executeNet(statement);
            else
                assertThatThrownBy(() -> executeNet(statement)).as(statement).isInstanceOf(UnauthorizedException.class);
        }
    }

    private static void withMode(InternodeCompatibilityMode mode, ThrowingRunnable test) throws Throwable
    {
        InternodeCompatibilityMode before = DatabaseDescriptor.getInternodeCompatibilityMode();
        DatabaseDescriptor.setInternodeCompatibilityMode(mode);
        try
        {
            test.run();
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(before);
        }
    }

    private interface ThrowingRunnable
    {
        void run() throws Throwable;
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
        assertOnlyPermissionOnTable(listed, role, table, "SELECT");
    }

    private static void assertOnlyPermissionOnTable(ResultSet listed, String role, String table, String permission)
    {
        int rows = 0;
        for (Row row : listed)
        {
            rows++;
            assertThat(row.getString("role")).isEqualTo(role);
            assertThat(row.getString("resource")).isEqualTo("<table " + KEYSPACE + '.' + table + '>');
            assertThat(row.getString("permission")).isEqualTo(permission);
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
