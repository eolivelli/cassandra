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

package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.auth.AllowAllAuthorizer;
import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.auth.IAuthorizer;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.exceptions.TombstoneAbortException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.Dse6AccessControlCheck.Findings;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY;
import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The fail-fast check on DSE access controls ({@code docs/dse-to-cc5/SECURITY.md}): {@code RESTRICT} entries and
 * row-level grants refuse the start in {@code DSE_6} mode, delegations only warn, the override property and
 * {@code NONE} let the node start. The rows are written as DSE leaves them; the DSE-only columns are added to this
 * software's {@code role_permissions} table for the tests that need them. This node never joins a ring, so the
 * cluster-wide pass cannot reach its consistency level here: what it does then (refuse, unless overridden) is tested
 * here, and what it finds on a real cluster in the in-JVM {@code Dse6GuardsTest}. The tests of the lone DSE write
 * grants that need a complete cluster-wide read give this node a token, which makes it the replica of every partition.
 * <p>
 * The lone DSE write grants ({@code UPDATE} or {@code TRUNCATE} alone, which {@code CassandraAuthorizer} drops) are
 * listed by every pass, logged in one warning by the second startup pass, and those the periodic check lists first by
 * it.
 * <p>
 * The cluster-wide pass retries a read failing on the request for a while; the tests of what it does when the read
 * cannot be made run it with a single attempt, and its retries are tested with a cluster-wide read, a clock and a pause
 * of their own.
 */
public class Dse6AccessControlCheckTest extends CQLTester
{
    private static final String OVERRIDE = "-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true";
    private static final String REMEDY = "Roll this node back to DSE (the rollback procedure of the runbook), remove them there " +
                                         "(UNRESTRICT the roles, REVOKE the row-level grants) and upgrade it again; or start with " + OVERRIDE +
                                         " to drop them knowingly";
    private static final String LONE_GRANTS_REMEDY = ". GRANT MODIFY where the role should also have the other, or accept the loss " +
                                                     "(nodetool compatstatus lists them)";
    private static final String DELEGATE_TRUNCATE = "role 'delegate' on data/ks2: TRUNCATE";
    private static final String LOCAL_QUORUM_FAILED = "Cannot achieve consistency level LOCAL_QUORUM";
    private static final String ANALYST_UPDATE = "role 'analyst' on data/ks1/t1: UPDATE";
    private static final String AUDITOR_TRUNCATE = "role 'auditor' on data/ks1: TRUNCATE";
    private static final String LOCAL_ONLY = "this node's replica only: the cluster-wide read failed (" + LOCAL_QUORUM_FAILED + ')';
    private static final String DROPPED = ", written by DataStax Enterprise: this software has MODIFY only, which grants both, so they are " +
                                          "dropped and these roles lose the access they gave: ";
    private InternodeCompatibilityMode modeBefore;
    private boolean ownsAToken;
    private final List<String> rolesToDelete = new ArrayList<>(List.of("analyst", "auditor", "delegate"));

    /** A single attempt of the cluster-wide read, for the tests where it cannot be made: restored after the class. */
    private static WithProperties singleAttempt;

    @BeforeClass
    public static void setUpAuth()
    {
        singleAttempt = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS, 0);
        requireAuthentication();
    }

    @AfterClass
    public static void restoreWait()
    {
        if (singleAttempt != null)
            singleAttempt.close();
    }

    @Before
    public void setUp()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        CassandraAuthorizer.resetLoneDseWriteGrants();
    }

    @After
    public void tearDown() throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        leaveTheRing();
        Dse6AccessControlCheck.resetLastCheck();
        CassandraAuthorizer.resetLoneDseWriteGrants();
        for (String role : rolesToDelete)
            execute("DELETE FROM system_auth.role_permissions WHERE role = ?", role);
    }

    /** Makes this node the replica of every partition, so that the cluster-wide read succeeds. */
    private void joinTheRing()
    {
        StorageService.instance.getTokenMetadata().updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(),
                                                                     FBUtilities.getBroadcastAddressAndPort());
        ownsAToken = true;
    }

    /** Back to a node without tokens, whose cluster-wide read cannot reach its consistency level. */
    private void leaveTheRing()
    {
        if (ownsAToken)
            StorageService.instance.getTokenMetadata().removeEndpoint(FBUtilities.getBroadcastAddressAndPort());
        ownsAToken = false;
    }

    private static void dse6()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
    }

    private interface Check
    {
        void run() throws Exception;
    }

    /** Runs {@code check} and returns the WARN messages {@link Dse6AccessControlCheck} logged meanwhile. */
    private static List<String> warnings(Check check) throws Exception
    {
        return messages(Dse6AccessControlCheck.class, Level.WARN, check);
    }

    /** Runs {@code check} and returns the messages of {@code level} that the logger of {@code type} logged meanwhile. */
    private static List<String> messages(Class<?> type, Level level, Check check) throws Exception
    {
        Logger logger = (Logger) LoggerFactory.getLogger(type);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            check.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        return appender.list.stream()
                            .filter(e -> e.getLevel() == level)
                            .map(ILoggingEvent::getFormattedMessage)
                            .collect(Collectors.toList());
    }

    private void addDseColumns() throws Throwable
    {
        TableMetadata table = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        if (table.getColumn(ColumnIdentifier.getInterned("restricted", true)) == null)
            execute("ALTER TABLE system_auth.role_permissions ADD (restricted set<text>, grantables set<text>)");
    }

    @Test
    public void nothingToFindOnAPlainNode() throws Throwable
    {
        dse6();
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'data/ks1/t1', {'SELECT'})");
        Dse6AccessControlCheck.Findings findings = Dse6AccessControlCheck.scan(null);
        assertThat(findings.restrictions).isEmpty();
        assertThat(findings.rowLevelGrants).isEmpty();
        assertThat(findings.delegations).isEmpty();
        Dse6AccessControlCheck.verifyAtStartup();
    }

    @Test
    public void rowLevelGrantsRefuseTheStart() throws Throwable
    {
        dse6();
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT', 'MODIFY'})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'data/ks1/table1', {'SELECT'})");
        assertThat(Dse6AccessControlCheck.scan(null).rowLevelGrants).containsExactly("role 'analyst' on rows/top_secret/data/ks1/table1: [MODIFY, SELECT]");
        assertThatThrownBy(Dse6AccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage("internode_compatibility_mode DSE_6 refused: DSE access controls that this software does not enforce would grant access " +
                    "if ignored (found by this node's replica): row-level grants [role 'analyst' on rows/top_secret/data/ks1/table1: [MODIFY, SELECT]]. " +
                    "The replica may also hold partitions this node no longer owns: if the list is stale, run nodetool cleanup system_auth on DSE. " + REMEDY);
    }

    @Test
    public void thePeriodicCheckReportsControlsThatAppearAfterTheStart() throws Throwable
    {
        dse6();
        // this node never joined a ring: the cluster-wide read fails, which is said, never reported as an all-clear
        assertThat(warnings(() -> assertThat(Dse6AccessControlCheck.recheck()).isEmpty()))
        .containsExactly("The periodic check of the DSE access controls could not read system_auth.role_permissions at LOCAL_QUORUM " +
                         "(Cannot achieve consistency level LOCAL_QUORUM); only this node's replica was checked");
        assertThat(Dse6AccessControlCheck.lastCheck().findings).isEmpty();
        assertThat(Dse6AccessControlCheck.lastCheck().source)
        .isEqualTo("this node's replica only: the cluster-wide read failed (Cannot achieve consistency level LOCAL_QUORUM)");

        // a DSE node grants row-level access after this node started: reported, the node keeps running
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})");
        assertThat(Dse6AccessControlCheck.recheck()).containsExactly("row-level grant role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]");
        assertThat(Dse6AccessControlCheck.lastCheck().findings).containsExactly("row-level grant role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]");

        execute("DELETE FROM system_auth.role_permissions WHERE role = 'analyst'");
        assertThat(Dse6AccessControlCheck.recheck()).isEmpty();

        // nothing is read, or logged, with NONE
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('auditor', 'data/ks1', {'TRUNCATE'})");
        assertThat(warnings(() -> assertThat(Dse6AccessControlCheck.recheck()).isEmpty())).isEmpty();
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();
    }

    @Test
    public void restrictionsRefuseTheStartAndDelegationsOnlyWarn() throws Throwable
    {
        addDseColumns();
        dse6();
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions, grantables) VALUES ('delegate', 'data/ks1', {'SELECT'}, {'SELECT'})");
        Dse6AccessControlCheck.Findings findings = Dse6AccessControlCheck.scan(null);
        assertThat(findings.delegations).containsExactly("role 'delegate' on data/ks1: [SELECT]");
        assertThat(findings.wouldGrantAccessIfDropped()).isFalse();
        // fail closed: dropped with a warning, the node starts; the warning comes from the cluster-wide pass only (once per start)
        assertThat(warnings(Dse6AccessControlCheck::verifyAtStartup)).isEmpty();
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true))
        {
            assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin))
            .contains("DSE AUTHORIZE FOR delegation in system_auth.role_permissions is not enforced by this software and is dropped " +
                      "(the delegate can no longer grant; re-grant AUTHORIZE where needed): role 'delegate' on data/ks1: [SELECT]");
        }

        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions, restricted) VALUES ('analyst', 'data/ks1/t1', {}, {'SELECT', 'MODIFY'})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions, restricted) VALUES ('auditor', 'data/ks1', {'SELECT'}, {})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('auditor', 'rows/audit/data/ks1/t2', {'SELECT'})");
        findings = Dse6AccessControlCheck.scan(null);
        assertThat(findings.restrictions).containsExactly("role 'analyst' on data/ks1/t1: [MODIFY, SELECT]");
        assertThat(findings.rowLevelGrants).containsExactly("role 'auditor' on rows/audit/data/ks1/t2: [SELECT]");
        assertThatThrownBy(Dse6AccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessageContaining("RESTRICT [role 'analyst' on data/ks1/t1: [MODIFY, SELECT]]; row-level grants [role 'auditor' on rows/audit/data/ks1/t2: [SELECT]]")
        .hasMessageContaining(OVERRIDE);
    }

    @Test
    public void aClusterWideReadThatCannotBeMadeRefusesTheStart() throws Throwable
    {
        dse6();
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})");
        // this node never joined a ring: the read at the authorizer's consistency (LOCAL_QUORUM) fails, and the check fails closed
        assertThatThrownBy(Dse6AccessControlCheck::verifyAfterJoin)
        .isInstanceOf(StartupException.class)
        .hasMessage("internode_compatibility_mode DSE_6 refused: unable to read system_auth.role_permissions at LOCAL_QUORUM (Cannot achieve " +
                    "consistency level LOCAL_QUORUM), so the DSE access controls this software does not enforce cannot be checked across the " +
                    "cluster; make the replicas of system_auth reachable, or start with " +
                    "-Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true to rely on the check of this node's replica alone")
        .hasCauseInstanceOf(UnavailableException.class);

        // the local-only property skips the cluster-wide read, with a warning, but not the refusal of the local findings
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true))
        {
            // the local findings are refused by this pass too, with the local text
            assertThatThrownBy(Dse6AccessControlCheck::verifyAfterJoin)
            .isInstanceOf(StartupException.class)
            .hasMessageContaining("(found by this node's replica only: the cluster-wide read failed (Cannot achieve consistency level LOCAL_QUORUM)): " +
                                  "row-level grants [role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]]. The replica may also hold partitions");
            assertThatThrownBy(Dse6AccessControlCheck::verifyAtStartup).isInstanceOf(StartupException.class);

            // with a clean table the node starts, with a warning
            execute("DELETE FROM system_auth.role_permissions WHERE role = 'analyst'");
            assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin))
            .containsExactly("unable to read system_auth.role_permissions at LOCAL_QUORUM (Cannot achieve consistency level LOCAL_QUORUM), so the " +
                             "DSE access controls this software does not enforce cannot be checked across the cluster; only this node's replica " +
                             "was checked (cassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true)");
        }
        // the override that drops the controls knowingly also accepts the unchecked cluster
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS, true))
        {
            Dse6AccessControlCheck.verifyAfterJoin();
        }
    }

    @Test
    public void theOverridePropertyLetsTheNodeStart() throws Throwable
    {
        dse6();
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})");
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS, true))
        {
            assertThat(warnings(Dse6AccessControlCheck::verifyAtStartup))
            .containsExactly("DSE access controls that this software does not enforce are ignored " +
                             "(cassandra.internode_compatibility_mode.ignore_dse_restrictions=true) and access opens up accordingly " +
                             "(this node's replica): row-level grants [role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]]");
        }
        // compatstatus shows what was dropped knowingly from the start, not only after the first periodic check
        assertThat(Dse6AccessControlCheck.lastCheck().findings).containsExactly("row-level grant role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]");
        assertThat(Dse6AccessControlCheck.lastCheck().source).isEqualTo("this node's replica");
        assertThatThrownBy(Dse6AccessControlCheck::verifyAtStartup).isInstanceOf(StartupException.class);
    }

    @Test
    public void tablesWithExtensionsAreListed() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH extensions = {'dse_rlac': 0x01, 'other': 0x02}");
        assertThat(Dse6AccessControlCheck.tablesWithExtensions()).containsExactly(KEYSPACE + '.' + currentTable() + ": [dse_rlac, other]");
        dse6();
        // listed in a warning, not refused: the RLAC keys are not known
        assertThat(warnings(Dse6AccessControlCheck::verifyAtStartup))
        .containsExactly("Tables with schema extensions this software does not interpret (DSE keeps row-level access control, search and " +
                         "graph settings there; the keys are not enforced here): [" + KEYSPACE + '.' + currentTable() + ": [dse_rlac, other]]");
    }

    @Test
    public void noneModeReadsNothing() throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        Dse6AccessControlCheck.resetLastCheck();
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})");
        Dse6AccessControlCheck.verifyAtStartup();
        // the wait property of the DSE_6 mode is not even read: a wrong value says nothing
        try (WithProperties wait = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS, "two minutes"))
        {
            assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin)).isEmpty();
        }
        // no check was made: nothing to report
        assertThat(Dse6AccessControlCheck.lastCheck()).isNull();
        assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("the rows read since startup; no startup check with internode_compatibility_mode NONE");
    }

    /** The warning of a startup pass that found the two lone grants of {@link #insertLoneWriteGrants}. */
    private static String bothFound(String source)
    {
        return "Found 2 grant(s) of UPDATE or TRUNCATE alone in system_auth.role_permissions (" + source + ')' + DROPPED +
               '[' + ANALYST_UPDATE + ", " + AUDITOR_TRUNCATE + ']' + LONE_GRANTS_REMEDY;
    }

    private void insertLoneWriteGrants() throws Throwable
    {
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'data/ks1/t1', {'SELECT', 'UPDATE'})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('auditor', 'data/ks1', {'TRUNCATE'})");
        // DSE's GRANT MODIFY, read as MODIFY, and a lone name covered by MODIFY: neither is listed
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('delegate', 'data/ks1/t1', {'UPDATE', 'TRUNCATE'})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('delegate', 'data/ks1/t2', {'UPDATE', 'MODIFY'})");
    }

    /**
     * The startup passes list the lone grants for compatstatus through CassandraAuthorizer's parsing, without its
     * warning for each row; the second startup pass logs them in one warning, here from this node's replica.
     */
    @Test
    public void loneWriteGrantsAreListedAndLoggedOnceAtStartup() throws Throwable
    {
        dse6();
        insertLoneWriteGrants();
        assertThat(Dse6AccessControlCheck.scan(null).loneWriteGrants).containsExactly(ANALYST_UPDATE, AUDITOR_TRUNCATE);
        CassandraAuthorizer.resetLoneDseWriteGrants();

        List<String> authorizerWarnings = messages(CassandraAuthorizer.class, Level.WARN, () -> {
            // the first pass lists them, and logs nothing
            assertThat(warnings(Dse6AccessControlCheck::verifyAtStartup)).isEmpty();
            assertThat(CassandraAuthorizer.loneDseWriteGrants()).containsExactly(ANALYST_UPDATE, AUDITOR_TRUNCATE);
            assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("the startup check (this node's replica), then the rows read since");

            // the second pass logs them once (here it cannot reach LOCAL_QUORUM, and relies on this node's replica)
            try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true))
            {
                assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin)).containsOnlyOnce(bothFound(LOCAL_ONLY));
            }
            assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("the startup check (" + LOCAL_ONLY + "), then the rows read since");
        });
        // not one warning per row as well
        assertThat(authorizerWarnings).noneMatch(message -> message.startsWith("Ignoring the permission '"));

        // the override that accepts an unchecked cluster logs what the first pass listed
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS, true))
        {
            assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin)).containsOnlyOnce(bothFound("this node's replica at startup"));
        }
    }

    /**
     * A complete read (the whole table at the authorizer's consistency level) lists the lone grants and forgets the
     * entries of the rows it no longer finds; a read of this node's replica only forgets the rows it reads. A lone
     * grant the periodic check finds first is logged by it, once: not again by the authorizer's read of its row.
     */
    @Test
    public void thePeriodicCheckKeepsTheListCurrent() throws Throwable
    {
        dse6();
        insertLoneWriteGrants();
        joinTheRing();
        assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin)).containsExactly(bothFound("a LOCAL_QUORUM read"));
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).containsExactly(ANALYST_UPDATE, AUDITOR_TRUNCATE);
        assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("the startup check (a LOCAL_QUORUM read), then the rows read since");

        // a DSE node drops the role 'auditor' and revokes UPDATE from 'analyst', whose row is left with no permissions
        execute("DELETE FROM system_auth.role_permissions WHERE role = 'auditor'");
        execute("UPDATE system_auth.role_permissions SET permissions = permissions - {'SELECT', 'UPDATE'} WHERE role = 'analyst' AND resource = 'data/ks1/t1'");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('delegate', 'data/ks2', {'TRUNCATE'})");

        // this node's replica only: the row read with no permissions is forgotten, the deleted one is not; the new one is logged
        leaveTheRing();
        assertThat(warnings(() -> assertThat(Dse6AccessControlCheck.recheck()).isEmpty()))
        .containsExactly("The periodic check of the DSE access controls could not read system_auth.role_permissions at LOCAL_QUORUM (" +
                         LOCAL_QUORUM_FAILED + "); only this node's replica was checked",
                         "The periodic check (" + LOCAL_ONLY + ") found 1 new grant(s) of UPDATE or TRUNCATE alone in " +
                         "system_auth.role_permissions" + DROPPED + '[' + DELEGATE_TRUNCATE + ']' + LONE_GRANTS_REMEDY);
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).containsExactly(AUDITOR_TRUNCATE, DELEGATE_TRUNCATE);
        assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("the periodic check (" + LOCAL_ONLY + "), then the rows read since");

        // logged once: the authorizer's read of the row does not log it again
        CassandraAuthorizer authorizer = (CassandraAuthorizer) DatabaseDescriptor.getAuthorizer();
        assertThat(messages(CassandraAuthorizer.class, Level.WARN, () -> authorizer.bulkLoader().get()))
        .noneMatch(message -> message.startsWith("Ignoring the permission 'TRUNCATE' granted alone to role 'delegate'"));

        // conversely, a lone grant the authorizer read first, and logged, is not logged by the periodic check
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('delegate', 'data/ks3', {'UPDATE'})");
        assertThat(messages(CassandraAuthorizer.class, Level.WARN, () -> authorizer.bulkLoader().get()))
        .containsOnlyOnce("Ignoring the permission 'UPDATE' granted alone to role 'delegate' on resource 'data/ks3' in system_auth.role_permissions: " +
                          "DataStax Enterprise grants it without TRUNCATE, and this software has MODIFY only, which grants both, so the role " +
                          "loses inserts, updates and deletes. GRANT MODIFY if the role should also truncate, or accept the loss (logged once " +
                          "per role and resource; nodetool compatstatus lists them)");

        // a complete read forgets the deleted row too, and logs nothing new: compatstatus lists them
        joinTheRing();
        assertThat(warnings(() -> assertThat(Dse6AccessControlCheck.recheck()).isEmpty())).isEmpty();
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).containsExactly(DELEGATE_TRUNCATE, "role 'delegate' on data/ks3: UPDATE");
        assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("the periodic check (a LOCAL_QUORUM read), then the rows read since");

        // a new one found by a complete read is logged too, with its source
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('auditor', 'data/ks4', {'TRUNCATE'})");
        assertThat(warnings(() -> assertThat(Dse6AccessControlCheck.recheck()).isEmpty()))
        .containsExactly("The periodic check (a LOCAL_QUORUM read) found 1 new grant(s) of UPDATE or TRUNCATE alone in system_auth.role_permissions" +
                         DROPPED + "[role 'auditor' on data/ks4: TRUNCATE]" + LONE_GRANTS_REMEDY);
    }

    /**
     * The rows of {@code rows}, then {@code fail} run by {@code hasNext()} (it throws), as a paged read whose next page
     * cannot be read fails.
     */
    private static Iterable<UntypedResultSet.Row> failingAfter(UntypedResultSet rows, Runnable fail)
    {
        return () -> new Iterator<>()
        {
            private final Iterator<UntypedResultSet.Row> iterator = rows.iterator();

            public boolean hasNext()
            {
                if (iterator.hasNext())
                    return true;
                fail.run();
                return false;
            }

            public UntypedResultSet.Row next()
            {
                return iterator.next();
            }
        };
    }

    /** A scan that fails part-way forgets the lone grants it listed first: the next periodic check logs them. */
    @Test
    public void aScanThatFailsPartWayForgetsWhatItListed() throws Throwable
    {
        dse6();
        insertLoneWriteGrants();
        UntypedResultSet analyst = execute("SELECT role, resource, permissions FROM system_auth.role_permissions WHERE role = 'analyst'");
        Dse6AccessControlCheck.Findings findings = new Dse6AccessControlCheck.Findings();
        IllegalStateException failure = new IllegalStateException("the next page cannot be read");
        assertThatThrownBy(() -> Dse6AccessControlCheck.readRows(failingAfter(analyst, () -> { throw failure; }), findings, false, false, true)).isSameAs(failure);
        assertThat(findings.newLoneWriteGrants).containsExactly(ANALYST_UPDATE);
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();

        // an Error too
        Dse6AccessControlCheck.Findings again = new Dse6AccessControlCheck.Findings();
        AssertionError error = new AssertionError("broken read");
        assertThatThrownBy(() -> Dse6AccessControlCheck.readRows(failingAfter(analyst, () -> { throw error; }), again, false, false, true)).isSameAs(error);
        assertThat(again.newLoneWriteGrants).containsExactly(ANALYST_UPDATE);
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();

        // the next check lists them first again, and logs them
        assertThat(warnings(() -> assertThat(Dse6AccessControlCheck.recheck()).isEmpty()))
        .containsExactly("The periodic check of the DSE access controls could not read system_auth.role_permissions at LOCAL_QUORUM (" +
                         LOCAL_QUORUM_FAILED + "); only this node's replica was checked",
                         "The periodic check (" + LOCAL_ONLY + ") found 2 new grant(s) of UPDATE or TRUNCATE alone in system_auth.role_permissions" +
                         DROPPED + '[' + ANALYST_UPDATE + ", " + AUDITOR_TRUNCATE + ']' + LONE_GRANTS_REMEDY);
    }

    /**
     * The warning names the first 20 lone grants and counts the others; that there are none is said at INFO after a
     * complete read only.
     */
    @Test
    public void theLoneWriteGrantsWarningIsBounded() throws Throwable
    {
        dse6();
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true))
        {
            assertThat(messages(Dse6AccessControlCheck.class, Level.INFO, Dse6AccessControlCheck::verifyAfterJoin))
            .noneMatch(message -> message.startsWith("No grant of UPDATE or TRUNCATE alone"));
        }
        joinTheRing();
        assertThat(messages(Dse6AccessControlCheck.class, Level.INFO, Dse6AccessControlCheck::verifyAfterJoin))
        .containsOnlyOnce("No grant of UPDATE or TRUNCATE alone found in system_auth.role_permissions (a LOCAL_QUORUM read)");

        List<String> lone = new ArrayList<>();
        for (int i = 0; i < Dse6AccessControlCheck.LONE_GRANTS_LOGGED + 1; i++)
        {
            String role = String.format("dse_bounded_%02d", i);
            rolesToDelete.add(role);
            execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES (?, 'data/ks1', {'TRUNCATE'})", role);
            lone.add("role '" + role + "' on data/ks1: TRUNCATE");
        }
        assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin))
        .containsExactly("Found 21 grant(s) of UPDATE or TRUNCATE alone in system_auth.role_permissions (a LOCAL_QUORUM read)" +
                         DROPPED + lone.subList(0, 20) + " and 1 more" + LONE_GRANTS_REMEDY);
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEqualTo(lone);
    }

    /** With another authorizer the lone grants are not dropped: the scans neither list nor log them. */
    @Test
    public void loneWriteGrantsAreIgnoredWithAnotherAuthorizer() throws Throwable
    {
        dse6();
        insertLoneWriteGrants();
        joinTheRing();
        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        DatabaseDescriptor.setAuthorizer(new AllowAllAuthorizer());
        try
        {
            assertThat(Dse6AccessControlCheck.scan(null).loneWriteGrants).isEmpty();
            assertThat(messages(Dse6AccessControlCheck.class, Level.INFO, Dse6AccessControlCheck::verifyAfterJoin)).isEmpty();
            assertThat(warnings(Dse6AccessControlCheck::verifyAfterJoin)).isEmpty();
            assertThat(warnings(() -> assertThat(Dse6AccessControlCheck.recheck()).isEmpty())).isEmpty();
        }
        finally
        {
            DatabaseDescriptor.setAuthorizer(authorizer);
        }
        assertThat(CassandraAuthorizer.loneDseWriteGrants()).isEmpty();
        assertThat(CassandraAuthorizer.loneDseWriteGrantsSource()).isEqualTo("startup check not run yet; only the rows read so far");
    }

    // ---- the retries of the cluster-wide read ----

    private static final long PAUSE = SECONDS.toNanos(Dse6AccessControlCheck.RETRY_INTERVAL_SECONDS);
    private static final String TIMED_OUT = "Operation timed out - received only 0 responses.";

    /** A clock the pauses and the reads move forward, recording the pauses. */
    private static final class FakeTime implements LongConsumer
    {
        final AtomicLong now = new AtomicLong();
        final List<Long> pauses = new ArrayList<>();

        @Override
        public void accept(long nanos)
        {
            pauses.add(nanos);
            now.addAndGet(nanos);
        }
    }

    /**
     * A cluster-wide read that takes {@code readNanos} of {@code time}, throws the given failures in turn, then returns
     * {@code findings}, or times out for ever when there are none; counts its attempts.
     */
    private static final class ScriptedRead implements Function<ConsistencyLevel, Findings>
    {
        final Iterator<RuntimeException> failures;
        final Findings findings;
        final FakeTime time;
        final long readNanos;
        int attempts;

        ScriptedRead(List<RuntimeException> failures, Findings findings, FakeTime time, long readNanos)
        {
            this.failures = failures.iterator();
            this.findings = findings;
            this.time = time;
            this.readNanos = readNanos;
        }

        ScriptedRead(List<RuntimeException> failures, Findings findings, FakeTime time)
        {
            this(failures, findings, time, 0);
        }

        @Override
        public Findings apply(ConsistencyLevel consistency)
        {
            attempts++;
            time.now.addAndGet(readNanos);
            assertThat(consistency).isEqualTo(ConsistencyLevel.LOCAL_QUORUM);
            if (failures.hasNext())
                throw failures.next();
            if (findings == null)
                throw new ReadTimeoutException(ConsistencyLevel.LOCAL_QUORUM, 0, 2, false);
            return findings;
        }
    }

    private static String retryWarning(int attempt, String failure, long waitSeconds)
    {
        return "The startup check of the DSE access controls could not read system_auth.role_permissions at LOCAL_QUORUM (attempt " + attempt +
               ": " + failure + "); retrying in " + Dse6AccessControlCheck.RETRY_INTERVAL_SECONDS + " s, for up to " + waitSeconds + " s " +
               "(cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds): the replicas of system_auth may not be reachable yet";
    }

    private static String unableToRead(String failure, String tried)
    {
        return "unable to read system_auth.role_permissions at LOCAL_QUORUM (" + failure + ')' + tried + ", so the DSE access controls this " +
               "software does not enforce cannot be checked across the cluster";
    }

    private static String refusal(String failure, String tried)
    {
        return "internode_compatibility_mode DSE_6 refused: " + unableToRead(failure, tried) + "; make the replicas of system_auth reachable, " +
               "or start with -Dcassandra.internode_compatibility_mode.dse_restrictions_local_check_only=true to rely on the check of this node's " +
               "replica alone";
    }

    /** Replicas not reachable yet, then a timeout, then the read succeeds: the pass waits for it and checks as usual. */
    @Test
    public void aClusterWideReadFailingOnTheRequestIsRetriedUntilTheReplicasAnswer() throws Throwable
    {
        dse6();
        FakeTime time = new FakeTime();
        ScriptedRead read = new ScriptedRead(List.of(UnavailableException.create(ConsistencyLevel.LOCAL_QUORUM, 2, 1),
                                                     new ReadTimeoutException(ConsistencyLevel.LOCAL_QUORUM, 0, 2, false)),
                                             new Findings(), time);
        List<String> infos = new ArrayList<>();
        List<String> warnings = warnings(() -> infos.addAll(messages(Dse6AccessControlCheck.class, Level.INFO,
                                                                     () -> Dse6AccessControlCheck.verifyAfterJoin(read, time.now::get, time,
                                                                                                                  SECONDS.toNanos(120), PAUSE))));
        assertThat(read.attempts).isEqualTo(3);
        assertThat(time.pauses).containsExactly(PAUSE, PAUSE);
        assertThat(warnings).containsExactly(retryWarning(1, LOCAL_QUORUM_FAILED, 120), retryWarning(2, TIMED_OUT, 120));
        assertThat(infos).contains("The startup check of the DSE access controls read system_auth.role_permissions at LOCAL_QUORUM on attempt 3");
        assertThat(Dse6AccessControlCheck.lastCheck().source).isEqualTo("a LOCAL_QUORUM read");
    }

    /** What the read finds once it succeeds after retries is refused as always. */
    @Test
    public void aClusterWideReadThatSucceedsAfterRetriesStillRefusesWhatItFinds()
    {
        dse6();
        Findings findings = new Findings();
        findings.rowLevelGrants.add("role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]");
        FakeTime time = new FakeTime();
        ScriptedRead read = new ScriptedRead(List.of(new ReadTimeoutException(ConsistencyLevel.LOCAL_QUORUM, 1, 2, false)), findings, time);
        assertThatThrownBy(() -> Dse6AccessControlCheck.verifyAfterJoin(read, time.now::get, time, SECONDS.toNanos(120), PAUSE))
        .isInstanceOf(StartupException.class)
        .hasMessage("internode_compatibility_mode DSE_6 refused: DSE access controls that this software does not enforce would grant access " +
                    "if ignored (found by a LOCAL_QUORUM read): row-level grants [role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]]. " +
                    REMEDY);
        assertThat(read.attempts).isEqualTo(2);
    }

    /**
     * A read still failing when the next attempt would start after the wait refuses the start as before, naming the
     * attempts; an attempt that would start exactly at the end of the wait is still made.
     */
    @Test
    public void aClusterWideReadStillFailingAfterTheWaitRefusesTheStart() throws Throwable
    {
        dse6();
        // attempts at 0, 5 and 10 s: the one at 10 s starts exactly at the end of the wait, one at 15 s would start after it
        FakeTime time = new FakeTime();
        ScriptedRead read = new ScriptedRead(List.of(), null, time);
        assertThatThrownBy(() -> Dse6AccessControlCheck.verifyAfterJoin(read, time.now::get, time, SECONDS.toNanos(10), PAUSE))
        .isInstanceOf(StartupException.class)
        .hasMessage(refusal(TIMED_OUT, " after 3 attempts in 10 s"))
        .hasCauseInstanceOf(ReadTimeoutException.class);
        assertThat(read.attempts).isEqualTo(3);
        assertThat(time.pauses).containsExactly(PAUSE, PAUSE);
    }

    /** A wait of 0 makes a single attempt, whatever the pause and the clock. */
    @Test
    public void aWaitOfZeroMakesASingleAttempt()
    {
        dse6();
        FakeTime time = new FakeTime();
        ScriptedRead read = new ScriptedRead(List.of(), null, time);
        assertThatThrownBy(() -> Dse6AccessControlCheck.verifyAfterJoin(read, time.now::get, time, 0, 0))
        .isInstanceOf(StartupException.class)
        .hasMessage(refusal(TIMED_OUT, ""));
        assertThat(read.attempts).isEqualTo(1);
        assertThat(time.pauses).isEmpty();
    }

    /** The time the reads themselves take counts: with 5 s timeouts, attempts start at 0, 10 and 20 s within a 22 s wait. */
    @Test
    public void theTimeOfTheReadsCountsInTheWait()
    {
        dse6();
        FakeTime time = new FakeTime();
        ScriptedRead read = new ScriptedRead(List.of(), null, time, SECONDS.toNanos(5));
        assertThatThrownBy(() -> Dse6AccessControlCheck.verifyAfterJoin(read, time.now::get, time, SECONDS.toNanos(22), PAUSE))
        .isInstanceOf(StartupException.class)
        .hasMessage(refusal(TIMED_OUT, " after 3 attempts in 25 s"));
        assertThat(read.attempts).isEqualTo(3);
        assertThat(time.pauses).containsExactly(PAUSE, PAUSE);
    }

    /** A read failing otherwise than on the request, or aborted by the guardrails, is a real failure: refused at once, never retried. */
    @Test
    public void aClusterWideReadFailingOtherwiseIsNotRetried()
    {
        dse6();
        RuntimeException aborted = new TombstoneAbortException("too many tombstones", 1, 100_001, false, ConsistencyLevel.LOCAL_QUORUM, 0, 2, Map.of());
        for (RuntimeException failure : List.of(new IllegalStateException("unreadable row"), aborted))
        {
            FakeTime time = new FakeTime();
            ScriptedRead read = new ScriptedRead(List.of(failure), new Findings(), time);
            assertThatThrownBy(() -> Dse6AccessControlCheck.verifyAfterJoin(read, time.now::get, time, SECONDS.toNanos(120), PAUSE))
            .isInstanceOf(StartupException.class)
            .hasMessage(refusal(failure.getMessage(), ""))
            .hasCause(failure);
            assertThat(read.attempts).isEqualTo(1);
            assertThat(time.pauses).isEmpty();
        }
    }

    /**
     * The real pass, with the wait property: retried (one pause of 5 s within a 7 s wait) then refused on this node,
     * which never joined a ring; not retried at all when the local-only or ignore property says what to do; an invalid
     * value refuses the start with the property named. The declared default is 120 seconds.
     */
    @Test
    public void theWaitPropertyOfTheRealPass() throws Throwable
    {
        dse6();
        assertThat(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS.getDefaultValue()).isEqualTo("120");
        try (WithProperties wait = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS, 7))
        {
            assertThatThrownBy(Dse6AccessControlCheck::verifyAfterJoin)
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith("internode_compatibility_mode DSE_6 refused: unable to read system_auth.role_permissions at LOCAL_QUORUM (" +
                                    LOCAL_QUORUM_FAILED + ") after 2 attempts in ");
            for (CassandraRelevantProperties property : new CassandraRelevantProperties[]{ INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY,
                                                                                            INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS })
            {
                try (WithProperties fallback = new WithProperties().set(property, true))
                {
                    List<String> warnings = warnings(Dse6AccessControlCheck::verifyAfterJoin);
                    assertThat(warnings).as(property.getKey()).noneMatch(line -> line.contains("retrying in"));
                    assertThat(warnings).as(property.getKey()).anyMatch(line -> line.startsWith(unableToRead(LOCAL_QUORUM_FAILED, "")));
                }
            }
        }
        // a value that is not a decimal number of seconds, whether or not a fallback property makes the wait unused
        for (String invalid : new String[]{ "two minutes", "0x78" })
        {
            try (WithProperties wait = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS, invalid))
            {
                String refused = "internode_compatibility_mode DSE_6 refused: invalid value '" + invalid + "' for " +
                                 "cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds: a number of seconds is expected";
                assertThatThrownBy(Dse6AccessControlCheck::verifyAfterJoin).isInstanceOf(StartupException.class).hasMessage(refused);
                for (CassandraRelevantProperties fallback : new CassandraRelevantProperties[]{ INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY,
                                                                                                INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS })
                {
                    try (WithProperties set = new WithProperties().set(fallback, true))
                    {
                        assertThatThrownBy(Dse6AccessControlCheck::verifyAfterJoin).as(fallback.getKey()).isInstanceOf(StartupException.class).hasMessage(refused);
                    }
                }
            }
        }
    }
}
