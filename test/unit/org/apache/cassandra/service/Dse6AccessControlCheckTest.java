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

import java.util.List;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY;
import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The fail-fast check on DSE access controls ({@code docs/dse-to-cc5/SECURITY.md}): {@code RESTRICT} entries and
 * row-level grants refuse the start in {@code DSE_6} mode, delegations only warn, the override property and
 * {@code NONE} let the node start. The rows are written as DSE leaves them; the DSE-only columns are added to this
 * software's {@code role_permissions} table for the tests that need them. This node never joins a ring, so the
 * cluster-wide pass cannot reach its consistency level here: what it does then (refuse, unless overridden) is tested here, and what it
 * finds on a real cluster in the in-JVM {@code Dse6GuardsTest}.
 */
public class Dse6AccessControlCheckTest extends CQLTester
{
    private static final String OVERRIDE = "-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true";
    private static final String REMEDY = "Roll this node back to DSE (the rollback procedure of the runbook), remove them there " +
                                         "(UNRESTRICT the roles, REVOKE the row-level grants) and upgrade it again; or start with " + OVERRIDE +
                                         " to drop them knowingly";
    private InternodeCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpAuth()
    {
        requireAuthentication();
    }

    @Before
    public void setUp()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void tearDown() throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        Dse6AccessControlCheck.resetLastCheck();
        for (String role : new String[]{ "analyst", "auditor", "delegate" })
            execute("DELETE FROM system_auth.role_permissions WHERE role = ?", role);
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
        Logger logger = (Logger) LoggerFactory.getLogger(Dse6AccessControlCheck.class);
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
                            .filter(e -> e.getLevel() == Level.WARN)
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

        // nothing is read with NONE
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})");
        assertThat(Dse6AccessControlCheck.recheck()).isEmpty();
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
        Dse6AccessControlCheck.verifyAfterJoin();
        // no check was made: nothing to report
        assertThat(Dse6AccessControlCheck.lastCheck()).isNull();
    }
}
