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
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.Uninterruptibles;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.ReadAbortException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Clock;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * The fail-fast check on DataStax Enterprise access controls this software does not enforce
 * ({@code docs/dse-to-cc5/SECURITY.md}, decision of the project owner, 2026-09-25): anything that restricts access
 * on DSE and is silently ignored here would grant access after the upgrade, so a node in
 * {@code internode_compatibility_mode: DSE_6} refuses to start while such controls exist.
 * <p>
 * What is matched in {@code system_auth.role_permissions} (the table DSE leaves behind, see the 6.9.26 schema capture):
 * <ul>
 * <li>a non-empty {@code restricted} set: a DSE {@code RESTRICT} (per-role deny list). The column exists in DSE's
 *     table only, so it is queried only when the loaded schema has it;</li>
 * <li>a resource starting with {@code rows/}: a DSE row-level access control grant
 *     ({@code rows/<target>/data/<ks>/<table>}, A21).</li>
 * </ul>
 * A non-empty {@code grantables} set (a DSE {@code AUTHORIZE FOR} delegation) only removes access when dropped and
 * is reported with one warning per entry. A DSE {@code UPDATE} or {@code TRUNCATE} granted alone on a data resource,
 * which {@code CassandraAuthorizer} drops (DSE stores {@code GRANT MODIFY} as the two together, read as
 * {@code MODIFY}), is also dropped with a warning: with {@code CassandraAuthorizer} configured, the rows are read
 * through its parsing, the lone grants are listed by {@code nodetool compatstatus}, the second startup pass
 * (cluster-wide, or this node's replica with {@code dse_restrictions_local_check_only}, or, when the cluster-wide read
 * fails and {@code ignore_dse_restrictions} is set, the lone grants listed at that point) logs them all in one
 * warning, and the periodic check logs those it lists first in one warning. The RLAC settings
 * DSE may keep in a table's {@code extensions} map are not matched, because the collection answers name the map (A05)
 * but not its keys: every user table with a non-empty {@code extensions} map is listed in a warning instead, with its
 * keys, so that nothing is silent.
 * <p>
 * Two passes, both from {@code CassandraDaemon.setup}:
 * <ol>
 * <li>{@link #verifyAtStartup()} reads this node's own replica after the schema is loaded and the commit log
 *     replayed, before {@code StorageService.initServer}: the startup checks run before the schema is loaded and
 *     cannot read {@code system_auth}. It catches what this node holds before the node joins the ring;</li>
 * <li>{@link #verifyAfterJoin()} reads the table at the authorizer's read consistency once the node has joined, before the client
 *     transports start: {@code system_auth} is usually replicated to fewer nodes than the cluster has, so a node
 *     that is not a replica of a restricted role's partition holds nothing locally and would otherwise coordinate
 *     for that role without the restriction. A read that fails on the request (replicas not alive yet, a timeout, a
 *     read failure: the connections to the other replicas, DSE ones included, may still be coming up) is retried, with
 *     a pause of {@value #RETRY_INTERVAL_SECONDS} seconds after each failed attempt, for up to
 *     {@code cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds} (120 by default); one that still
 *     fails then, or fails otherwise, refuses the start too (fail closed).</li>
 * </ol>
 * With {@code NONE} nothing is read.
 */
public final class Dse6AccessControlCheck
{
    private static final Logger logger = LoggerFactory.getLogger(Dse6AccessControlCheck.class);

    static final String RESTRICTED_COLUMN = "restricted";
    static final String GRANTABLES_COLUMN = "grantables";
    static final String ROWS_RESOURCE_PREFIX = "rows/";
    static final String LOCAL_SOURCE = "this node's replica";
    private static final int PAGE_SIZE = 1000;
    /** The lone DSE write grants named in a warning; compatstatus lists them all. */
    @VisibleForTesting
    static final int LONE_GRANTS_LOGGED = 20;
    private static final String LONE_GRANTS_REMEDY = "GRANT MODIFY where the role should also have the other, or accept the loss " +
                                                     "(nodetool compatstatus lists them)";

    /** The pause between two attempts of the cluster-wide read of the second startup pass. */
    @VisibleForTesting
    static final long RETRY_INTERVAL_SECONDS = 5;

    /** The source of a check that could read nothing: compatstatus shows it as unknown, never as an all-clear. */
    public static final String NOT_CHECKED = "not checked";

    /** The result of the last check (a startup pass or the periodic one), for compatstatus; null before the first one. */
    private static volatile LastCheck lastCheck;

    /** What a check found that would grant access, and how it was made; one immutable snapshot. */
    public static final class LastCheck
    {
        /** How the check was made ({@code a LOCAL_QUORUM read}, ...), or {@link #NOT_CHECKED} followed by the reason. */
        public final String source;
        /** {@code RESTRICT ...} and {@code row-level grant ...} entries. */
        public final List<String> findings;

        LastCheck(String source, List<String> findings)
        {
            this.source = source;
            this.findings = List.copyOf(findings);
        }
    }

    /** What the scan of {@code system_auth.role_permissions} found, as {@code role 'x' on <resource>: <set>} lines. */
    public static final class Findings
    {
        /** DSE {@code RESTRICT} entries: refused. */
        public final List<String> restrictions = new ArrayList<>();
        /** Row-level access control grants: refused. */
        public final List<String> rowLevelGrants = new ArrayList<>();
        /** DSE {@code AUTHORIZE FOR} delegations: dropped with a warning. */
        public final List<String> delegations = new ArrayList<>();
        /**
         * DSE {@code UPDATE} or {@code TRUNCATE} granted alone on a data resource, as {@code role 'x' on <resource>: <name>}
         * ({@link CassandraAuthorizer#readDseLoneWriteGrant}): dropped with a warning; empty with another authorizer.
         */
        public final List<String> loneWriteGrants = new ArrayList<>();
        /** Those of {@link #loneWriteGrants} this scan listed first, which the periodic check logs. */
        public final List<String> newLoneWriteGrants = new ArrayList<>();

        public boolean wouldGrantAccessIfDropped()
        {
            return !restrictions.isEmpty() || !rowLevelGrants.isEmpty();
        }
    }

    private Dse6AccessControlCheck()
    {
    }

    /**
     * The first pass: refuses the start in {@code DSE_6} mode while this node's replica of the permissions holds a
     * DSE restriction or row-level grant, unless {@code cassandra.internode_compatibility_mode.ignore_dse_restrictions}
     * is set; a no-op with {@code NONE}.
     *
     * @throws StartupException with the roles and resources found, and what to do
     */
    public static void verifyAtStartup() throws StartupException
    {
        if (!DseCompat.enabled())
            return;
        warnAboutExtensions();
        // the delegations and the lone write grants are logged by the second pass (cluster-wide, or this node's replica
        // with dse_restrictions_local_check_only, or, when the cluster-wide read fails and ignore_dse_restrictions is set, the
        // lone grants listed at that point, this pass's list): once per start
        verify(scanLocally(), LOCAL_SOURCE, false, false);
    }

    /** The read of this node's replica at startup; a failure refuses the start with the check named. */
    private static Findings scanLocally() throws StartupException
    {
        try
        {
            return scan(null);
        }
        catch (RuntimeException e)
        {
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       "internode_compatibility_mode DSE_6 refused: unable to read system_auth.role_permissions on this node (" + e +
                                       "), so the DSE access controls this software does not enforce cannot be checked", e);
        }
    }

    /**
     * The second pass, once the node has joined the ring: the same refusal on a read of the whole table at the
     * consistency level of the authorizer's own reads ({@code auth_read_consistency_level}, {@code LOCAL_QUORUM} by
     * default), which also covers the partitions this node does not replicate. A read that fails on the request (not
     * enough replicas alive, a timeout, a read failure: right after the start the connections to the other replicas,
     * DSE ones included, may not be up yet) is retried, with a pause of {@value #RETRY_INTERVAL_SECONDS} seconds after
     * each failed attempt, for up to {@code cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds};
     * every failure but the last is logged at WARN. A read that still fails then, or fails otherwise (including a read
     * aborted by the guardrails, which a retry would not change), refuses the start as well: the check fails closed.
     * {@code cassandra.internode_compatibility_mode.dse_restrictions_local_check_only} accepts the first pass alone in
     * that case, with a warning, and {@code cassandra.internode_compatibility_mode.ignore_dse_restrictions} accepts no
     * check at all; with either of them set the read is not retried, since the operator already chose what happens when
     * it fails. The restrictions found by the first pass are still refused.
     *
     * @throws StartupException also when {@code dse_restrictions_check_wait_seconds} is not a number of seconds
     */
    public static void verifyAfterJoin() throws StartupException
    {
        if (!DseCompat.enabled())
            return;
        long waitSeconds = waitSeconds();
        boolean fallbackChosen = CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY.getBoolean() ||
                                 CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getBoolean();
        long waitNanos = fallbackChosen ? 0 : SECONDS.toNanos(waitSeconds);
        verifyAfterJoin(Dse6AccessControlCheck::scan, Clock.Global::nanoTime, nanos -> Uninterruptibles.sleepUninterruptibly(nanos, NANOSECONDS),
                        waitNanos, SECONDS.toNanos(RETRY_INTERVAL_SECONDS));
    }

    /**
     * The value of {@code dse_restrictions_check_wait_seconds}, a decimal number of seconds (parsed strictly: not an octal
     * or hexadecimal literal, which the generic converter would accept); a start refused, with the property named, when
     * it is anything else. Read whether or not a fallback property makes the wait unused, so that a wrong value is never
     * silent.
     */
    private static long waitSeconds() throws StartupException
    {
        try
        {
            // surrounding spaces are tolerated; the refusal below quotes the value exactly as it was set
            return Long.parseLong(CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS.getString().trim());
        }
        catch (NumberFormatException e)
        {
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       "internode_compatibility_mode DSE_6 refused: invalid value '" +
                                       CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS.getString() + "' for " +
                                       CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS.getKey() +
                                       ": a number of seconds is expected", e);
        }
    }

    /**
     * {@link #verifyAfterJoin()} with its cluster-wide read, clock and pause given; the wait is taken as given, whatever
     * the fallback properties (the public method passes 0 when one of them is set).
     *
     * @param waitNanos how long a read failing on the request is retried, from the first attempt: an attempt that would
     *                  start after that time (the time of the failed attempt plus the pause) is not made; 0 or less makes
     *                  a single attempt
     * @param retryNanos the pause after each failed attempt
     */
    @VisibleForTesting
    static void verifyAfterJoin(Function<ConsistencyLevel, Findings> clusterScan, LongSupplier clock, LongConsumer pause,
                                long waitNanos, long retryNanos) throws StartupException
    {
        ConsistencyLevel consistency = DatabaseDescriptor.getAuthReadConsistencyLevel();
        Findings findings;
        RuntimeException failure;
        long start = clock.getAsLong();
        int attempts = 0;
        for (;;)
        {
            attempts++;
            try
            {
                findings = clusterScan.apply(consistency);
                failure = null;
                break;
            }
            catch (ReadAbortException e) // aborted by the guardrails (tombstones, size): a retry would not change it, fail closed
            {
                findings = null;
                failure = e;
                break;
            }
            catch (RequestExecutionException e) // unavailable replicas, a timeout, a read failure: the replicas may not be reachable yet
            {
                if (waitNanos <= 0 || clock.getAsLong() - start + retryNanos > waitNanos)
                {
                    findings = null;
                    failure = e;
                    break;
                }
                logger.warn("The startup check of the DSE access controls could not read {}.{} at {} (attempt {}: {}); retrying in {} s, " +
                            "for up to {} s ({}): the replicas of {} may not be reachable yet",
                            SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, consistency, attempts, message(e),
                            NANOSECONDS.toSeconds(retryNanos), NANOSECONDS.toSeconds(waitNanos),
                            CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_CHECK_WAIT_SECONDS.getKey(),
                            SchemaConstants.AUTH_KEYSPACE_NAME);
                pause.accept(retryNanos);
            }
            catch (RuntimeException e) // anything else the read throws is not retried: fail closed
            {
                findings = null;
                failure = e;
                break;
            }
        }
        if (failure != null)
        {
            RuntimeException e = failure;
            String tried = attempts == 1 ? "" : " after " + attempts + " attempts in " + NANOSECONDS.toSeconds(clock.getAsLong() - start) + " s";
            String problem = "unable to read system_auth.role_permissions at " + consistency + " (" + message(e) + ')' + tried + ", so the DSE access " +
                             "controls this software does not enforce cannot be checked across the cluster";
            if (CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY.getBoolean())
            {
                logger.warn("{}; only this node's replica was checked ({}=true)", problem,
                            CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY.getKey());
                // the local findings are still refused, with the same text as the first pass
                verify(scanLocally(), LOCAL_SOURCE + " only: the cluster-wide read failed (" + message(e) + ')', true, false);
                return;
            }
            if (CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getBoolean())
            {
                logger.warn("{}; not checked ({}=true: DSE access controls are dropped knowingly)", problem,
                            CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getKey());
                record(new Findings(), "nothing: the cluster-wide read failed and " +
                                       CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getKey() + "=true");
                // what the first pass found, which it did not log
                logLoneWriteGrants(CassandraAuthorizer.loneDseWriteGrants(), LOCAL_SOURCE + " at startup", false);
                return;
            }
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       "internode_compatibility_mode DSE_6 refused: " + problem + "; make the replicas of system_auth reachable, " +
                                       "or start with -D" + CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY.getKey() +
                                       "=true to rely on the check of this node's replica alone", e);
        }
        if (attempts > 1)
            logger.info("The startup check of the DSE access controls read {}.{} at {} on attempt {}",
                        SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, consistency, attempts);
        verify(findings, "a " + consistency + " read", true, true);
    }

    /**
     * The periodic check, from the status task of {@code DseUpgradeGuards} in {@code DSE_6} mode: a DSE node can still
     * RESTRICT or grant row-level access after this node started, and this node would not enforce it. What would grant
     * access is logged at ERROR and shown by {@code nodetool compatstatus}; the node keeps running (refusing to serve
     * would not remove the control). The cluster-wide read is tried first, this node's replica when it cannot be made.
     * The lone DSE write grants it lists first are logged in one warning. The first periodic check can overlap a slow
     * second startup pass (the periodic recheck task is scheduled before it): the scans are not serialized, which at
     * worst logs a lone grant twice, or leaves it out of compatstatus until its row is read again.
     *
     * @return what would grant access if dropped, as {@code RESTRICT [...]; row-level grants [...]}, or an empty list
     */
    public static List<String> recheck()
    {
        if (!DseCompat.enabled())
            return List.of();
        Findings findings;
        String source;
        boolean complete = false;
        ConsistencyLevel consistency = DatabaseDescriptor.getAuthReadConsistencyLevel();
        try
        {
            findings = scan(consistency);
            source = "a " + consistency + " read";
            complete = true;
        }
        catch (RuntimeException e)
        {
            // not an all-clear: what this node's replica holds, and the source says the cluster was not checked
            logger.warn("The periodic check of the DSE access controls could not read system_auth.role_permissions at {} ({}); only this " +
                        "node's replica was checked", consistency, message(e));
            source = LOCAL_SOURCE + " only: the cluster-wide read failed (" + message(e) + ')';
            try
            {
                findings = scan(null);
            }
            catch (RuntimeException local)
            {
                record(new Findings(), NOT_CHECKED + ": the cluster-wide read failed (" + message(e) + ") and so did the read of this " +
                                       "node's replica (" + message(local) + ')');
                throw local;
            }
        }
        List<String> found = record(findings, source);
        loneWriteGrantsScanned(findings, "the periodic check (" + source + ')', complete);
        // those listed already were logged, by a startup pass, an earlier periodic check or the read of their row
        List<String> newLoneGrants = findings.newLoneWriteGrants;
        if (!newLoneGrants.isEmpty())
            logger.warn("The periodic check ({}) found {} new grant(s) of UPDATE or TRUNCATE alone in {}.{}, written by DataStax Enterprise: this " +
                        "software has MODIFY only, which grants both, so they are dropped and these roles lose the access they gave: {}{}. " +
                        LONE_GRANTS_REMEDY,
                        source, newLoneGrants.size(), SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS,
                        firstLoneGrants(newLoneGrants), moreLoneGrants(newLoneGrants));
        if (!found.isEmpty() && !CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getBoolean())
            logger.error("The periodic check ({}) found DSE access controls this node does not enforce: {}; remove them on DSE, and do not " +
                         "run GRANT, REVOKE, RESTRICT or UNRESTRICT on DSE nodes during the upgrade", source, describe(findings));
        return found;
    }

    /** The message of a failure, or its string form when it has none. */
    private static String message(Throwable t)
    {
        return t.getMessage() != null ? t.getMessage() : String.valueOf(t);
    }

    /** Records what a pass found that would grant access, and how it was found, for compatstatus. */
    private static List<String> record(Findings findings, String source)
    {
        List<String> found = new ArrayList<>(findings.restrictions.size() + findings.rowLevelGrants.size());
        for (String restriction : findings.restrictions)
            found.add("RESTRICT " + restriction);
        for (String grant : findings.rowLevelGrants)
            found.add("row-level grant " + grant);
        LastCheck check = new LastCheck(source, found);
        lastCheck = check;
        return check.findings;
    }

    /** The result of the last check, one snapshot; null before the first check. */
    public static LastCheck lastCheck()
    {
        return lastCheck;
    }

    @VisibleForTesting
    public static void resetLastCheck()
    {
        lastCheck = null;
    }

    private static void logDelegations(Findings findings)
    {
        for (String delegation : findings.delegations)
            logger.warn("DSE AUTHORIZE FOR delegation in system_auth.role_permissions is not enforced by this software and is dropped " +
                        "(the delegate can no longer grant; re-grant AUTHORIZE where needed): {}", delegation);
    }

    /**
     * The lone DSE write grants a scan read, for compatstatus ({@link CassandraAuthorizer#dseLoneWriteGrantsScanned});
     * nothing with another authorizer, whose scans read none.
     */
    private static void loneWriteGrantsScanned(Findings findings, String how, boolean complete)
    {
        if (DatabaseDescriptor.getAuthorizer() instanceof CassandraAuthorizer)
            CassandraAuthorizer.dseLoneWriteGrantsScanned(how + ", then the rows read since", findings.loneWriteGrants, complete);
    }

    /**
     * Logs the lone DSE write grants a startup pass found in one warning, naming how they were found; nothing with
     * another authorizer, which does not drop them. That there are none is said at INFO after a complete read only:
     * a read of this node's replica does not see the rows of the other replicas.
     */
    private static void logLoneWriteGrants(List<String> lone, String source, boolean complete)
    {
        if (!(DatabaseDescriptor.getAuthorizer() instanceof CassandraAuthorizer))
            return;
        if (!lone.isEmpty())
            logger.warn("Found {} grant(s) of UPDATE or TRUNCATE alone in {}.{} ({}), written by DataStax Enterprise: this software has " +
                        "MODIFY only, which grants both, so they are dropped and these roles lose the access they gave: {}{}. " + LONE_GRANTS_REMEDY,
                        lone.size(), SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, source,
                        firstLoneGrants(lone), moreLoneGrants(lone));
        else if (complete)
            logger.info("No grant of UPDATE or TRUNCATE alone found in {}.{} ({})", SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, source);
    }

    // the lone grants named in a warning, then how many more there are
    private static List<String> firstLoneGrants(List<String> lone)
    {
        return lone.size() <= LONE_GRANTS_LOGGED ? lone : lone.subList(0, LONE_GRANTS_LOGGED);
    }

    private static String moreLoneGrants(List<String> lone)
    {
        return lone.size() <= LONE_GRANTS_LOGGED ? "" : " and " + (lone.size() - LONE_GRANTS_LOGGED) + " more";
    }

    /**
     * Records and refuses what a startup pass found.
     *
     * @param logDropped whether the delegations and the lone write grants, which are dropped with a warning, are logged
     * @param complete whether the pass read the whole table at the authorizer's consistency level
     */
    private static void verify(Findings findings, String source, boolean logDropped, boolean complete) throws StartupException
    {
        record(findings, source);
        loneWriteGrantsScanned(findings, "the startup check (" + source + ')', complete);
        if (logDropped)
        {
            logDelegations(findings);
            logLoneWriteGrants(findings.loneWriteGrants, source, complete);
        }
        if (!findings.wouldGrantAccessIfDropped())
            return;
        String what = describe(findings);
        if (CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getBoolean())
        {
            logger.warn("DSE access controls that this software does not enforce are ignored ({}=true) and access opens up accordingly ({}): {}",
                        CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getKey(), source, what);
            return;
        }
        throw new StartupException(StartupException.ERR_WRONG_CONFIG, refusalMessage(what, source));
    }

    static String refusalMessage(String what, String source)
    {
        return "internode_compatibility_mode DSE_6 refused: DSE access controls that this software does not enforce would grant " +
               "access if ignored (found by " + source + "): " + what + ". " +
               (source.startsWith(LOCAL_SOURCE) ? "The replica may also hold partitions this node no longer owns: if the list is stale, run " +
                                              "nodetool cleanup system_auth on DSE. " : "") +
               "Roll this node back to DSE (the rollback procedure of the runbook), " +
               "remove them there (UNRESTRICT the roles, REVOKE the row-level grants) and upgrade it again; or start with -D" +
               CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS.getKey() + "=true to drop them knowingly";
    }

    private static String describe(Findings findings)
    {
        StringBuilder what = new StringBuilder();
        if (!findings.restrictions.isEmpty())
            what.append("RESTRICT ").append(findings.restrictions);
        if (!findings.rowLevelGrants.isEmpty())
            what.append(what.length() > 0 ? "; " : "").append("row-level grants ").append(findings.rowLevelGrants);
        return what.toString();
    }

    /**
     * Scans {@code system_auth.role_permissions}; an absent table (a node that never ran auth) yields no findings.
     *
     * @param consistency null for a read of this node's replica, otherwise the consistency level of a cluster-wide read
     */
    @VisibleForTesting
    public static Findings scan(ConsistencyLevel consistency)
    {
        Findings findings = new Findings();
        TableMetadata table = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        if (table == null)
            return findings;
        boolean hasRestricted = hasColumn(table, RESTRICTED_COLUMN);
        boolean hasGrantables = hasColumn(table, GRANTABLES_COLUMN);
        String query = "SELECT role, resource, permissions" + (hasRestricted ? ", " + RESTRICTED_COLUMN : "") + (hasGrantables ? ", " + GRANTABLES_COLUMN : "") +
                       " FROM " + SchemaConstants.AUTH_KEYSPACE_NAME + '.' + AuthKeyspace.ROLE_PERMISSIONS;
        // the local read is paged; the cluster-wide one is not (the permissions table is small, and a read that times out is
        // retried for up to dse_restrictions_check_wait_seconds, then fails the check closed, with the local-only property
        // as the way out)
        UntypedResultSet rows = consistency == null ? QueryProcessor.executeInternalWithPaging(query, PageSize.inRows(PAGE_SIZE))
                                                    : QueryProcessor.process(query, consistency);
        readRows(rows, findings, hasRestricted, hasGrantables, DatabaseDescriptor.getAuthorizer() instanceof CassandraAuthorizer);
        findings.restrictions.sort(null);
        findings.rowLevelGrants.sort(null);
        findings.delegations.sort(null);
        findings.loneWriteGrants.sort(null);
        findings.newLoneWriteGrants.sort(null);
        return findings;
    }

    /**
     * Reads the rows of a scan into its findings. A read that fails part-way (the next page of this node's replica)
     * logs nothing: the lone grants it listed first are forgotten, so that the next read lists and logs them.
     */
    @VisibleForTesting
    static void readRows(Iterable<UntypedResultSet.Row> rows, Findings findings, boolean hasRestricted, boolean hasGrantables, boolean loneWriteGrants)
    {
        try
        {
            for (UntypedResultSet.Row row : rows)
                readRow(row, findings, hasRestricted, hasGrantables, loneWriteGrants);
        }
        catch (RuntimeException | Error e)
        {
            try
            {
                CassandraAuthorizer.forgetDseLoneWriteGrants(findings.newLoneWriteGrants);
            }
            catch (Throwable forgetting)
            {
                e.addSuppressed(forgetting);
            }
            throw e;
        }
    }

    private static void readRow(UntypedResultSet.Row row, Findings findings, boolean hasRestricted, boolean hasGrantables, boolean loneWriteGrants)
    {
        String role = row.getString("role");
        String resource = row.getString("resource");
        if (loneWriteGrants)
        {
            // a row left with no permissions is read too, so that a lone grant a DSE node revoked is forgotten
            Set<String> permissions = row.has("permissions") ? row.getSet("permissions", UTF8Type.instance) : Set.of();
            String lone = CassandraAuthorizer.readDseLoneWriteGrant(role, resource, permissions, findings.newLoneWriteGrants);
            if (lone != null)
                findings.loneWriteGrants.add(lone);
        }
        if (hasRestricted && row.has(RESTRICTED_COLUMN) && !row.getSet(RESTRICTED_COLUMN, UTF8Type.instance).isEmpty())
            findings.restrictions.add(entry(role, resource, row.getSet(RESTRICTED_COLUMN, UTF8Type.instance)));
        if (resource.startsWith(ROWS_RESOURCE_PREFIX))
            findings.rowLevelGrants.add(entry(role, resource, row.has("permissions") ? row.getSet("permissions", UTF8Type.instance) : Set.of()));
        if (hasGrantables && row.has(GRANTABLES_COLUMN) && !row.getSet(GRANTABLES_COLUMN, UTF8Type.instance).isEmpty())
            findings.delegations.add(entry(role, resource, row.getSet(GRANTABLES_COLUMN, UTF8Type.instance)));
    }

    /** The user tables whose {@code extensions} map is not empty, as {@code ks.table: [keys]}, sorted. */
    @VisibleForTesting
    public static List<String> tablesWithExtensions()
    {
        List<String> tables = new ArrayList<>();
        for (String keyspaceName : Schema.instance.getUserKeyspaces())
        {
            KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(keyspaceName);
            if (keyspace == null)
                continue;
            for (TableMetadata table : keyspace.tables)
                if (!table.params.extensions.isEmpty())
                    tables.add(table.keyspace + '.' + table.name + ": " + new TreeSet<>(table.params.extensions.keySet()));
        }
        tables.sort(null);
        return tables;
    }

    private static void warnAboutExtensions()
    {
        List<String> tables = tablesWithExtensions();
        if (!tables.isEmpty())
            logger.warn("Tables with schema extensions this software does not interpret (DSE keeps row-level access control, search and " +
                        "graph settings there; the keys are not enforced here): {}", tables);
    }

    private static boolean hasColumn(TableMetadata table, String name)
    {
        return table.getColumn(new ColumnIdentifier(name, true)) != null;
    }

    private static String entry(String role, String resource, Set<String> permissions)
    {
        return "role '" + role + "' on " + resource + ": " + new TreeSet<>(permissions);
    }
}
