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


package org.apache.cassandra.index;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.InitialIndexStatusTest.Published;
import org.apache.cassandra.index.ReportedIndexStatusTest.ReportingIndex;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.gms.EndpointStateIndexStatusTest.parseAsHcd12;
import static org.apache.cassandra.index.InitialIndexStatusTest.key;
import static org.apache.cassandra.index.InitialIndexStatusTest.messages;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the statuses that a node gossips when all those of its indexes are too long.
 */
public class IndexStatusSizeTest extends CQLTester
{
    private static final String KS = "sizes";
    private static final int MANY = 1000;

    // each test logs as if it started hours after the previous one
    private static long clock = System.nanoTime();

    private final IndexStatusManager statuses = IndexStatusManager.instance;
    private final Logger logger = (Logger) LoggerFactory.getLogger(IndexStatusManager.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @Before
    public void captureLogs()
    {
        clock += TimeUnit.HOURS.toNanos(2);
        NoSpamLogger.unsafeSetClock(() -> clock);
        appender.start();
        logger.addAppender(appender);
    }

    @After
    public void removeStatuses()
    {
        logger.detachAppender(appender);
        for (String index : localNames())
            statuses.propagateLocalIndexStatus(KS, index, Index.Status.DROPPED);
        statuses.cancelSizeCheck();
        if (currentTable() != null)
            dropTable("DROP TABLE %s");
    }

    @Test
    public void builtIndexesThatReportTheirStatusAreLeftOutInTheOrderOfTheirNames() throws Exception
    {
        createReportingIndex();
        statuses.propagateLocalIndexStatus(KS, "aa_other", Index.Status.BUILD_SUCCEEDED);
        statuses.propagateReportedIndexStatus(KS, "aa_building", Index.Status.FULL_REBUILD_STARTED);
        statuses.propagateReportedIndexStatus(KS, "aa_failed", Index.Status.BUILD_FAILED);
        List<String> built = names(MANY);
        report(built, Index.Status.BUILD_SUCCEEDED);

        String first = statuses.initialLocalIndexStatus().value;
        assertLeftOut(first);
        assertThat(messages(appender, Level.WARN)).singleElement().asString()
                                                  .contains("without " + statuses.getOmittedStatuses()
                                                            + " built indexes");
        assertThat(statuses.initialLocalIndexStatus().value).isEqualTo(first);
        // at most one message an hour
        assertThat(appender.list).hasSize(1);

        // a restart, with the indexes reporting in another order
        for (String index : built)
            statuses.propagateLocalIndexStatus(KS, index, Index.Status.DROPPED);
        assertThat(statuses.initialLocalIndexStatus().value).contains("aa_other").doesNotContain(built.get(MANY - 1));
        assertThat(statuses.getOmittedStatuses()).isZero();
        Collections.reverse(built);
        report(built, Index.Status.BUILD_SUCCEEDED);
        assertThat(parseAsHcd12(statuses.initialLocalIndexStatus().value)).isEqualTo(parseAsHcd12(first));

        try (Published published = new Published())
        {
            statuses.publishLocalIndexStatus();
            published.await(1);
            assertLeftOut(currentValue());
            statuses.publishLocalIndexStatus();
            published.await(2);
            assertThat(published.values.get(1)).isEqualTo(published.values.get(0));
            // checked again, but the same value is not sent again
            assertThat(sizeCheck()).isNotNull();
            statuses.checkStatusSize();
            assertThat(sizeCheck()).isNotNull();
            assertThat(appender.list).hasSize(1);

            // the statuses fit again
            for (String index : built.subList(0, MANY - 1))
                statuses.propagateLocalIndexStatus(KS, index, Index.Status.DROPPED);
            published.await(MANY + 1);
            assertThat(published.values).hasSize(MANY + 1);
            assertThat(sizeCheck()).isNull();
            assertThat(published.last()).isEqualTo(localStatuses());
            assertThat(statuses.getOmittedStatuses()).isZero();
        }
    }

    private Map<String, Index.Status> localStatuses()
    {
        return statuses.peerIndexStatus.get(FBUtilities.getBroadcastAddressAndPort());
    }

    /**
     * For a minute after the start the value is in the legacy format, which is too long here. The indexes report
     * meanwhile, and no status changes after it.
     */
    @Test
    public void publishedOnceTheCompactFormatIsUsed()
    {
        createReportingIndex();
        for (int i = 0; i < 800; i++)
            statuses.propagateLocalIndexStatus(KS, String.format("other_%015d", i), Index.Status.BUILD_SUCCEEDED);
        Gossiper.instance.clusterVersionProvider.reset();
        assertThat(statuses.initialLocalIndexStatus()).isNull();
        assertThat(statuses.isStatusSent()).isFalse();
        assertThat(sizeCheck()).isNull();

        try (Published published = new Published())
        {
            statuses.publishLocalIndexStatus();
            Future<?> check = sizeCheck();
            assertThat(statuses.sizeCheck().getDelay(TimeUnit.SECONDS)).isBetween(1L, 60L);
            // one check, whatever the number of changes
            statuses.propagateReportedIndexStatus(KS, "reported", Index.Status.BUILD_SUCCEEDED);
            assertThat(sizeCheck()).isSameAs(check);
            statuses.checkStatusSize();
            assertThat(statuses.isStatusSent()).isFalse();
            assertThat(check.isCancelled()).isTrue();
            assertThat(sizeCheck()).isNotNull();

            // the minimum version of the cluster is known
            long stable = CassandraRelevantProperties.CLUSTER_VERSION_PROVIDER_MIN_STABLE_DURATION.getLong();
            Gossiper.instance.setNotUpgradingSinceMillisUnsafe(System.currentTimeMillis() - stable - 1);
            statuses.checkStatusSize();
            published.awaitLast(KS + ".reported", Index.Status.BUILD_SUCCEEDED);
            assertThat(statuses.isStatusSent()).isTrue();
            assertThat(published.last()).isEqualTo(localStatuses());

            // nothing more to send
            assertThat(sizeCheck()).isNull();
        }
    }

    @Test
    public void noCheckWithoutGossipOrWithoutAnIndexThatReportsItsStatus()
    {
        createReportingIndex();
        report(names(MANY), Index.Status.BUILD_SUCCEEDED);
        assertThat(sizeCheck()).isNull();
        try (Published published = new Published())
        {
            statuses.publishLocalIndexStatus();
            Future<?> check = sizeCheck();
            assertThat(check).isNotNull();
            statuses.cancelSizeCheck();
            assertThat(check.isCancelled()).isTrue();
            assertThat(sizeCheck()).isNull();
        }
        // a check that was already running when gossip stopped
        statuses.checkStatusSize();
        assertThat(sizeCheck()).isNull();

        try (Published published = new Published())
        {
            statuses.publishLocalIndexStatus();
            assertThat(sizeCheck()).isNotNull();
            dropTable("DROP TABLE %s");
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
            // an index that reported its status after the search for one
            statuses.checkStatusSize();
            assertThat(sizeCheck()).isNotNull();

            // the last one is dropped
            for (String index : localNames())
                statuses.propagateLocalIndexStatus(KS, index, Index.Status.DROPPED);
            assertThat(sizeCheck()).isNull();
            statuses.checkStatusSize();
            assertThat(sizeCheck()).isNull();
        }
    }

    @Test
    public void checkedAgainAfterAFailure()
    {
        createReportingIndex(InitialIndexStatusTest.FailingIndex.class);
        report(names(MANY), Index.Status.BUILD_SUCCEEDED);
        try (Published published = new Published())
        {
            statuses.publishLocalIndexStatus();
            Future<?> check = sizeCheck();
            InitialIndexStatusTest.FailingIndex.fail = true;
            statuses.checkStatusSize();
            assertThat(sizeCheck()).isNotNull().isNotSameAs(check);
        }
        finally
        {
            InitialIndexStatusTest.FailingIndex.fail = false;
        }
    }

    @Test
    public void completeAfterTheLastIndexIsDroppedWithoutGossip()
    {
        createReportingIndex();
        report(names(MANY), Index.Status.BUILD_FAILED);
        assertThat(statuses.initialLocalIndexStatus()).isNull();
        assertThat(statuses.isStatusSent()).isFalse();
        for (String index : localNames())
            statuses.propagateLocalIndexStatus(KS, index, Index.Status.DROPPED);
        report(names(MANY), Index.Status.BUILD_SUCCEEDED);
        assertThat(statuses.initialLocalIndexStatus()).isNotNull();
        assertThat(statuses.getOmittedStatuses()).isPositive();

        dropTable("DROP TABLE %s");
        for (String index : localNames())
            statuses.propagateLocalIndexStatus(KS, index, Index.Status.DROPPED);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        statuses.publishLocalIndexStatus();
        assertThat(statuses.getOmittedStatuses()).isZero();
        assertThat(statuses.isStatusSent()).isTrue();
    }

    private Future<?> sizeCheck()
    {
        return statuses.sizeCheck();
    }

    @Test
    public void previousValueIsKeptWhenTheOthersAreTooLong()
    {
        createReportingIndex();
        try (Published published = new Published())
        {
            statuses.propagateReportedIndexStatus(KS, "built", Index.Status.BUILD_SUCCEEDED);
            published.await(1);
        }
        List<String> failed = names(MANY);
        report(failed, Index.Status.BUILD_FAILED);
        assertThat(statuses.initialLocalIndexStatus()).isNull();
        assertThat(messages(appender, Level.ERROR)).singleElement().asString().contains("is not sent");

        try (Published published = new Published())
        {
            String previous = currentValue();
            assertThat(previous).contains("built");
            statuses.publishLocalIndexStatus();
            assertThat(appender.list).hasSize(1);

            // publications run in order: the first one is of the first change that makes the statuses fit
            for (String index : failed)
                statuses.propagateLocalIndexStatus(KS, index, Index.Status.DROPPED);
            published.awaitLast(KS + ".built", Index.Status.BUILD_SUCCEEDED);
            String first = IndexStatusFormat.toLegacySerializedFormat(published.values.get(0));
            assertThat(IndexStatusFormat.fitsInGossip(first)).isTrue();
            assertThat(published.values.get(0))
                .containsEntry(KS + '.' + failed.get(MANY - 1), Index.Status.BUILD_FAILED)
                .doesNotContainKey(KS + '.' + failed.get(0));
            assertThat(Gossiper.instance.isEnabled()).isTrue();
        }
    }

    @Test
    public void nothingChangesWithoutAnIndexThatReportsItsStatus()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        for (String index : names(MANY))
            statuses.propagateLocalIndexStatus(KS, index, Index.Status.BUILD_SUCCEEDED);

        try (Published published = new Published())
        {
            statuses.propagateLocalIndexStatus(KS, "last", Index.Status.BUILD_SUCCEEDED);
            published.awaitLast(KS + ".last", Index.Status.BUILD_SUCCEEDED);
            assertThat(published.values).hasSize(1);
            assertThat(published.last()).isEqualTo(localStatuses());
            assertThat(IndexStatusFormat.fitsInGossip(currentValue())).isFalse();
            assertThat(sizeCheck()).isNull();
            statuses.checkStatusSize();
            assertThat(sizeCheck()).isNull();
        }
        assertThat(statuses.getOmittedStatuses()).isZero();
        assertThat(appender.list).isEmpty();
    }

    @Test
    public void replicaThatLeavesTheIndexOutIsReadLast() throws Exception
    {
        Index index = createReportingIndex();
        manager().reportIndexBuilt(index);
        VersionedValue complete = statuses.initialLocalIndexStatus();
        assertThat(parseAsHcd12(complete.value)).containsEntry(key(index), Index.Status.BUILD_SUCCEEDED);
        // the names of CQLTester sort before these ones
        report(names(MANY), Index.Status.BUILD_SUCCEEDED);
        VersionedValue partial = statuses.initialLocalIndexStatus();
        assertThat(parseAsHcd12(partial.value)).doesNotContainKey(key(index));

        Replica first = ReplicaUtils.full(InetAddressAndPort.getByName("127.0.0.2"));
        Replica second = ReplicaUtils.full(InetAddressAndPort.getByName("127.0.0.3"));
        EndpointsForRange replicas = EndpointsForRange.of(first, second);
        Index.QueryPlan plan = Mockito.mock(Index.QueryPlan.class);
        Mockito.when(plan.getIndexes()).thenReturn(Set.of(index));
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        try
        {
            statuses.receivePeerIndexStatus(first.endpoint(), partial);
            statuses.receivePeerIndexStatus(second.endpoint(), complete);
            assertThat(statuses.filterForQuery(replicas, keyspace, plan, ConsistencyLevel.ONE))
                .containsExactly(second, first);

            statuses.receivePeerIndexStatus(second.endpoint(), partial);
            assertThat(statuses.filterForQuery(replicas, keyspace, plan, ConsistencyLevel.ONE))
                .containsExactly(first, second);
        }
        finally
        {
            statuses.peerIndexStatus.remove(first.endpoint());
            statuses.peerIndexStatus.remove(second.endpoint());
        }
    }

    @Test
    public void sizeOfTheStatusesOfTheSchema()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        int before = IndexStatusManager.maxStatusBytes();
        int with = IndexStatusManager.maxStatusBytes(KEYSPACE, "sized");
        assertThat(with - before).isEqualTo((",\"" + KEYSPACE + ".sized\":\"FULL_REBUILD_STARTED\"").length());
        createIndex("CREATE INDEX sized ON %s(v)");
        assertThat(IndexStatusManager.maxStatusBytes()).isEqualTo(with);
        assertThat(IndexStatusManager.maxStatusBytes(KEYSPACE, "sized")).isEqualTo(with);

        // the indexes of the system keyspaces are gossiped too
        assertThat(before).isGreaterThan("{\"system.PaxosUncommittedIndex\":\"\"}".length());
        for (Index.Status status : Index.Status.values())
            assertThat(status.name().length()).isLessThanOrEqualTo("FULL_REBUILD_STARTED".length());
    }

    /**
     * Checks that the value has all the statuses but those of the first built indexes that report theirs, and that one
     * more would not fit.
     */
    private void assertLeftOut(String value)
    {
        assertThat(IndexStatusFormat.fitsInGossip(value)).isTrue();
        Map<String, Index.Status> sent = IndexStatusFormat.fromSerializedFormat(value);
        Map<String, Index.Status> local = statuses.peerIndexStatus.get(FBUtilities.getBroadcastAddressAndPort());
        assertThat(local).containsAllEntriesOf(sent);

        TreeSet<String> leftOut = new TreeSet<>(local.keySet());
        leftOut.removeAll(sent.keySet());
        List<String> expected = new ArrayList<>();
        for (String index : names(MANY).subList(0, leftOut.size()))
            expected.add(KS + '.' + index);
        assertThat(leftOut).isNotEmpty().containsExactlyElementsOf(expected);
        assertThat(statuses.getOmittedStatuses()).isEqualTo(leftOut.size());

        Map<String, Index.Status> oneMore = new HashMap<>(sent);
        oneMore.put(leftOut.last(), Index.Status.BUILD_SUCCEEDED);
        String longer = value.contains("BUILD_SUCCEEDED") ? IndexStatusFormat.toLegacySerializedFormat(oneMore)
                                                          : IndexStatusFormat.toSerializedFormat(oneMore);
        assertThat(TypeSizes.encodedUTF8Length(longer)).isGreaterThan(32767);
    }

    private static List<String> names(int count)
    {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < count; i++)
            names.add(String.format("index_%0100d", i));
        return names;
    }

    private void report(List<String> indexes, Index.Status status)
    {
        for (String index : indexes)
            statuses.propagateReportedIndexStatus(KS, index, status);
    }

    private List<String> localNames()
    {
        List<String> names = new ArrayList<>();
        for (String name : statuses.peerIndexStatus.get(FBUtilities.getBroadcastAddressAndPort()).keySet())
        {
            if (name.startsWith(KS + '.'))
                names.add(name.substring(KS.length() + 1));
        }
        return names;
    }

    private static String currentValue()
    {
        return Gossiper.instance.getEndpointStateForEndpoint(FBUtilities.getBroadcastAddressAndPort())
                                .getApplicationState(ApplicationState.INDEX_STATUS).value;
    }

    private Index createReportingIndex()
    {
        return createReportingIndex(ReportingIndex.class);
    }

    private Index createReportingIndex(Class<? extends Index> indexClass)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        return manager().getIndexByName(createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'",
                                                                       indexClass.getName())));
    }

    private SecondaryIndexManager manager()
    {
        return getCurrentColumnFamilyStore().indexManager;
    }
}
