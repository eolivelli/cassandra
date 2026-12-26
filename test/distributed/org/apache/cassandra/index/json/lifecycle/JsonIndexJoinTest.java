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

package org.apache.cassandra.index.json.lifecycle;

import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.streaming.StreamState;
import org.apache.cassandra.utils.concurrent.Future;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The indexes of a node that joins start before it streams its data, and do not wait for the end of the join.
 */
public class JsonIndexJoinTest extends TestBaseImpl
{
    @Test
    public void testIndexesStartBeforeTheNodeJoins() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(2, 1))
                                           .withNodeIdTopology(singleDcNetworkTopology(2, "dc0", "rack0"))
                                           .withInstanceInitializer(Join::install)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".docs (k int PRIMARY KEY, doc text)");
            cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + KEYSPACE + ".docs (doc) USING 'JsonIndex'");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".others (k int PRIMARY KEY, v text)");
            cluster.schemaChange("CREATE CUSTOM INDEX others_index ON " + KEYSPACE + ".others (v) " +
                                 "USING 'StorageAttachedIndex'");

            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("auto_bootstrap", true);
            IInvokableInstance joined = cluster.bootstrap(config);
            joined.startup(cluster);
            assertThat(joined.callOnInstance(() -> Join.indexesStarted)).isTrue();
        }
    }

    /** Holds the join of the second node before its bootstrap, until its indexes start or a minute has passed. */
    public static class Join
    {
        static volatile boolean indexesStarted;

        static void install(ClassLoader loader, Integer node)
        {
            if (node == 2)
                new ByteBuddy().rebase(BootStrapper.class)
                               .method(named("bootstrap"))
                               .intercept(MethodDelegation.to(Join.class))
                               .make()
                               .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static Future<StreamState> bootstrap(@SuperCall Callable<Future<StreamState>> bootstrap) throws Exception
        {
            long deadline = nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (!(indexesStarted = haveIndexesStarted()) && nanoTime() < deadline)
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            return bootstrap.call();
        }

        private static boolean haveIndexesStarted()
        {
            Keyspace keyspace = Keyspace.open(KEYSPACE);
            SecondaryIndexManager docs = keyspace.getColumnFamilyStore("docs").indexManager;
            SecondaryIndexManager others = keyspace.getColumnFamilyStore("others").indexManager;
            return ((JsonIndex) docs.getIndexByName("docs_index")).lifecycle().shards() != null
                   && others.isIndexQueryable(others.getIndexByName("others_index"));
        }
    }
}
