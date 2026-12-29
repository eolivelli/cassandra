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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.schema.TableMetadata;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a query is about to be listed",
                           targetClass = "org.apache.cassandra.index.json.read.RunningQueries",
                           targetMethod = "register",
                           targetLocation = "AT INVOKE java.util.Set.add" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    RunningQueriesTest.LIST_QUERY + "\")"),
                   @BMRule(name = "a refusal is about to be in force",
                           targetClass = "org.apache.cassandra.index.json.read.RunningQueries",
                           targetMethod = "refuse",
                           targetLocation = "AT INVOKE java.util.Map.put" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    RunningQueriesTest.REFUSE_TABLE + "\")") })
public class RunningQueriesTest
{
    static final String LIST_QUERY = "a query is about to be listed";
    static final String REFUSE_TABLE = "a refusal is about to be in force";

    @Rule
    public FaultRule faults = new FaultRule();

    private static TableMetadata first;
    private static TableMetadata second;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        first = TableMetadata.builder("ks", "first").addPartitionKeyColumn("k", Int32Type.instance).build();
        second = TableMetadata.builder("ks", "second").addPartitionKeyColumn("k", Int32Type.instance).build();
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void testCut()
    {
        assertThat(RunningQueries.cut(utf8("abcd"), 3)).isEqualTo("abc");
        assertThat(RunningQueries.cut(utf8("abcd"), 4)).isEqualTo("abcd");
        assertThat(RunningQueries.cut(utf8("abcd"), 5)).isEqualTo("abcd");
        assertThat(RunningQueries.cut(utf8("abcd"), 0)).isEmpty();
        // é takes 2 bytes, the emoji 4: a character is never split
        assertThat(RunningQueries.cut(utf8("aé"), 2)).isEqualTo("a");
        assertThat(RunningQueries.cut(utf8("aé"), 3)).isEqualTo("aé");
        String emoji = new String(Character.toChars(0x1F600));
        for (int bytes = 1; bytes <= 4; bytes++)
            assertThat(RunningQueries.cut(utf8("a" + emoji + "b"), bytes)).isEqualTo("a");
        assertThat(RunningQueries.cut(utf8("a" + emoji + "b"), 5)).isEqualTo("a" + emoji);
        // the position of the text does not move
        ByteBuffer text = utf8("xabc");
        text.position(1);
        assertThat(RunningQueries.cut(text, 2)).isEqualTo("ab");
        assertThat(text.position()).isEqualTo(1);
    }

    @Test
    public void testRegisterEndAndClose()
    {
        AtomicLong now = new AtomicLong(100);
        RunningQueries queries = new RunningQueries(now::get, () -> 4);
        RunningQueries.Query a = queries.register(first, "filter", utf8("{\"filter\": {}}"));
        RunningQueries.Query b = queries.register(second, "filter", utf8("{}"));
        assertThat(queries.running()).containsExactlyInAnyOrder(a, b);
        assertThat(a.expression()).isEqualTo("{\"fi");
        assertThat(b.expression()).isEqualTo("{}");
        assertThat(a.id()).isNotEqualTo(b.id());
        assertThat(a.kind()).isEqualTo("filter");
        assertThat(a.table()).isSameAs(first);
        assertThat(a.phase()).isEqualTo(RunningQueries.Phase.SEARCHING);
        now.set(150);
        assertThat(a.ageNanos()).isEqualTo(50);
        a.visited();
        a.visited();
        a.phase(RunningQueries.Phase.READING);
        assertThat(a.documentsVisited()).isEqualTo(2);
        assertThat(a.phase()).isEqualTo(RunningQueries.Phase.READING);

        // only the queries of the table, and only those that run
        assertThat(queries.end(first.id, "disabled")).isEqualTo(1);
        assertThat(a.endedBecause()).isEqualTo("disabled");
        assertThat(b.endedBecause()).isNull();
        a.close();
        assertThat(queries.running()).containsExactly(b);
        RunningQueries.Query later = queries.register(first, "filter", utf8("{}"));
        assertThat(later.endedBecause()).isNull();
        assertThat(queries.end(first.id, "again")).isEqualTo(1);
        later.close();
        b.close();
        assertThat(queries.running()).isEmpty();
        assertThat(queries.end(first.id, "none")).isZero();
    }

    /** A refusal that comes while a query registers finds it, or the query finds the refusal. */
    @Test
    public void testRefusalWhileAQueryRegisters() throws Exception
    {
        RunningQueries queries = new RunningQueries(() -> 0, () -> 4);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            Future<RunningQueries.Query> registered;
            try (Fault list = FaultPoints.stop(LIST_QUERY))
            {
                registered = thread.submit(() -> queries.register(first, "filter", utf8("{}")));
                list.awaitHit();
                queries.refuse(first.id, "disabled");
            }
            // the tables of this test are not in the schema
            assertThatThrownBy(() -> registered.get(1, TimeUnit.MINUTES))
            .hasCauseInstanceOf(TableNotFoundException.class);
            assertThat(queries.running()).isEmpty();
            queries.accept(first.id);

            Future<?> refused;
            RunningQueries.Query query;
            try (Fault refuse = FaultPoints.stop(REFUSE_TABLE))
            {
                refused = thread.submit(() -> queries.refuse(first.id, "disabled"));
                refuse.awaitHit();
                query = queries.register(first, "filter", utf8("{}"));
            }
            refused.get(1, TimeUnit.MINUTES);
            assertThat(query.endedBecause()).isEqualTo("disabled");
            query.close();
        }
        finally
        {
            thread.shutdown();
        }
    }

    @Test
    public void testRefusedTable()
    {
        RunningQueries queries = new RunningQueries(() -> 0, () -> 4);
        RunningQueries.Query a = queries.register(first, "filter", utf8("{}"));
        RunningQueries.Query b = queries.register(second, "filter", utf8("{}"));
        queries.refuse(first.id, "disabled");
        assertThat(a.endedBecause()).isEqualTo("disabled");
        assertThat(b.endedBecause()).isNull();
        // the tables of this test are not in the schema
        assertThatThrownBy(() -> queries.register(first, "filter", utf8("{}")))
        .isInstanceOf(TableNotFoundException.class);
        assertThat(queries.running()).containsExactlyInAnyOrder(a, b);
        queries.register(second, "filter", utf8("{}")).close();
        a.close();

        queries.accept(first.id);
        a = queries.register(first, "filter", utf8("{}"));
        assertThat(a.endedBecause()).isNull();
        a.close();
        b.close();
    }
}
