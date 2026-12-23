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

package org.apache.cassandra.index.json.fault;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.Description;
import org.junit.runner.RunWith;
import org.junit.runners.model.Statement;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "before the step",
                           targetClass = "FaultPointsTest$Target",
                           targetMethod = "step",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"before step\")"),
                   @BMRule(name = "after the step",
                           targetClass = "FaultPointsTest$Target",
                           targetMethod = "step",
                           targetLocation = FaultPointRule.AT_EXIT,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"after step\")") })
public class FaultPointsTest
{
    private static class Target
    {
        volatile int steps;

        void step()
        {
            steps++;
        }
    }

    @Rule
    public FaultRule rule = new FaultRule();

    private final Target target = new Target();

    @Test
    public void testStop() throws Exception
    {
        CompletableFuture<Void> thread;
        try (Fault before = FaultPoints.stop("before step"); Fault after = FaultPoints.stop("after step"))
        {
            thread = CompletableFuture.runAsync(target::step);
            before.awaitHit();
            assertThat(target.steps).isEqualTo(0);
            assertThat(after.hits()).isEqualTo(0);
            before.close();
            after.awaitHit();
            assertThat(target.steps).isEqualTo(1);
            assertThat(thread).isNotDone();
        }
        thread.get(1, TimeUnit.MINUTES);
    }

    @Test
    public void testFail()
    {
        try (Fault fault = FaultPoints.fail("before step", () -> new IllegalStateException("unchecked")))
        {
            assertThatThrownBy(target::step).isInstanceOf(IllegalStateException.class).hasMessage("unchecked");
            assertThat(fault.hits()).isEqualTo(1);
        }
        try (Fault fault = FaultPoints.fail("before step", () -> new IOException("checked")))
        {
            assertThatThrownBy(target::step).isInstanceOf(IOException.class).hasMessage("checked");
            assertThat(fault.hits()).isEqualTo(1);
        }
        assertThat(target.steps).isEqualTo(0);
        target.step();
        assertThat(target.steps).isEqualTo(1);
    }

    @Test
    public void testDelay()
    {
        try (Fault fault = FaultPoints.delay("before step", 50))
        {
            long start = System.nanoTime();
            target.step();
            assertThat(System.nanoTime() - start).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(50));
            assertThat(fault.hits()).isEqualTo(1);
        }
        assertThat(target.steps).isEqualTo(1);
    }

    @Test
    public void testPointIsArmedOnce()
    {
        try (Fault fault = FaultPoints.stop("a point").mayBeMissed())
        {
            assertThatThrownBy(() -> FaultPoints.stop("a point")).isInstanceOf(IllegalStateException.class)
                                                                .hasMessageContaining(fault.toString());
        }
        FaultPoints.stop("a point").mayBeMissed().close();
    }

    @Test
    public void testFaultThatIsNeverAppliedFailsTheTest()
    {
        Fault fault = FaultPoints.stop("misspelled");
        target.step();
        assertThatThrownBy(fault::close).isInstanceOf(AssertionError.class).hasMessage("Stop at misspelled was never applied");
        fault.close();
        FaultPoints.stop("misspelled").mayBeMissed().close();
    }

    @Test
    public void testAwaitHits() throws Exception
    {
        try (Fault fault = FaultPoints.delay("before step", 1))
        {
            CompletableFuture<Void> thread = CompletableFuture.runAsync(() -> {
                for (int i = 0; i < 3; i++)
                    target.step();
            });
            fault.awaitHits(3);
            thread.get(1, TimeUnit.MINUTES);
            assertThat(fault.hits()).isEqualTo(3);
        }
    }

    @Test
    public void testRuleReportsWhatIsLeft()
    {
        assertThatThrownBy(() -> evaluate(() -> FaultPoints.stop("left"))).isInstanceOf(AssertionError.class)
                                                                         .hasMessage("Faults left armed: [Stop at left]");
        // no longer armed
        target.step();
        FaultPoints.stop("left").mayBeMissed().close();
        assertThatThrownBy(() -> evaluate(() -> {
            FaultRule.tornCrash(42, List.of("write lost", "write kept"));
            throw new IllegalStateException("failed");
        })).isInstanceOf(IllegalStateException.class)
           .satisfies(t -> assertThat(t.getSuppressed()[0]).hasMessage("Torn crash with seed 42:\n  write lost\n  write kept"));
    }

    private static void evaluate(Runnable test) throws Throwable
    {
        new FaultRule().apply(new Statement()
        {
            @Override
            public void evaluate()
            {
                test.run();
            }
        }, Description.EMPTY).evaluate();
    }
}
