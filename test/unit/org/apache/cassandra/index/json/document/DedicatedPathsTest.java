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

package org.apache.cassandra.index.json.document;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DedicatedPathsTest
{
    private static final int ROUNDS = 100_000;

    @Test
    public void testPathsAreAddedUntilFull()
    {
        DedicatedPaths paths = DedicatedPaths.create(2, List.of("declared", "a.b"));
        assertThat(paths.findOrAdd("p")).isNotNull();
        assertThat(paths.findOrAdd("declared").isDeclared()).isTrue();
        assertThat(paths.findOrAdd("p").isDeclared()).isFalse();
        assertThat(paths.findOrAdd("q")).isNotNull();

        assertThat(paths.findOrAdd("r")).isNull();
        assertThat(paths.find("r")).isNull();
        assertThat(paths.findOrAdd("p")).isSameAs(paths.find("p")).isNotNull();
        assertThat(paths.paths()).extracting(DedicatedPath::path).containsExactly("declared", "a.b", "p", "q");
    }

    @Test
    public void testNoPathButTheDeclaredOnes()
    {
        DedicatedPaths paths = DedicatedPaths.create(0, List.of("declared"));
        assertThat(paths.findOrAdd("p")).isNull();
        assertThat(paths.findOrAdd("declared")).isNotNull();
    }

    @Test
    public void testFindAddsNothing()
    {
        DedicatedPaths paths = DedicatedPaths.create(1, List.of());
        assertThat(paths.find("p")).isNull();
        assertThat(paths.paths()).isEmpty();
    }

    /**
     * The path that made the shard full is declared afterwards. The shard keeps its own marks, so it stays full.
     */
    @Test
    public void testDeclaringAPathMakesNoRoom()
    {
        DedicatedPaths paths = DedicatedPaths.create(1, List.of());
        assertThat(paths.findOrAdd("p")).isNotNull();
        assertThat(paths.findOrAdd("q")).isNull();

        DedicatedPaths reopened = DedicatedPaths.restore(1, paths.paths());
        assertThat(reopened.findOrAdd("p").isDeclared()).isFalse();
        assertThat(reopened.findOrAdd("q")).isNull();
    }

    @Test
    public void testRestoredSetKeepsTheMarks()
    {
        DedicatedPaths paths = DedicatedPaths.restore(2, List.of(new DedicatedPath("a", true, true),
                                                                 new DedicatedPath("b", false, true),
                                                                 new DedicatedPath("c", true, false)));
        assertThat(paths.find("a")).hasToString("a declared both");
        assertThat(paths.find("b")).hasToString("b both");
        assertThat(paths.find("c")).hasToString("c declared");
        assertThat(paths.findOrAdd("d")).hasToString("d");
        assertThat(paths.findOrAdd("e")).isNull();
    }

    /** As after a merge of two shards. */
    @Test
    public void testMorePathsThanTheMaximum()
    {
        DedicatedPaths paths = DedicatedPaths.restore(1, List.of(new DedicatedPath("a", false, false),
                                                                 new DedicatedPath("b", false, false)));
        assertThat(paths.findOrAdd("b")).isNotNull();
        assertThat(paths.findOrAdd("c")).isNull();
    }

    @Test
    public void testPathGivenTwice()
    {
        assertThatThrownBy(() -> DedicatedPaths.create(1, List.of("a", "a")))
        .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A new path arrives on two threads when there is room for one path. The second thread comes when the first one has
     * not found the path and has not taken the lock.
     */
    @Test
    public void testPathIsAddedAfterTheLookup() throws Exception
    {
        assertBothThreadsAdd(true);
    }

    /**
     * The second thread comes when the first one is about to add the path.
     */
    @Test
    public void testPathIsLookedUpDuringTheAddition() throws Exception
    {
        assertBothThreadsAdd(false);
    }

    private static void assertBothThreadsAdd(boolean isAfterLookup) throws Exception
    {
        MeetingMap byPath = new MeetingMap(isAfterLookup);
        DedicatedPaths paths = new DedicatedPaths(1, List.of(), byPath);
        byPath.paths = paths;
        DedicatedPath first = paths.findOrAdd("p");
        assertThat(byPath.other).isNotNull();
        byPath.other.join();
        assertThat(first).isNotNull().isSameAs(byPath.answer);
        assertThat(paths.paths()).containsExactly(first);
    }

    /**
     * In the middle of the first call it lets another thread ask for the same path, until that thread has its answer or
     * waits for the lock.
     */
    private static class MeetingMap extends ConcurrentHashMap<String, DedicatedPath>
    {
        private final boolean isAfterLookup;
        private DedicatedPaths paths;
        private Thread other;
        private volatile DedicatedPath answer;

        private MeetingMap(boolean isAfterLookup)
        {
            this.isAfterLookup = isAfterLookup;
        }

        private void meet()
        {
            if (other != null)
                return;
            other = new Thread(() -> answer = paths.findOrAdd("p"));
            other.start();
            while (other.isAlive() && other.getState() != Thread.State.BLOCKED)
                Thread.onSpinWait();
        }

        @Override
        public DedicatedPath get(Object path)
        {
            DedicatedPath found = super.get(path);
            if (isAfterLookup && found == null)
                meet();
            return found;
        }

        @Override
        public DedicatedPath put(String path, DedicatedPath added)
        {
            if (!isAfterLookup)
                meet();
            return super.put(path, added);
        }
    }

    /**
     * A new path arrives on two threads when there is room for one path, without a hook: it is dedicated for both.
     */
    @Test
    public void testThreadsMeetTheLastPath() throws Exception
    {
        List<DedicatedPaths> sets = setsWithRoomForOne();
        List<List<Boolean>> answers = askTogether(sets, List.of("p"), List.of("p"));
        assertThat(answers.get(0)).hasSize(ROUNDS).doesNotContain(false);
        assertThat(answers.get(1)).hasSize(ROUNDS).doesNotContain(false);
    }

    /**
     * Two new paths arrive on two threads, in opposite orders, when there is room for one of them: both threads have
     * the same answer for each path.
     */
    @Test
    public void testThreadsAgreeWhenTheSetBecomesFull() throws Exception
    {
        List<DedicatedPaths> sets = setsWithRoomForOne();
        List<List<Boolean>> answers = askTogether(sets, List.of("p", "q"), List.of("q", "p"));
        for (int i = 0; i < ROUNDS; i++)
        {
            boolean p = answers.get(0).get(2 * i);
            boolean q = answers.get(0).get(2 * i + 1);
            assertThat(p).as("round %s", i).isNotEqualTo(q);
            assertThat(answers.get(1).get(2 * i)).as("round %s", i).isEqualTo(q);
            assertThat(answers.get(1).get(2 * i + 1)).as("round %s", i).isEqualTo(p);
            assertThat(sets.get(i).paths()).hasSize(1);
        }
    }

    private static List<DedicatedPaths> setsWithRoomForOne()
    {
        List<DedicatedPaths> sets = new ArrayList<>(ROUNDS);
        for (int i = 0; i < ROUNDS; i++)
            sets.add(DedicatedPaths.create(1, List.of()));
        return sets;
    }

    /**
     * @return for each thread, whether each path that it asked for is dedicated, set after set
     */
    private static List<List<Boolean>> askTogether(List<DedicatedPaths> sets, List<String> first, List<String> second)
    throws Exception
    {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            AtomicInteger arrived = new AtomicInteger();
            Future<List<Boolean>> firstAnswers = executor.submit(() -> isDedicated(sets, arrived, first));
            Future<List<Boolean>> secondAnswers = executor.submit(() -> isDedicated(sets, arrived, second));
            return List.of(firstAnswers.get(), secondAnswers.get());
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private static List<Boolean> isDedicated(List<DedicatedPaths> sets, AtomicInteger arrived, List<String> paths)
    {
        List<Boolean> answers = new ArrayList<>();
        try
        {
            for (int i = 0; i < sets.size(); i++)
            {
                // a lock would let one thread start long after the other
                arrived.incrementAndGet();
                while (arrived.get() < 2 * (i + 1))
                    Thread.yield();
                for (String path : paths)
                    answers.add(sets.get(i).findOrAdd(path) != null);
            }
            return answers;
        }
        finally
        {
            // after a failure the other thread waits no more
            arrived.addAndGet(2 * sets.size());
        }
    }
}
