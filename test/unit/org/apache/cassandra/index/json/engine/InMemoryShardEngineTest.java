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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The reference implementation keeps the contract, and fails as a real engine does.
 */
public class InMemoryShardEngineTest extends ShardEngineTester
{
    @Override
    protected MergeExecutor createMergeExecutor(MergeGuard guard)
    {
        return new InMemoryMergeExecutor(guard);
    }

    @Override
    protected ShardEngine.Factory createFactory(EngineSettings settings, IoListener listener, MergeExecutor merges)
    {
        return new InMemoryShards(settings, listener, (InMemoryMergeExecutor) merges);
    }

    @Test
    public void testFailure() throws Exception
    {
        InMemoryShardEngine engine = (InMemoryShardEngine) create("shard");
        PinnedCommit pinned = engine.pinLastCommit();
        apply(engine, replace(1));
        engine.commit(() -> data("first"));
        engine.refresh();
        apply(engine, replace(2));
        ShardReader reader = engine.acquireReader();
        PinnedCommit last = engine.pinLastCommit();

        assertThat(engine.failure()).isNull();
        IOException cause = new IOException("disk full");
        engine.fail(EngineFailedException.Reason.FAILED, cause);

        EngineFailedException failure = engine.failure();
        assertThat(failure).hasCause(cause);
        assertThat(failure.reason()).isEqualTo(EngineFailedException.Reason.FAILED);
        assertThatThrownBy(() -> engine.apply(List.of(replace(3)))).isSameAs(failure);
        assertThatThrownBy(() -> engine.deleteTokens(TokenIntervals.ALL)).isSameAs(failure);
        assertThatThrownBy(() -> engine.deleteMatching(QueryDescription.everyDocument())).isSameAs(failure);
        assertThatThrownBy(engine::deleteAll).isSameAs(failure);
        assertThatThrownBy(() -> engine.addShards(List.of())).isSameAs(failure);
        assertThatThrownBy(() -> engine.split(List.of())).isSameAs(failure);
        assertThatThrownBy(engine::refresh).isSameAs(failure);
        assertThatThrownBy(engine::acquireReader).isSameAs(failure);
        assertThatThrownBy(() -> engine.commit(() -> data("second"))).isSameAs(failure);
        assertThatThrownBy(engine::pinLastCommit).isSameAs(failure);
        assertThatThrownBy(engine::maybeMerge).isSameAs(failure);
        assertThatThrownBy(() -> engine.expungeDeletes(() -> false)).isSameAs(failure);
        assertThat(engine.hasPendingMerges()).isFalse();
        assertThat(engine.openedCommit()).isEqualTo(data("created"));
        assertThat(engine.statistics().liveDocuments()).isEqualTo(1);
        assertThat(engine.role()).isEqualTo(ShardRole.SERVING);
        Path file = pinned.files().iterator().next();
        // damage that is found later does not hide why the engine has failed
        Path lastFile = last.files().iterator().next();
        String content = Files.readString(lastFile);
        Files.writeString(lastFile, "damaged");
        assertThatThrownBy(() -> last.verify(() -> false)).isInstanceOf(EngineFailedException.class);
        assertThat(engine.failure()).isSameAs(failure);
        Files.writeString(lastFile, content);
        pinned.close();
        assertThat(file).exists();

        assertThat(tokens(reader)).containsExactly(1L);
        reader.close();
        engine.close();
        assertThat(engine.failure()).isSameAs(failure);
        assertThat(committedTokens("shard")).containsExactly(1L);
    }

    @Test
    public void testUnsupportedFormat() throws Exception
    {
        create("shard").close();
        Files.writeString(directory("shard").resolve("commit_1"), InMemoryShards.LATER_VERSION);
        assertThatThrownBy(() -> open("shard"))
        .isInstanceOfSatisfying(EngineFailedException.class,
                                failure -> assertThat(failure.reason())
                                           .isEqualTo(EngineFailedException.Reason.UNSUPPORTED_FORMAT));
        assertThat(directory("shard").resolve("commit_1")).exists();
    }

    @Test
    public void testFieldWithAnotherTypeIsAnErrorOfTheTest() throws Exception
    {
        FieldValue otherType = FieldValue.ofBytes(FieldDescription.of(LONG.name(), FieldType.TERMS), bytes("x"));
        FieldValue sameForm = FieldValue.ofLong(FieldDescription.of(EXPIRATION.name(), FieldType.LONG), 1);
        ShardEngine engine = create("shard");
        // a rejected document does not fix the types of its fields
        FieldValue tooLong = FieldValue.ofBytes(ANY, Bytes.wrap(new byte[InMemoryShardEngine.MAX_TERM_LENGTH + 1]));
        assertThat(engine.apply(List.of(replace(1, otherType, sameForm, tooLong))).rejections()).hasSize(1);
        apply(engine, replace(1, FieldValue.ofLong(LONG, 1), FieldValue.ofLong(EXPIRATION, 1)));
        assertThatThrownBy(() -> engine.apply(List.of(replace(1, otherType)))).isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> engine.apply(List.of(replace(1, sameForm)))).isInstanceOf(AssertionError.class);

        ShardEngine other = create("other");
        apply(other, replace(2, otherType));
        other.commit(() -> data("other"));
        other.close();
        assertThatThrownBy(() -> engine.addShards(List.of(directory("other")))).isInstanceOf(AssertionError.class);
    }

    @Test
    public void testOtherErrorsOfCallers() throws Exception
    {
        ShardEngine engine = create("shard");
        apply(engine, replace(1));
        assertThatThrownBy(() -> engine.apply(List.of(placeholder(1)))).isInstanceOf(AssertionError.class);
        engine.commit(() -> data("first"));
        assertThatThrownBy(() -> engine.apply(List.of(placeholder(1)))).isInstanceOf(AssertionError.class);
        engine.refresh();
        apply(engine, placeholder(1));

        create("other").close();
        ShardEngine other = open("other");
        apply(other, replace(1));
        other.commit(() -> data("other"));
        other.close();
        assertThatThrownBy(() -> engine.addShards(List.of(directory("other")))).isInstanceOf(AssertionError.class);

        assertThatThrownBy(() -> engine.commit(() -> {
            try
            {
                engine.refresh();
            }
            catch (IOException e)
            {
                throw new IllegalStateException(e);
            }
            return data("second");
        })).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("supplier");
    }

    @Test(timeout = 60_000)
    public void testChangesThatMustNotOverlap() throws Exception
    {
        InMemoryShardEngine engine = (InMemoryShardEngine) create("shard");
        whileAnotherThread(engine, () -> apply(engine, replace(1)), () -> {
            assertThatThrownBy(() -> engine.apply(List.of(replace(1)))).hasMessageContaining("Two threads");
            assertWholeShardChangesAreRefused(engine);
        });
        whileAnotherThread(engine, () -> engine.deleteMatching(QueryDescription.noDocument()),
                           () -> assertWholeShardChangesAreRefused(engine));
        whileAnotherThread(engine, engine::deleteAll, () -> {
            assertThatThrownBy(() -> engine.apply(List.of(replace(1)))).hasMessageContaining("whole shard");
            assertThatThrownBy(() -> engine.deleteMatching(QueryDescription.noDocument()))
            .hasMessageContaining("whole shard");
        });
        engine.deleteAll();
    }

    private static void assertWholeShardChangesAreRefused(ShardEngine engine)
    {
        assertThatThrownBy(engine::deleteAll).hasMessageContaining("beside another change");
        assertThatThrownBy(() -> engine.deleteTokens(TokenIntervals.ALL)).hasMessageContaining("beside another change");
        assertThatThrownBy(() -> engine.addShards(List.of())).hasMessageContaining("beside another change");
        assertThatThrownBy(() -> engine.split(List.of())).hasMessageContaining("beside another change");
    }

    private interface Action
    {
        void run() throws Exception;
    }

    /** The engine is locked while the data is asked for, so the change of the thread is under way until the end. */
    private static void whileAnotherThread(ShardEngine engine, Action change, Runnable check) throws Exception
    {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try
            {
                change.run();
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        engine.commit(() -> {
            thread.start();
            while (thread.getState() != Thread.State.BLOCKED && thread.getState() != Thread.State.TERMINATED)
                Thread.yield();
            check.run();
            return data("commit");
        });
        thread.join();
        assertThat(failure).hasValue(null);
    }

    @Test
    public void testMergesAreGivenUp() throws Exception
    {
        assertMergeIsStoppedBy("deleted", ShardEngine::deleteAll);
        assertMergeIsStoppedBy("closed", ShardEngine::close);
        assertMergeIsStoppedBy("failed", engine -> engine.fail(EngineFailedException.Reason.FAILED, null));
    }

    private interface Change
    {
        void apply(InMemoryShardEngine engine) throws IOException;
    }

    /** The change comes when the merge has been submitted and has not started. */
    private void assertMergeIsStoppedBy(String name, Change change) throws IOException
    {
        InMemoryShardEngine engine = (InMemoryShardEngine) create(name);
        apply(engine, replace(1));
        engine.refresh();
        apply(engine, DocumentUpdate.remove(key(1)));
        guard.decision = task -> {
            assertThat(task.isStopped()).isFalse();
            try
            {
                change.apply(engine);
            }
            catch (IOException e)
            {
                throw new AssertionError(e);
            }
            assertThat(engine.hasPendingMerges()).isFalse();
            return true;
        };
        int asked = guard.asked.size();
        engine.maybeMerge();
        assertThat(guard.asked).hasSize(asked + 1);
        assertThat(guard.asked.get(asked).isStopped()).isTrue();
        assertThat(guard.asked.get(asked).writtenBytes()).isZero();
    }

    @Test
    public void testDocumentsOfDeletedCommitsAreDropped() throws Exception
    {
        ShardEngine engine = create("shard");
        for (int i = 0; i < 10; i++)
            engine.commit(() -> data("commit"));
        // the first one and the last one
        assertThat(((InMemoryShards) factory).keptCommits()).isEqualTo(2);
    }
}
