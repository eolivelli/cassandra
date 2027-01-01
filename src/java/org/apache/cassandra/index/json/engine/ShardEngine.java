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
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

/**
 * The index of the documents of one shard, open for writing. It stores what it is given: versions, epochs, the
 * dedicated paths and the choice of what to index belong to its callers.
 * <p>
 * No type of the library that stores the index appears here or in the descriptions of this package, so that callers do
 * not depend on it and that two versions of it can be used side by side.
 * <p>
 * <b>Visibility.</b> A change is visible to the readers acquired after a {@link #refresh} that began after the change
 * was applied. A commit does not make anything visible.
 * <p>
 * <b>Durability.</b> A change is durable when a {@link #commit} that began after it was applied has returned. After a
 * crash, or a {@link #close}, the shard is what the last commit holds, whatever was refreshed.
 * <p>
 * <b>Threads.</b> Every method can be called by any thread, at the same time as the others, with these exceptions, for
 * which the caller holds back the other changes: two threads never update one key at the same time, and
 * {@link #deleteTokens}, {@link #deleteAll}, {@link #split} and {@link #addShards} do not run beside another change of
 * the shard. {@link #expungeDeletes} waits for its merges, and {@link #deleteAll} and {@link #close} wait until the
 * merges that run have noticed that they are given up, which can take as long as a disk is stuck. No other method waits
 * for a merge.
 * <p>
 * A thread must not be interrupted while it is in a method of an engine, closes a reader or a pin, or runs a merge: the
 * interrupt closes the file that the thread uses, and the engine fails with
 * {@link EngineFailedException.Reason#FAILED}.
 * Executors that call an engine are stopped without interrupting their threads. When the thread is interrupted already
 * at the call, {@link #apply}, {@link #refresh}, {@link #commit}, {@link #deleteTokens}, {@link #deleteMatching},
 * {@link #deleteAll}, {@link #addShards}, {@link #split} and {@link #expungeDeletes} throw an
 * {@link OperationStoppedException}, change nothing and leave the thread interrupted. {@link #close}, and that of a
 * reader or a pin, does its work and leaves the thread interrupted. The other methods of the engine are not affected,
 * and those of the {@link Factory} throw an {@link IOException}.
 * <p>
 * <b>Failure.</b> An {@link EngineFailedException} from any method, or from a reader, means that the engine has failed:
 * a write, a commit or a merge did not end, a file is damaged, or the shard cannot hold more documents. The files of
 * the last commit are untouched, unless they are what is damaged. The changes made since then are lost and may be
 * visible or not to the readers that are open. From then on every method throws the same exception, but
 * {@link #failure}, {@link #openedCommit}, {@link #hasPendingMerges}, {@link #mergedSinceRefresh},
 * {@link #statistics}, {@link #role}, {@link #setRole} and {@link #close}. The caller closes the engine, and
 * {@link EngineFailedException#reason} tells whether the shard can be opened again at its last commit or has to be
 * replaced. A merge fails when no caller is there to be told, so {@link #failure} must be asked too. Any other
 * exception leaves the engine as it was.
 * <p>
 * After {@link #close} the methods that throw this exception throw an {@link IllegalStateException}.
 */
public interface ShardEngine extends AutoCloseable
{
    /**
     * Creates, opens and inspects the directories of shards. Every method can be called by any thread.
     * <p>
     * A factory is made for one table, with its {@link EngineSettings}, the {@link IoListener} and the
     * {@link MergeExecutor} of the node. All the shards it creates and opens use them.
     */
    interface Factory
    {
        /**
         * Creates an empty shard, with a first, durable commit that holds no document.
         *
         * @param directory it is created when it does not exist
         * @param data the data of the first commit, which is also that of {@link ShardEngine#openedCommit}
         * @throws IOException also when the directory is not empty
         */
        ShardEngine create(Path directory, CommitData data, ShardRole role) throws IOException;

        /**
         * Opens a shard at its last commit, and looks for merges as {@link ShardEngine#maybeMerge} does.
         * <p>
         * The files of the last commit are taken for durable. Who copies or links files into the directory without an
         * engine syncs them, and the directory, before the shard is opened.
         *
         * @throws EngineFailedException when the last commit cannot be read: with the reason
         * {@link EngineFailedException.Reason#CORRUPT} when it is damaged or missing, or when the directory is that of
         * a part of a {@link ShardEngine#split} that has not ended, and
         * {@link EngineFailedException.Reason#UNSUPPORTED_FORMAT} when it was written by a version of the library, or
         * with a format of the index, that this release does not have, in which case the files are left alone
         * @throws IOException for other failures, also when the shard is open
         */
        ShardEngine open(Path directory, ShardRole role) throws IOException;

        /**
         * Reads the data of the last commit of a shard, open or not, and changes nothing.
         *
         * @throws EngineFailedException as {@link #open}
         */
        CommitData readLastCommit(Path directory) throws IOException;
    }

    /**
     * A shard to be made by {@link #split}.
     */
    final class Part
    {
        private final Path directory;
        private final TokenIntervals tokens;
        private final CommitData data;

        /**
         * @param directory as for {@link Factory#create}, on the file system of the shard that is split
         * @param tokens the documents that the part keeps
         * @param data the data of the first commit of the part
         */
        public Part(Path directory, TokenIntervals tokens, CommitData data)
        {
            this.directory = Preconditions.checkNotNull(directory);
            this.tokens = Preconditions.checkNotNull(tokens);
            this.data = Preconditions.checkNotNull(data);
        }

        public Path directory()
        {
            return directory;
        }

        public TokenIntervals tokens()
        {
            return tokens;
        }

        public CommitData data()
        {
            return data;
        }
    }

    /**
     * Applies updates in the order given: for a key that is there twice the last one counts.
     * <p>
     * Each update is atomic: no reader and no commit has a key without its document, or with two (unless an
     * {@link DocumentUpdate.Kind#ADD} is given for a key that has one), or with a part of the new document. The batch
     * as a whole is not: a refresh or a commit at the same time can take some of its updates.
     * <p>
     * An update whose content the engine does not accept, such as a term over the size it can index, is not applied and
     * is listed in the result; the others are.
     * <p>
     * When the changes that are not written to a segment take more than {@link EngineSettings#maxBufferedBytes}, the
     * call writes them to segments and waits for these writes, so that they are below the limit when it returns. While
     * several threads apply they can pass it by what those threads are adding, and by the first blocks of a buffer for
     * each of them, which are small beside a sensible limit. This is no refresh and no commit: nothing becomes visible
     * or durable.
     * <p>
     * It is the duty of the caller that a field name has one type in all the documents given to a shard. The engine
     * protects itself: it knows how the fields of the shard are stored, those of removed documents included at least
     * until the shard is opened again, and rejects an update whose field has a type that is stored in another way. When
     * two threads bring a new field with two such types, the first one counts. Types that are stored alike, as
     * {@link FieldType#LONG} and {@link FieldType#DOUBLE} are, it does not tell apart: it applies the update, and
     * searches on the field then give wrong results.
     *
     * @throws EngineFailedException also when the shard would hold more documents than it can
     */
    AppliedBatch apply(List<DocumentUpdate> updates) throws IOException;

    /**
     * Removes the documents with these tokens, tombstones included. It is one atomic change.
     *
     * @return its sequence, see {@link #commit}
     */
    long deleteTokens(TokenIntervals tokens) throws IOException;

    /**
     * Removes the documents that match, tombstones included, among those applied before. It is one atomic change, and
     * it can run beside {@link #apply}: a document is judged by its own fields, so one applied later stays, whatever
     * the document it replaces.
     * <p>
     * This is how tombstones end: merges keep them until they have been removed, and drop them afterwards, also from a
     * segment in which nothing else was removed.
     *
     * @return its sequence, see {@link #commit}
     */
    long deleteMatching(QueryDescription query) throws IOException;

    /**
     * Removes every document, and forgets the types of the fields. Merges that run are given up. It is one atomic
     * change.
     *
     * @return its sequence, see {@link #commit}
     */
    long deleteAll() throws IOException;

    /**
     * Adds the last commits of other shards, without copying their files when they are on the same file system. Either
     * all of them are added or none. The data of those commits is not taken over.
     *
     * @param directories closed shards, which are not changed and can be deleted once the change is committed. No key
     * may be in two of them, or in one of them and in this shard, and a field name must have the same type in all: the
     * engine does not promise to notice it, and lookups and searches then give wrong results.
     * @return its sequence, see {@link #commit}
     * @throws IllegalArgumentException when a shard was created by a version of the library whose files cannot be mixed
     * with those of this shard, or when this one would hold more documents than it can. The engine does not fail.
     * @throws IOException also when one of the shards is open, or when the last commit of one cannot be read, is that
     * of a part of a split that has not ended, or has a format that this release does not have. The engine does not
     * fail.
     */
    long addShards(Collection<Path> directories) throws IOException;

    /**
     * Makes the last commit into several shards that share its files, each with the documents of its tokens. A document
     * outside all of them is in none. This shard is not changed and stays open.
     *
     * @return the parts in the order given, open, with the role of this shard and one durable commit each. The caller
     * closes them.
     * @throws IllegalStateException when a change has not been committed: it would be missing from the parts
     * @throws IOException when a part cannot be made. No part is open then; what is in the directories is for the
     * caller to delete. After a crash in the call a directory is either a finished part or cannot be opened, see
     * {@link Factory#open}.
     */
    List<ShardEngine> split(List<Part> parts) throws IOException;

    /**
     * Makes the changes applied so far visible to the readers acquired from now on. It writes what is in memory to
     * disk, without syncing it.
     *
     * @return false when nothing had changed; true may also mean that segments were merged
     */
    boolean refresh() throws IOException;

    /**
     * Never waits for a write, a refresh or a commit.
     *
     * @return the view of the last refresh, or of the opened commit when there was none. The caller closes it.
     */
    ShardReader acquireReader() throws IOException;

    /**
     * Makes the changes applied so far durable. It writes and syncs on the thread of the caller, however long that
     * takes. Commits run one after the other. A commit is written also when no document has changed.
     *
     * @param data what the commit carries. It is asked for once, after the engine has fixed which documents the commit
     * has, so it can describe all of them. Nothing is taken over from an earlier commit. When it throws, nothing is
     * committed.
     * <p>
     * It is called while the writer of the engine is locked. It must be short and do no I/O. It must not call the
     * engine, nor wait for a lock that a thread may hold while it calls the engine: the two threads would wait for each
     * other for ever.
     * @return the sequence of the commit: it has every change whose sequence is not above it
     * @throws EngineFailedException the commit may still have been made: the shard then opens at it
     */
    default long commit(Supplier<CommitData> data) throws IOException
    {
        return commit(data, () -> {});
    }

    /**
     * What a commit waits for before it is durable.
     */
    interface CommitStep
    {
        void run() throws IOException;
    }

    /**
     * As {@link #commit(Supplier)}, for documents that name something kept elsewhere, which has to be durable before
     * them.
     *
     * @param beforeDurable called once, after {@code data}, when the documents of the commit are fixed and before the
     * commit can be found by a restart: what the documents name is durable when it returns. It can do I/O, and must not
     * call the engine. When it throws nothing is committed, and the engine has failed.
     */
    long commit(Supplier<CommitData> data, CommitStep beforeDurable) throws IOException;

    /**
     * @return the data of the commit at which this engine was opened or created. Later commits do not change it.
     */
    CommitData openedCommit();

    /**
     * Keeps the files of the last commit. Several commits can be pinned at once, and one commit several times.
     */
    PinnedCommit pinLastCommit() throws IOException;

    /**
     * Looks for merges that are worth doing and submits them to the {@link MergeExecutor}, without waiting for them.
     * It can wait for a write of the engine. Merges are also looked for after a refresh or a commit that wrote
     * documents, and when a merge ends. They change no content: replaced and removed documents give their space back,
     * tombstones stay. A merge that the executor has given up may be found again.
     */
    void maybeMerge() throws IOException;

    /**
     * Never waits, as {@link #statistics}.
     *
     * @return true while a merge of this shard is submitted or running, false when the engine is closed or has failed
     */
    boolean hasPendingMerges();

    /**
     * Never waits, as {@link #statistics}.
     *
     * @return true when a merge of this shard has ended since the last refresh started, false when the engine is closed
     * or has failed. Until the next refresh, the readers acquired hold the files and the heap of the segments that were
     * merged.
     */
    boolean mergedSinceRefresh();

    /**
     * Merges every segment that holds a replaced or removed document, however few they are, removed tombstones
     * included, and waits until that is done. It waits for the merges of these segments that already run, and looks
     * again afterwards. No document that was replaced or removed before the call takes space in the shard then, except
     * for the readers and the pins that are open.
     *
     * @param stopped asked again and again meanwhile
     * @throws OperationStoppedException when {@code stopped} answers true, or when the {@link MergeExecutor} has given
     * up one of the merges, for lack of space among others. The merges that have ended are kept, the others are given
     * up.
     * @throws IllegalStateException when the engine is closed meanwhile
     */
    void expungeDeletes(BooleanSupplier stopped) throws IOException;

    /**
     * Never waits for a write, a refresh, a commit or a merge. The same holds for {@link #hasPendingMerges},
     * {@link #failure}, {@link #openedCommit}, {@link #role} and {@link #setRole}, so that one thread can look after
     * all the shards of the node when the disk of one is stuck.
     *
     * @return the size of the shard now, or as it was last known when the engine is closed or has failed
     */
    ShardStatistics statistics();

    ShardRole role();

    /**
     * Changes the role of the shard. It holds for the merges submitted from now on.
     */
    void setRole(ShardRole role);

    /**
     * @return why the engine has failed, null when it has not
     */
    @Nullable
    EngineFailedException failure();

    /**
     * Gives up the changes made since the last commit and the merges that run, and releases the directory. It does not
     * commit. It waits for a commit that is running and for the merges to stop, so it can take as long as a disk is
     * stuck. Closing twice has no effect.
     */
    @Override
    void close() throws IOException;
}
