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

package org.apache.cassandra.index.json.shard;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.json.document.DedicatedPaths;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.utils.Throwables;

/**
 * A shard that is open: its engine, its set of dedicated paths and what its commits say of it.
 * <p>
 * Every commit describes the shard as it is when the commit is made. In particular it lists the vector indexes that
 * this writer maintains, never those of the commit that was opened: a later release that finds a vector index missing
 * from the list knows that documents were written without its vector ids.
 * <p>
 * {@link #commit} is serialized; the other methods may be called from any thread. A commit keeps the state of the
 * shard that was opened: the commit that makes a new shard serving comes with the switch of shards, which takes the
 * state as a parameter.
 */
public final class IndexShard implements AutoCloseable
{
    private final ShardEngine engine;
    /** What {@link #engine()} gives: the engine, or once a queue writes to the shard, the view of others. */
    private volatile ShardEngine exposed;
    private final IPartitioner partitioner;
    private final DedicatedPaths dedicatedPaths;
    private volatile ShardCommitData lastCommit;
    private volatile Map<String, String> pathIndexes;
    /** The nonces of the vector indexes whose ids every document written here has. */
    private volatile Set<String> vectorIndexes = Set.of();
    private volatile ShardEngine.CommitStep beforeDurable = () -> {};

    private IndexShard(ShardEngine engine,
                       IPartitioner partitioner,
                       DedicatedPaths dedicatedPaths,
                       ShardCommitData lastCommit)
    {
        this.engine = engine;
        this.exposed = engine;
        this.partitioner = partitioner;
        this.dedicatedPaths = dedicatedPaths;
        this.lastCommit = lastCommit;
        this.pathIndexes = lastCommit.pathIndexes();
    }

    /**
     * Creates an empty shard, with a first, durable commit.
     *
     * @param directory as given by {@link ShardPaths#shardDirectory}
     * @param first the data of the first commit; its dedicated paths are those of the new shard
     * @param maxPaths the paths that can be added to the declared ones
     * @throws IOException as {@link ShardEngine.Factory#create}: nothing is open then
     */
    public static IndexShard create(ShardEngine.Factory factory,
                                    Path directory,
                                    ShardCommitData first,
                                    IPartitioner partitioner,
                                    int maxPaths) throws IOException
    {
        DedicatedPaths paths = DedicatedPaths.restore(maxPaths, first.dedicatedPaths());
        CommitData data = first.toCommitData(partitioner, Set.of());
        ShardEngine engine = factory.create(directory, data, first.state());
        return new IndexShard(engine, partitioner, paths, first);
    }

    /**
     * Opens a shard at its last commit, which must be closed.
     *
     * The commit read before the shard is opened must be the one opened: a writer outside the lock of the shard is
     * reported, not trusted.
     *
     * @throws UnsupportedShardFormatException when the last commit has a major format that this release cannot read:
     * nothing is open then, and the shard must be left as it is
     * @throws IllegalArgumentException when the data of the last commit cannot be read: nothing is open then
     * @throws IOException as {@link ShardEngine.Factory#open}: nothing is open then
     */
    public static IndexShard open(ShardEngine.Factory factory, Path directory, IPartitioner partitioner, int maxPaths)
    throws IOException
    {
        // the engine needs the role of the shard, which the commit gives
        ShardCommitData read = ShardCommitData.read(factory.readLastCommit(directory), partitioner);
        ShardEngine engine = factory.open(directory, read.state());
        try
        {
            ShardCommitData opened = ShardCommitData.read(engine.openedCommit(), partitioner);
            if (!opened.equals(read))
                throw new IllegalStateException("The shard " + directory + " was committed while it was opened");
            DedicatedPaths paths = DedicatedPaths.restore(maxPaths, opened.dedicatedPaths());
            return new IndexShard(engine, partitioner, paths, opened);
        }
        catch (Throwable t)
        {
            Throwables.closeAndAddSuppressed(t, engine);
            throw t;
        }
    }

    /**
     * Commits the changes applied so far, as {@link ShardEngine#commit}, with the dedicated paths at the time of the
     * commit. One commit at a time.
     *
     * @param bootCounter the boot counter of the node
     * @param journalSequence the last sequence of the journal that is durable now, before the commit begins, or a later
     * one without which the shard cannot be opened again; the next commits of this boot keep it
     * @return the sequence of the commit, see {@link ShardEngine#commit}
     */
    public synchronized long commit(long bootCounter, long journalSequence) throws IOException
    {
        ShardCommitData previous = lastCommit;
        long needed = previous.bootCounter() == bootCounter ? Math.max(previous.journalSequence(), journalSequence)
                                                            : journalSequence;
        // read before the engine fixes the documents of the commit, which then have the fields of these
        Map<String, String> named = pathIndexes;
        Set<String> maintained = vectorIndexes;
        ShardCommitData[] committed = new ShardCommitData[1];
        long sequence = engine.commit(() -> {
            // the set is read once the engine has fixed the documents of the commit, so that it covers them
            committed[0] = previous.next(named, previous.state(), dedicatedPaths.paths(), bootCounter, needed);
            return committed[0].toCommitData(partitioner, maintained);
        }, beforeDurable);
        lastCommit = committed[0];
        return sequence;
    }

    /**
     * @return the engine; once a queue writes to the shard, one that refuses to remove or add documents behind the
     * queue (see {@link #writtenByQueue})
     */
    public ShardEngine engine()
    {
        return exposed;
    }

    /**
     * @return the engine itself, without the checks of {@link #writtenByQueue}: for the tests that look at its
     * implementation
     */
    @VisibleForTesting
    public ShardEngine engineBehindTheQueue()
    {
        return engine;
    }

    /**
     * A queue writes to the shard from now on, and keeps the versions of the keys it wrote since the last refresh:
     * {@link ShardEngine#deleteTokens}, {@link ShardEngine#deleteMatching}, {@link ShardEngine#deleteAll} and
     * {@link ShardEngine#addShards} of {@link #engine()} throw {@link UnsupportedOperationException}, as they would
     * make those versions wrong. They are for the queue to run. A shard that is opened again is a new one, with a new
     * queue.
     *
     * @return the engine itself, for the queue
     */
    public ShardEngine writtenByQueue()
    {
        exposed = new QueuedShardEngine(engine);
        return engine;
    }

    /**
     * @return the nonce of each path index whose fields every document of the shard has, by the name of the index
     */
    public Map<String, String> pathIndexes()
    {
        return pathIndexes;
    }

    /**
     * Changes the {@link #pathIndexes} that the next commits name: every document applied so far must have the fields
     * of each, and so must those applied until it is taken out.
     */
    public void setPathIndexes(Map<String, String> pathIndexes)
    {
        this.pathIndexes = Map.copyOf(pathIndexes);
    }

    /**
     * The documents written from now on have the ids of these vector indexes, which the next commits name.
     *
     * @param nonces of the vector indexes
     * @param sync makes the vectors durable that the documents applied so far name; each commit waits for it
     */
    public synchronized void maintainVectors(Set<String> nonces, ShardEngine.CommitStep sync)
    {
        vectorIndexes = Set.copyOf(nonces);
        beforeDurable = sync;
    }

    public DedicatedPaths dedicatedPaths()
    {
        return dedicatedPaths;
    }

    /**
     * @return the data of the last commit made by this object, or of the commit it opened or created
     */
    public ShardCommitData lastCommit()
    {
        return lastCommit;
    }

    /**
     * @return the commit at which the shard was opened or created, with the vector indexes that its writer maintained
     */
    public CommitData openedCommit()
    {
        return engine.openedCommit();
    }

    /**
     * Closes the engine, which keeps only what was committed.
     */
    @Override
    public void close() throws IOException
    {
        engine.close();
    }

    @Override
    public String toString()
    {
        return lastCommit.toString();
    }
}
