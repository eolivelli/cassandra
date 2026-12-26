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

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.function.Predicate;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.IndexFormatTooNewException;
import org.apache.lucene.index.IndexFormatTooOldException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.lucene.util.Version;

/**
 * The shards of one table, stored by Lucene.
 */
public class LuceneShards implements ShardEngine.Factory
{
    final EngineSettings settings;
    final IoListener listener;
    final MergeExecutor merges;
    private final long syncStepBytes;

    public LuceneShards(EngineSettings settings, IoListener listener, MergeExecutor merges)
    {
        this(settings, listener, merges, ShardDirectory.SYNC_STEP_BYTES);
    }

    /**
     * For the tests: they have no files as large as those of a real shard.
     */
    LuceneShards(EngineSettings settings, IoListener listener, MergeExecutor merges, long syncStepBytes)
    {
        this.settings = settings;
        this.listener = listener;
        this.merges = merges;
        this.syncStepBytes = syncStepBytes;
    }

    /**
     * The only place where a directory of Lucene is opened. The tests replace it. Its inputs should be memory-mapped:
     * the bloom filters of the keys are read in place only from those, and copied to the heap from the others.
     *
     * @param path an existing directory
     */
    Directory openLuceneDirectory(Path path) throws IOException
    {
        return new MMapDirectory(path);
    }

    /**
     * An error of the disk is an {@link IOException} here. In a mapped file it is an {@link InternalError}.
     */
    Directory openToVerify(Path path) throws IOException
    {
        return new NIOFSDirectory(path);
    }

    /**
     * The codec of a writer. The tests replace it.
     */
    Codec codec(Predicate<String> isVersion)
    {
        return ShardCodec.create(isVersion);
    }

    ShardDirectory openDirectory(Path path) throws IOException
    {
        return new ShardDirectory(openLuceneDirectory(path), path, listener, syncStepBytes);
    }

    /**
     * @return the version of Lucene that creates the shards
     */
    public static String version()
    {
        return Version.LATEST.toString();
    }

    @Override
    public ShardEngine create(Path path, CommitData data, ShardRole role) throws IOException
    {
        return LuceneShardEngine.create(this, createDirectory(path), data, role);
    }

    ShardDirectory createDirectory(Path path) throws IOException
    {
        ShardDirectory.createDirectories(path);
        try (DirectoryStream<Path> files = Files.newDirectoryStream(path))
        {
            if (files.iterator().hasNext())
                throw new IOException(path + " is not empty");
        }
        return openDirectory(path);
    }

    @Override
    public ShardEngine open(Path path, ShardRole role) throws IOException
    {
        checkExists(path);
        try
        {
            return LuceneShardEngine.open(this, openDirectory(path), role);
        }
        catch (IOException e)
        {
            throw openFailure(path, e);
        }
    }

    @Override
    public CommitData readLastCommit(Path path) throws IOException
    {
        checkExists(path);
        try (Directory directory = openLuceneDirectory(path))
        {
            return LuceneShardEngine.decode(LuceneShardEngine.readLastCommit(directory).getUserData());
        }
        catch (IOException e)
        {
            throw openFailure(path, e);
        }
    }

    /**
     * Lucene would create the directory.
     */
    private static void checkExists(Path path) throws EngineFailedException
    {
        if (!Files.isDirectory(path))
            throw new EngineFailedException(path + " does not exist", EngineFailedException.Reason.CORRUPT, null);
    }

    /**
     * @return what tells the caller whether the commit can be read by another release, or not at all, or perhaps later
     */
    private static IOException openFailure(Path path, IOException e)
    {
        if (isDamage(e))
            return new EngineFailedException("The last commit of " + path + " is damaged",
                                             EngineFailedException.Reason.CORRUPT, e);
        if (e instanceof IndexFormatTooNewException || e instanceof IndexFormatTooOldException
            || e instanceof ShardCodec.UnsupportedFormatException)
            return new EngineFailedException("The last commit of " + path + " has an unsupported format",
                                             EngineFailedException.Reason.UNSUPPORTED_FORMAT, e);
        return e;
    }

    /**
     * @return true when the exception, or one that led to it, tells that a file is damaged or missing
     */
    static boolean isDamage(Throwable t)
    {
        for (Throwable cause = t; cause != null; cause = cause.getCause())
        {
            if (cause instanceof CorruptIndexException || cause instanceof EOFException
                || cause instanceof FileNotFoundException || cause instanceof NoSuchFileException)
                return true;
            // Lucene takes a commit file that does not start as one for a file of an old version
            if (cause instanceof IndexFormatTooOldException
                && Integer.valueOf(CodecUtil.CODEC_MAGIC).equals(((IndexFormatTooOldException) cause).getMinVersion()))
                return true;
        }
        return false;
    }
}
