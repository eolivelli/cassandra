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
import java.io.UncheckedIOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableMap;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * Crashes the nodes of an in-JVM dtest whose root directory is in a {@link FaultyFileSystem}. The test sets
 * {@link FaultyFileSystem#properties()} before it builds the cluster, and gives the builder {@link #createRoot},
 * {@link #configure} and {@link #initialize}.
 * <p>
 * What such a node would map to read, it copies to direct memory: its sstables must be small.
 */
public final class NodeCrash
{
    private NodeCrash()
    {
    }

    /** Creates a directory of the file system to be the root of a cluster, which deletes it when it is closed. */
    public static Path createRoot(FaultyFileSystem disk) throws IOException
    {
        return disk.getPath(Files.createTempDirectory("dtests").toString());
    }

    /**
     * Gives a node a commit log whose crashes are reproduced: a compressed one, which is not memory mapped. The test
     * calls {@link #writeCommitLog}, as the periodic sync comes too late to interfere; only a change of segment also
     * writes and syncs. Unlike with a memory mapped log, a process crash loses the acknowledged writes that came after
     * the last of these.
     * <p>
     * A node does not start when more than one segment has no durable header, as the active one before its first sync and
     * the next one: call {@link #writeCommitLog} with a sync, after a mutation, before a machine crash.
     */
    public static void configure(IInstanceConfig config)
    {
        config.set("commitlog_disk_access_mode", "legacy")
              .set("commitlog_compression", ImmutableMap.of("class_name", "LZ4Compressor"))
              .set("commitlog_sync_period_in_ms", (int) TimeUnit.HOURS.toMillis(1));
    }

    /**
     * Makes the paths that Cassandra builds from a {@code file:} URI, as those of the components of sstables, belong to
     * the file system of the node, and not to the default one. To be called by {@code withInstanceInitializer}.
     */
    public static void initialize(ClassLoader classLoader)
    {
        new ByteBuddy().redefine(PathUtils.class)
                       .visit(Advice.to(PathOfUriAdvice.class).on(named("getPath").and(takesArguments(String.class))))
                       .make()
                       .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
    }

    /** Its code is copied into the method. */
    static final class PathOfUriAdvice
    {
        @Advice.OnMethodExit
        static void exit(@Advice.Return(readOnly = false) Path path)
        {
            if (path.getFileSystem() == FileSystems.getDefault())
                path = File.unsafeGetFilesystem().getPath(path.toString());
        }
    }

    /** Writes to the commit log files all the mutations acknowledged so far, and optionally syncs them. */
    public static void writeCommitLog(IInvokableInstance node, boolean sync)
    {
        node.runOnInstance(() -> {
            try
            {
                CommitLog.instance.sync(sync);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
    }

    /**
     * Stops a node as a crash would: the other nodes hear nothing more from it, and its next start finds what the
     * crash left on its disk at the instant of the call.
     *
     * @param holding faults that hold threads of the node or would make its stop fail; they are closed after the
     *                instant of the crash
     */
    public static void crash(Cluster cluster, IInvokableInstance node, FaultyFileSystem disk, CrashKind kind,
                             Fault... holding) throws IOException
    {
        crash(cluster, node, disk, directory -> disk.crash(kind, directory), holding);
    }

    /** As {@link #crash}, but the machine keeps a part of what was not synced: see {@link FaultyFileSystem#tornCrash}. */
    public static void tornCrash(Cluster cluster, IInvokableInstance node, FaultyFileSystem disk, long seed,
                                 Fault... holding) throws IOException
    {
        crash(cluster, node, disk, directory -> disk.tornCrash(directory, seed), holding);
    }

    private interface Crash
    {
        DiskImage of(Path directory) throws IOException;
    }

    private static void crash(Cluster cluster, IInvokableInstance node, FaultyFileSystem disk, Crash crash,
                              Fault... holding) throws IOException
    {
        node.runOnInstance(() -> {
            FaultyFileSystem.checkProperties();
            if (DatabaseDescriptor.getCommitLogWriteDiskAccessMode() == Config.DiskAccessMode.mmap)
                throw new IllegalStateException("The commit log of the node must not be memory mapped");
        });
        int number = node.config().num();
        IMessageFilters.Filter to = cluster.filters().allVerbs().to(number).drop();
        IMessageFilters.Filter from = cluster.filters().allVerbs().from(number).drop();
        try
        {
            DiskImage image = crash.of(directory(disk, node));
            for (Fault fault : holding)
                fault.close();
            ClusterUtils.stopUnchecked(node);
            image.restore();
        }
        finally
        {
            to.off();
            from.off();
        }
    }

    private static Path directory(FaultyFileSystem disk, IInvokableInstance node)
    {
        IInstanceConfig config = node.config();
        Path directory = disk.getPath(config.getString("commitlog_directory")).getParent();
        List<String> others = new ArrayList<>(Arrays.asList((String[]) config.get("data_file_directories")));
        for (String name : new String[]{ "hints_directory", "saved_caches_directory", "cdc_raw_directory", "metadata_directory" })
            others.add(config.getString(name));
        for (String other : others)
        {
            if (!disk.getPath(other).startsWith(directory))
                throw new IllegalStateException(other + " is not below " + directory + ", which is what crashes");
        }
        return directory;
    }
}
