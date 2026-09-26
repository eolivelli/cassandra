/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.hints;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.INativeLibrary;
import org.apache.cassandra.utils.SyncUtil;

import static java.util.stream.Collectors.groupingBy;

/**
 * A simple catalog for easy host id -> {@link HintsStore} lookup and manipulation.
 */
final class HintsCatalog
{
    private static final Logger logger = LoggerFactory.getLogger(HintsCatalog.class);

    /** The name DataStax Enterprise 6 gives its hints files: {@code <host id>-<timestamp>-v<version>.hints}. */
    static final Pattern DSE_HINTS_FILE_NAME = Pattern.compile("^" + HintsDescriptor.HOST_ID_REGEX + "\\-\\d+\\-v\\d+\\.hints$");
    /** The DSE hints files the warning of {@link #warnAboutDseHintsFiles} names at most. */
    @VisibleForTesting
    static final int MAX_DSE_HINTS_FILES_IN_WARNING = 100;

    private final File hintsDirectory;
    private final Map<UUID, HintsStore> stores;
    private final ImmutableMap<String, Object> writerParams;

    private HintsCatalog(File hintsDirectory, ImmutableMap<String, Object> writerParams, Map<UUID, List<HintsDescriptor>> descriptors)
    {
        this.hintsDirectory = hintsDirectory;
        this.writerParams = writerParams;
        this.stores = new ConcurrentHashMap<>();

        for (Map.Entry<UUID, List<HintsDescriptor>> entry : descriptors.entrySet())
            stores.put(entry.getKey(), HintsStore.create(entry.getKey(), hintsDirectory, writerParams, entry.getValue()));
    }

    /**
     * Loads hints stores from a given directory.
     */
    static HintsCatalog load(File hintsDirectory, ImmutableMap<String, Object> writerParams)
    {
        try(Stream<Path> list = Files.list(hintsDirectory.toPath()))
        {
            Map<UUID, List<HintsDescriptor>> stores =
                     list
                     .filter(HintsDescriptor::isHintFileName)
                     .map(HintsDescriptor::readFromFileQuietly)
                     .filter(Optional::isPresent)
                     .map(Optional::get)
                     .collect(groupingBy(h -> h.hostId));
            if (DatabaseDescriptor.isDse6CompatibilityMode())
                warnAboutDseHintsFiles(hintsDirectory);
            return new HintsCatalog(hintsDirectory, writerParams, stores);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, hintsDirectory);
        }
    }

    /** The DSE 6 hints files in the directory, sorted by name; empty when there are none. */
    static List<Path> dseHintsFiles(File hintsDirectory) throws IOException
    {
        try (Stream<Path> list = Files.list(hintsDirectory.toPath()))
        {
            return list.filter(p -> DSE_HINTS_FILE_NAME.matcher(p.getFileName().toString()).matches())
                       .sorted()
                       .collect(Collectors.toList());
        }
    }

    /** Lists the DSE hints files of a directory: {@link #dseHintsFiles}, or a failing stand-in in tests. */
    @VisibleForTesting
    interface DseHintsFileLister
    {
        List<Path> list(File hintsDirectory) throws IOException;
    }

    /** {@link #warnAboutDseHintsFiles(File, DseHintsFileLister)} with {@link #dseHintsFiles}. */
    private static int warnAboutDseHintsFiles(File hintsDirectory)
    {
        return warnAboutDseHintsFiles(hintsDirectory, HintsCatalog::dseHintsFiles);
    }

    /**
     * DSE 6 hints files carry DSE's own descriptor (version field -1) and a name {@link HintsDescriptor#isHintFileName}
     * does not match, so this software never opens, delivers or moves them aside, as HCD 1.2 before it. On a node
     * upgraded in place from DSE (see {@code internode_compatibility_mode: DSE_6}) the operator must know that the
     * hints DSE had not delivered stay pending: they are delivered only if the node is rolled back to DSE, and
     * otherwise the target replicas need a repair once the compatibility mode is dropped. One WARN per load, naming
     * the first {@link #MAX_DSE_HINTS_FILES_IN_WARNING} files (all of them at DEBUG when there are more); a failure to
     * list them is logged and does not stop the node.
     *
     * @return the number of DSE hints files found, or -1 when the directory could not be listed
     */
    @VisibleForTesting
    static int warnAboutDseHintsFiles(File hintsDirectory, DseHintsFileLister lister)
    {
        List<Path> files;
        try
        {
            files = lister.list(hintsDirectory);
        }
        catch (IOException | UncheckedIOException e)
        {
            logger.warn("Unable to look for hints files written by DataStax Enterprise 6 in {}", hintsDirectory, e);
            return -1;
        }
        if (files.isEmpty())
            return 0;
        int more = files.size() - MAX_DSE_HINTS_FILES_IN_WARNING;
        String listed = more > 0 ? files.subList(0, MAX_DSE_HINTS_FILES_IN_WARNING) + " and " + more + " more (all listed at DEBUG)"
                                 : files.toString();
        logger.warn("{} hints file(s) written by DataStax Enterprise 6 in its own format are left in place unread: {}. " +
                    "This software cannot deliver the hints they hold; they are delivered only if this node is rolled back " +
                    "to DSE. Otherwise run a repair of the affected tables once internode_compatibility_mode is dropped. " +
                    "Before upgrading a node, let DSE deliver its pending hints (every peer up, no DSE hints file left).",
                    files.size(), listed);
        if (more > 0)
            logger.debug("Hints files written by DataStax Enterprise 6 in {}: {}", hintsDirectory, files);
        return files.size();
    }

    Stream<HintsStore> stores()
    {
        return stores.values().stream();
    }

    void maybeLoadStores(Iterable<UUID> hostIds)
    {
        for (UUID hostId : hostIds)
            get(hostId);
    }

    HintsStore get(UUID hostId)
    {
        // we intentionally don't just return stores.computeIfAbsent() because it's expensive compared to simple get(),
        // and in this case would also allocate for the capturing lambda; the method is on a really hot path
        HintsStore store = stores.get(hostId);
        return store == null
             ? stores.computeIfAbsent(hostId, (id) -> HintsStore.create(id, hintsDirectory, writerParams, Collections.emptyList()))
             : store;
    }

    @Nullable
    HintsStore getNullable(UUID hostId)
    {
        return stores.get(hostId);
    }

    /**
     * Delete all hints for all host ids.
     *
     * Will not delete the files that are currently being dispatched, or written to.
     */
    void deleteAllHints()
    {
        stores.keySet().forEach(this::deleteAllHints);
    }

    /**
     * Delete all hints for the specified host id.
     *
     * Will not delete the files that are currently being dispatched, or written to.
     */
    void deleteAllHints(UUID hostId)
    {
        HintsStore store = stores.get(hostId);
        if (store != null)
            store.deleteAllHints();
    }

    /**
     * @return true if at least one of the stores has a file pending dispatch
     */
    boolean hasFiles()
    {
        return stores().anyMatch(HintsStore::hasFiles);
    }

    void exciseStore(UUID hostId)
    {
        deleteAllHints(hostId);
        stores.remove(hostId);
    }

    void fsyncDirectory()
    {
        int fd = INativeLibrary.instance.tryOpenDirectory(hintsDirectory.toAbsolute());
        if (fd != -1)
        {
            try
            {
                SyncUtil.trySync(fd);
                INativeLibrary.instance.tryCloseFD(fd);
            }
            catch (FSError e) // trySync failed
            {
                logger.error("Unable to sync directory {}", hintsDirectory.toAbsolute(), e);
                FileUtils.handleFSErrorAndPropagate(e);
            }
        }
        else if (DatabaseDescriptor.isClientInitialized())
        {
            logger.warn("Unable to open hint directory using Native library. Skipping sync.");
        }
        else
        {
            if (SyncUtil.SKIP_SYNC)
                return;
            logger.error("Unable to open directory {}", hintsDirectory.absolutePath());
            FileUtils.handleFSErrorAndPropagate(new FSWriteError(new IOException(String.format("Unable to open hint directory %s", hintsDirectory.absolutePath())), hintsDirectory.absolutePath()));
        }
    }

    ImmutableMap<String, Object> getWriterParams()
    {
        return writerParams;
    }
}
