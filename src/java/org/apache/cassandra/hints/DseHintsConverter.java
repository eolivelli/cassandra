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

package org.apache.cassandra.hints;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.exceptions.UnrecoverableIllegalStateException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.SyncUtil;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

/**
 * Converts the hints files DataStax Enterprise 6 left in the hints directory of a node upgraded in place into hints
 * files of this software, so that their hints are dispatched like any other: the writes the node's peers missed while
 * it was DSE (and the ones an upgraded peer missed while DSE held them back, since DSE dispatches hints only to peers
 * of its own schema version) reach their targets within minutes of the switch instead of at the repair after the
 * compatibility mode is dropped. Runs only in {@code internode_compatibility_mode: DSE_6}, when hints dispatch starts
 * (after the schema load and the import of DSE's node metadata), and at every such start while DSE files remain;
 * with {@code NONE} the files are left alone.
 * <p>
 * A DSE hints file holds the hints for one host: past DSE's descriptor (the 3.0 layout with version -1, see
 * {@link HintsDescriptor#deserialize}), each record is framed as this software frames its own (size, CRC32 of the
 * size, hint, CRC32 of the size and the hint), and each hint decodes with the layout of the DSE 6.8 messaging version.
 * The hints of a file are dropped and counted when the host is not a peer in the ring, when the hint's table is unknown
 * here, or when the hint is past its TTL (computed as {@link Hint#isLive()} does); the others are written, with their
 * creation time and gc grace seconds, into one new hints file of this software for the same host, named with the
 * timestamp of the DSE file (after a restart the catalog sorts it before newer files; at the conversion it is queued
 * after the files of the host already loaded, which only changes the delivery order: the write timestamps decide the
 * outcome). The new file is fsynced (its directory too, best effort), the DSE file deleted (the commit point), then
 * its companions ({@code .crc32}, {@code -Statistics.hints}, best effort), and the new file is handed to the host's
 * hints store. Any failure before the commit point (a checksum mismatch, a cut record, a hint that does not decode for
 * another reason, a descriptor that is not DSE's, a write or delete error) deletes the partial new file and keeps the
 * DSE file and its companions whole: all or nothing per file, a cut last record included (the runbook drains DSE
 * before the switch). The node logs a WARN and starts, disk errors included; the file is tried again at the next
 * start. Only an error the stability inspector deems fatal (out of memory, an unrecoverable state, an exhaustion of
 * file handles) stops it.
 */
final class DseHintsConverter
{
    private static final Logger logger = LoggerFactory.getLogger(DseHintsConverter.class);

    /** The messaging version whose layout the hints of DSE 6.8 and 6.9 files decode with. */
    static final int DSE_HINTS_MESSAGING_VERSION = MessagingService.VERSION_DSE_68;

    /** The version field of the descriptor of a DSE 6.8 or 6.9 hints file; no Cassandra hints version is negative. */
    static final int DSE_HINTS_DESCRIPTOR_VERSION = -1;

    /** The suffix of a DSE hints file name; its companions replace it with {@code .crc32} and {@code -Statistics.hints}. */
    private static final String HINTS_SUFFIX = ".hints";

    /** Lists the DSE hints files of a directory: {@link HintsCatalog#dseHintsFiles}, or a failing stand-in in tests. */
    @VisibleForTesting
    interface DseHintsFileLister
    {
        List<Path> list(File hintsDirectory) throws IOException;
    }

    /** Opens the new hints file of a conversion: {@link HintsWriter#create}, or a failing stand-in in tests. */
    @VisibleForTesting
    interface WriterOpener
    {
        HintsWriter open(File hintsDirectory, HintsDescriptor descriptor) throws IOException;
    }

    /** Deletes a DSE hints file at the commit point of its conversion: {@link Files#delete}, or a failing stand-in in tests. */
    @VisibleForTesting
    interface DseFileDeleter
    {
        void delete(Path dseFile) throws IOException;
    }

    /** What the conversion of one DSE hints file, or of all of them, did. */
    static final class Counts
    {
        int converted;
        int unknownHost;
        int unknownTable;
        int expired;

        int dropped()
        {
            return unknownHost + unknownTable + expired;
        }

        void add(Counts other)
        {
            converted += other.converted;
            unknownHost += other.unknownHost;
            unknownTable += other.unknownTable;
            expired += other.expired;
        }
    }

    /** What a conversion run did: the files found, converted (and deleted) and kept after a failure, and the hints. */
    static final class Summary
    {
        final Counts hints = new Counts();
        int filesFound;
        int filesConverted;
        int filesKept;
    }

    private final File hintsDirectory;
    private final ImmutableMap<String, Object> writerParams;
    private final Predicate<UUID> isPeerInRing;
    private final Function<UUID, InetAddressAndPort> endpointForHost;
    private final Consumer<HintsDescriptor> hintsStore;
    private final WriterOpener writerOpener;
    private final DseFileDeleter dseFileDeleter;

    @VisibleForTesting
    DseHintsConverter(File hintsDirectory,
                      ImmutableMap<String, Object> writerParams,
                      Predicate<UUID> isPeerInRing,
                      Function<UUID, InetAddressAndPort> endpointForHost,
                      Consumer<HintsDescriptor> hintsStore)
    {
        this(hintsDirectory, writerParams, isPeerInRing, endpointForHost, hintsStore, HintsWriter::create, Files::delete);
    }

    /**
     * As the other constructor, opening the new file and deleting the DSE file at the commit point with the given
     * functions, failing ones in tests.
     */
    @VisibleForTesting
    DseHintsConverter(File hintsDirectory,
                      ImmutableMap<String, Object> writerParams,
                      Predicate<UUID> isPeerInRing,
                      Function<UUID, InetAddressAndPort> endpointForHost,
                      Consumer<HintsDescriptor> hintsStore,
                      WriterOpener writerOpener,
                      DseFileDeleter dseFileDeleter)
    {
        this.hintsDirectory = hintsDirectory;
        this.writerParams = writerParams;
        this.isPeerInRing = isPeerInRing;
        this.endpointForHost = endpointForHost;
        this.hintsStore = hintsStore;
        this.writerOpener = writerOpener;
        this.dseFileDeleter = dseFileDeleter;
    }

    /**
     * In {@code internode_compatibility_mode: DSE_6}, converts the DSE hints files of the catalog's directory and hands
     * the new files to the catalog's stores; with any other mode does nothing.
     *
     * @return what was done, or {@code null} when the mode is not {@code DSE_6}
     */
    static Summary convertIfDse6(HintsCatalog catalog)
    {
        // checked here too, before the clock is read; the other overload, entered directly by tests, checks it again
        if (!DatabaseDescriptor.isDse6CompatibilityMode())
            return null;
        return convertIfDse6(catalog, currentTimeMillis());
    }

    /** {@link #convertIfDse6(HintsCatalog)} checking the TTL of the hints against the given time, in ms. */
    @VisibleForTesting
    static Summary convertIfDse6(HintsCatalog catalog, long now)
    {
        if (!DatabaseDescriptor.isDse6CompatibilityMode())
            return null;
        DseHintsConverter converter = new DseHintsConverter(catalog.getHintsDirectory(),
                                                            catalog.getWriterParams(),
                                                            DseHintsConverter::isPeerInRing,
                                                            HintsEndpointProvider.instance::endpointForHost,
                                                            descriptor -> catalog.get(descriptor.hostId).offerLast(descriptor));
        return converter.convertAll(HintsCatalog::dseHintsFiles, now);
    }

    /**
     * Whether a host id is the one of a peer in the ring: known to the token metadata, or, before gossip has filled it
     * (with {@code -Dcassandra.load_ring_state=false}), saved in {@code system.peers}, as imported from DSE's node
     * metadata. This node's own host id is not a peer: no hint is ever meant for the node that holds it.
     */
    private static boolean isPeerInRing(UUID hostId)
    {
        if (hostId.equals(SystemKeyspace.getLocalHostId()))
            return false;
        return StorageService.instance.getEndpointForHostId(hostId) != null
               || SystemKeyspace.loadHostIds().containsValue(hostId);
    }

    /**
     * Converts every DSE hints file the lister finds, one at a time, logging, when there is any, one line before it
     * starts, one line per file and a summary line; a listing failure is logged and converts nothing.
     *
     * @param now the time, in ms, the TTL of the hints is checked against
     */
    @VisibleForTesting
    Summary convertAll(DseHintsFileLister lister, long now)
    {
        Summary summary = new Summary();
        List<Path> files;
        try
        {
            files = lister.list(hintsDirectory);
        }
        catch (IOException | UncheckedIOException e)
        {
            logger.warn("Unable to look for hints files written by DataStax Enterprise 6 in {}", hintsDirectory, e);
            return summary;
        }
        if (files.isEmpty())
            return summary;

        summary.filesFound = files.size();
        long bytes = 0;
        for (Path file : files)
        {
            try
            {
                bytes += Files.size(file);
            }
            catch (IOException | UncheckedIOException e)
            {
                // only for the line below: the conversion of the file reports the failure
            }
        }
        logger.info("DSE 6 compatibility mode: converting {} hints file(s) written by DataStax Enterprise 6 in {} ({} bytes) " +
                    "before the hints dispatch starts", files.size(), hintsDirectory, bytes);
        for (Path file : files)
        {
            Counts counts = convert(file, now);
            if (counts == null)
            {
                summary.filesKept++;
                continue;
            }
            summary.filesConverted++;
            summary.hints.add(counts);
        }
        logger.info("DSE 6 compatibility mode: {} hints file(s) written by DataStax Enterprise 6 found in {}, {} converted and deleted, " +
                    "{} left in place after a failure; {} hint(s) converted, {} dropped ({} for a host not in the ring, " +
                    "{} for an unknown table, {} expired)",
                    summary.filesFound, hintsDirectory, summary.filesConverted, summary.filesKept, summary.hints.converted,
                    summary.hints.dropped(), summary.hints.unknownHost, summary.hints.unknownTable, summary.hints.expired);
        return summary;
    }

    /**
     * Converts one DSE hints file; see the class comment.
     *
     * @return what was converted and dropped, or {@code null} when the DSE file was kept after a failure
     */
    @VisibleForTesting
    Counts convert(Path dseFile, long now)
    {
        HintsDescriptor descriptor = null;
        HintsDescriptor converted = null;
        HintsWriter writer = null;
        HintsWriter.Session session = null;
        ByteBuffer buffer = null;
        boolean sessionClosed = false;
        boolean dseFileDeleted = false;
        boolean handing = false;
        boolean dseFileVanished = false;
        Counts counts = new Counts();
        try (ChecksummedDataInput input = ChecksummedDataInput.open(new File(dseFile)))
        {
            descriptor = HintsDescriptor.deserialize(input);
            if (descriptor.version != DSE_HINTS_DESCRIPTOR_VERSION)
                throw new IOException("its descriptor has version " + descriptor.version + ", not DSE's " + DSE_HINTS_DESCRIPTOR_VERSION);
            if (!descriptor.parameters.isEmpty())
                throw new IOException("its descriptor has parameters " + descriptor.parameters + " (compression or encryption), which the conversion does not support");

            boolean peer = isPeerInRing.test(descriptor.hostId);
            long fileSize = input.getChannel().size();
            while (!input.isEOF())
            {
                long recordStart = input.getPosition();
                byte[] record = readRecord(input, fileSize, recordStart);
                if (!peer)
                {
                    counts.unknownHost++;
                    continue;
                }

                Hint hint;
                try (DataInputBuffer in = new DataInputBuffer(record))
                {
                    hint = Hint.serializer.deserialize(in, DSE_HINTS_MESSAGING_VERSION);
                    if (in.available() > 0)
                        throw new IOException("the hint at offset " + recordStart + " has " + in.available() + " byte(s) left after its mutation");
                }
                catch (UnknownTableException e)
                {
                    counts.unknownTable++;
                    continue;
                }

                if (!Hint.isLive(hint.creationTime, now, hint.ttl()))
                {
                    counts.expired++;
                    continue;
                }

                if (writer == null)
                {
                    HintsDescriptor candidate = freeDescriptor(descriptor.hostId, descriptor.timestamp);
                    try
                    {
                        // the file is ours from here, even when the writing of its descriptor fails below
                        converted = candidate;
                        writer = writerOpener.open(hintsDirectory, candidate);
                    }
                    catch (FileAlreadyExistsException e)
                    {
                        // taken since freeDescriptor looked: not ours, not to be deleted
                        converted = null;
                        throw e;
                    }
                    buffer = ByteBuffer.allocateDirect(HintsWriteExecutor.WRITE_BUFFER_SIZE);
                    session = writer.newSession(buffer);
                }
                session.append(hint);
                counts.converted++;
            }

            if (writer != null)
            {
                // on a failure of either, the catch below closes the channel only
                session.close();
                sessionClosed = true;
                writer.close();
                writer = null;
                // the new file and its checksum are fsynced; their directory entries too, best effort, before the DSE file goes
                SyncUtil.trySyncDir(hintsDirectory);
            }

            // the commit point: from here the new file is the only copy of the hints
            try
            {
                dseFileDeleter.delete(dseFile);
            }
            catch (NoSuchFileException e)
            {
                // deleted by someone else since it was read: the new file holds its hints all the same
                dseFileVanished = true;
                if (converted == null)
                    logger.warn("DSE 6 compatibility mode: the hints file {} written by DataStax Enterprise 6 disappeared while it was " +
                                "converted; it had no hint to keep", dseFile.getFileName());
                else
                    logger.warn("DSE 6 compatibility mode: the hints file {} written by DataStax Enterprise 6 disappeared while it was " +
                                "converted; its hints are kept in {}", dseFile.getFileName(), converted.fileName());
            }
            dseFileDeleted = true;
            SyncUtil.trySyncDir(hintsDirectory);
            boolean companionsDeleted = deleteCompanions(dseFile);
            if (converted != null)
            {
                handing = true;
                hintsStore.accept(converted);
                handing = false;
            }
            String endpoint = endpointOf(descriptor.hostId);

            logger.info("DSE 6 compatibility mode: converted the hints file {} written by DataStax Enterprise 6 for host {} ({}): " +
                        "{} hint(s) written to {}, {} dropped ({} for a host not in the ring, {} for an unknown table, {} expired); " +
                        "{}{}",
                        dseFile.getFileName(), descriptor.hostId, endpoint, counts.converted,
                        converted == null ? "no file" : converted.fileName(), counts.dropped(), counts.unknownHost,
                        counts.unknownTable, counts.expired, dseFileVanished ? "found it gone" : "deleted it",
                        companionsDeleted ? " and its companion files" : "");
            return counts;
        }
        catch (Throwable t)
        {
            if (writer != null)
            {
                // only the channel: the file is deleted below, its checksum and statistics would be written for nothing
                try
                {
                    writer.channel.close();
                }
                catch (Throwable closeFailure)
                {
                    t.addSuppressed(closeFailure);
                }
            }
            if (!dseFileDeleted)
            {
                if (converted != null)
                    deleteConverted(converted, sessionClosed);
                logger.warn("DSE 6 compatibility mode: unable to convert the hints file {} written by DataStax Enterprise 6{}, left in place " +
                            "with its companion files: {}. The conversion is tried again at the next start of this node; until then " +
                            "its hints are delivered only if this node is rolled back to DSE, and otherwise a repair of the affected " +
                            "tables once internode_compatibility_mode is dropped restores them.",
                            dseFile.getFileName(), descriptor == null ? "" : " for host " + descriptor.hostId, reason(t));
            }
            else if (handing)
            {
                // the DSE file is gone and the new file is complete on disk: keep it, the catalog loads it at the next start
                logger.warn("DSE 6 compatibility mode: converted the hints file {} written by DataStax Enterprise 6 for host {} into {} " +
                            "and deleted it, but could not hand the new file to the hints dispatch: {}. It is dispatched after " +
                            "the next start of this node.", dseFile.getFileName(), descriptor.hostId, converted.fileName(), reason(t));
            }
            else
            {
                // a failure past the commit point outside the hand-over: closing the input after the INFO line, or an
                // Error from the directory sync, the companion deletion, the endpoint lookup or the log lines
                logger.warn("DSE 6 compatibility mode: converted the hints file {} written by DataStax Enterprise 6 for host {}{} and " +
                            "deleted it, then failed: {}", dseFile.getFileName(), descriptor.hostId,
                            converted == null ? " (no hint to write)" : " into " + converted.fileName(), reason(t));
            }
            logger.debug("DSE 6 compatibility mode: failure while converting the hints file {}", dseFile, t);
            // out of memory goes on to the guard of the dispatch start, which inspects it once
            if (find(t, OutOfMemoryError.class) != null)
                throw Throwables.throwAsUncheckedException(t);
            inspectUnlessDiskError(t);
            // past the commit point the file is converted: at worst its dispatch waits for the next start
            return dseFileDeleted ? counts : null;
        }
        finally
        {
            if (buffer != null)
                FileUtils.clean(buffer);
        }
    }

    /**
     * {@link JVMStabilityInspector#inspectThrowable} unless the failure is a disk error, anywhere among its causes and
     * suppressed exceptions: the disk failure policy would stop a node that has not finished starting, while the
     * conversion is simply tried again at the next start. An unrecoverable state or an exhaustion of file handles in
     * the chain, fatal anyway, is inspected by itself (with what it carries) rather than from the top of the chain.
     * Out of memory is handled by the callers before.
     */
    private static void inspectUnlessDiskError(Throwable t)
    {
        Throwable fatal = find(t, UnrecoverableIllegalStateException.class);
        if (fatal == null)
            fatal = find(t, DseHintsConverter::isFileHandleExhaustion);
        if (fatal != null)
            JVMStabilityInspector.inspectThrowable(fatal);
        else if (find(t, FSError.class) == null)
            JVMStabilityInspector.inspectThrowable(t);
    }

    /**
     * What {@link JVMStabilityInspector} takes for an exhaustion of file handles, which it deems fatal: a copy of the
     * check of its private defaultGlobalErrorHandler, to be kept in step with it.
     */
    private static boolean isFileHandleExhaustion(Throwable t)
    {
        return (t instanceof FileNotFoundException || t instanceof FileSystemException || t instanceof SocketException)
               && t.getMessage() != null && t.getMessage().contains("Too many open files");
    }

    /** The failure, one of its causes or one of their suppressed exceptions of the given class, or {@code null}. */
    private static <T extends Throwable> T find(Throwable t, Class<T> type)
    {
        return type.cast(find(t, type::isInstance));
    }

    private static Throwable find(Throwable t, Predicate<Throwable> matches)
    {
        return find(t, matches, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private static Throwable find(Throwable t, Predicate<Throwable> matches, Set<Throwable> seen)
    {
        if (t == null || !seen.add(t))
            return null;
        if (matches.test(t))
            return t;
        for (Throwable suppressed : t.getSuppressed())
        {
            Throwable found = find(suppressed, matches, seen);
            if (found != null)
                return found;
        }
        return find(t.getCause(), matches, seen);
    }

    /**
     * {@link #convertIfDse6(HintsCatalog)} for the dispatch start: a failure outside the conversion of a single file
     * (which reports its own) is logged and does not stop the start, unless the stability inspector deems it fatal, a
     * disk error excepted; an out of memory error, wherever it was raised, is inspected here, once.
     */
    static void convertAtDispatchStart(HintsCatalog catalog)
    {
        convertAtDispatchStart(() -> convertIfDse6(catalog));
    }

    @VisibleForTesting
    static void convertAtDispatchStart(Supplier<Summary> conversion)
    {
        try
        {
            conversion.get();
        }
        catch (Throwable t)
        {
            OutOfMemoryError oom = find(t, OutOfMemoryError.class);
            if (oom != null)
            {
                // the error alone, so that the disk failure policy cannot act first on a disk error of the same chain;
                // the default handler throws it, a replaced one may not
                JVMStabilityInspector.inspectThrowable(oom);
                throw oom;
            }
            logger.warn("DSE 6 compatibility mode: the conversion of the hints files written by DataStax Enterprise 6 failed: {}. " +
                        "The files not converted yet are left in place and converted at the next start of this node.", reason(t));
            logger.debug("DSE 6 compatibility mode: failure while converting the hints files written by DataStax Enterprise 6", t);
            inspectUnlessDiskError(t);
        }
    }

    /**
     * The address of a host for the log, never failing on an exception or an assertion of the provider: a custom
     * endpoint provider must not undo a conversion.
     */
    private String endpointOf(UUID hostId)
    {
        try
        {
            InetAddressAndPort endpoint = endpointForHost.apply(hostId);
            return endpoint == null ? "address unknown" : endpoint.toString();
        }
        catch (RuntimeException | AssertionError e)
        {
            return "address unknown: " + e;
        }
    }

    /** The failure, its suppressed exceptions and its causes: a disk error names only the file, its cause tells why. */
    private static String reason(Throwable t)
    {
        StringBuilder reason = new StringBuilder();
        appendReason(reason, t, Collections.newSetFromMap(new IdentityHashMap<>()));
        return reason.toString();
    }

    private static void appendReason(StringBuilder reason, Throwable t, Set<Throwable> seen)
    {
        if (!seen.add(t))
            return;
        reason.append(t);
        for (Throwable suppressed : t.getSuppressed())
        {
            if (seen.contains(suppressed))
                continue;
            reason.append(", suppressed: [");
            appendReason(reason, suppressed, seen);
            reason.append(']');
        }
        if (t.getCause() != null && !seen.contains(t.getCause()))
        {
            reason.append(", caused by ");
            appendReason(reason, t.getCause(), seen);
        }
    }

    /** Reads the next record of a DSE hints file, checking both its CRC32s; a cut or corrupt record fails with its offset. */
    private static byte[] readRecord(ChecksummedDataInput input, long fileSize, long recordStart) throws IOException
    {
        input.resetCrc();
        if (fileSize - recordStart < 2 * Integer.BYTES)
            throw new IOException("the record at offset " + recordStart + " is cut in its size");
        int size = input.readInt();
        if (!input.checkCrc())
            throw new IOException("the record at offset " + recordStart + " fails the checksum of its size");
        if (size < 0 || size > fileSize - input.getPosition() - Integer.BYTES)
            throw new IOException("the record at offset " + recordStart + " is cut in its hint (size " + size + ')');
        byte[] record = new byte[size];
        input.readFully(record);
        if (!input.checkCrc())
            throw new IOException("the record at offset " + recordStart + " fails the checksum of its hint");
        return record;
    }

    /**
     * A descriptor of this software for the host, with the given timestamp or, when a file of that name or one of its
     * companions exists (left by a conversion interrupted before the DSE file was deleted), the next free one.
     */
    private HintsDescriptor freeDescriptor(UUID hostId, long timestamp)
    {
        while (true)
        {
            HintsDescriptor candidate = new HintsDescriptor(hostId, timestamp, writerParams);
            if (!candidate.file(hintsDirectory).exists()
                && !candidate.checksumFile(hintsDirectory).exists()
                && !new File(hintsDirectory, candidate.statisticsFileName()).exists())
                return candidate;
            timestamp++;
        }
    }

    /**
     * Deletes the companions of a DSE hints file once the file itself is gone, logging those it cannot delete; a missing
     * companion is not an error.
     *
     * @return whether no companion is left
     */
    private static boolean deleteCompanions(Path dseFile)
    {
        String name = dseFile.getFileName().toString();
        String base = name.substring(0, name.length() - HINTS_SUFFIX.length());
        boolean deleted = true;
        for (Path companion : new Path[]{ dseFile.resolveSibling(base + ".crc32"), dseFile.resolveSibling(base + "-Statistics" + HINTS_SUFFIX) })
        {
            try
            {
                Files.deleteIfExists(companion);
            }
            catch (IOException | RuntimeException e)
            {
                deleted = false;
                logger.warn("DSE 6 compatibility mode: unable to delete {}, a companion file of the DataStax Enterprise 6 hints file " +
                            "{} converted and deleted: {}. Delete it by hand; it holds no hint.", companion, dseFile.getFileName(), e.toString());
            }
        }
        return deleted;
    }

    /**
     * Deletes a new hints file of this software and its companions after a failed conversion, logging what it cannot.
     *
     * @param sessionClosed whether the writing session was closed, which counted the file's hints on disk
     */
    private void deleteConverted(HintsDescriptor converted, boolean sessionClosed)
    {
        File hintsFile = converted.file(hintsDirectory);
        if (hintsFile.exists())
        {
            if (hintsFile.tryDelete())
            {
                if (sessionClosed)
                    HintsServiceMetrics.hintsOnDisk.dec(converted.statistics().totalCount());
            }
            else
            {
                logger.warn("DSE 6 compatibility mode: unable to delete {}, written by a failed conversion of a DataStax Enterprise 6 " +
                            "hints file; after the next start of this node its hints are delivered, and delivered again when the " +
                            "DSE file is converted", hintsFile);
            }
        }
        for (File companion : new File[]{ converted.checksumFile(hintsDirectory), new File(hintsDirectory, converted.statisticsFileName()) })
        {
            if (companion.exists() && !companion.tryDelete())
                logger.warn("DSE 6 compatibility mode: unable to delete {}, written by a failed conversion of a DataStax Enterprise 6 " +
                            "hints file. Delete it by hand; it holds no hint.", companion);
        }
    }
}
