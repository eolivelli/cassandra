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

package org.apache.cassandra.index;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBufferFixed;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.util.concurrent.TimeUnit.MINUTES;

/**
 * The pressures that the indexes of a replica report ({@link Index#reportedPressure}) in the answer to a write, as
 * the custom message parameter {@link #PARAM}, and their delivery to the indexes of the coordinator
 * ({@link Index#onReplicaPressure}). Only indexes that {@linkplain Index#reportsPressure() report pressure} take part:
 * while a node has none, a write and an answer cost one volatile read each.
 * <p>
 * The replica adds the parameter in the answers of {@code MutationVerbHandler} and of the Paxos commit,
 * commit-and-prepare and prepare-refresh handlers, on the mutation stage, only when an index reports a pressure and the
 * destination is not older than version 4.0. The coordinator reads it on the response stage, in
 * {@code ResponseVerbHandler}, before it looks for the callback of the answer, and gives each item to every index of
 * its table that reports pressure. A failure on either side is logged and never stops the answer nor its callback.
 * <p>
 * The value is a version byte ({@link #VERSION}), then the number of items as an unsigned vint, then the items. Each
 * item is its length as an unsigned vint, then the table id (16 bytes), the start and the end of the token slice, each
 * as its length in an unsigned vint followed by the bytes of the token factory of the table's partitioner, the percent
 * as an unsigned vint, whether to refuse the writes for this replica alone and whether the index serves the reads of
 * the slice, as booleans. A reader ignores the whole value when it does not know its version, which a writer changes
 * only for a change that older readers cannot skip; it ignores the bytes of an item after the fields it knows, an item
 * whose table it does not have, and the bytes of the value after the last item. A value that cannot be read is ignored
 * whole. The value takes at most {@link #MAX_BYTES}: beyond, the items of the slices that are served go first, from the
 * lowest percent, then those of the others. A node that does not know the parameter ignores it, as any custom
 * parameter.
 */
public final class ReplicaPressure
{
    private static final Logger logger = LoggerFactory.getLogger(ReplicaPressure.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, MINUTES);

    /** The key of the custom parameter. */
    public static final String PARAM = "index.pressure";

    @VisibleForTesting
    static final int VERSION = 1;

    /** The most bytes of a value. */
    @VisibleForTesting
    static final int MAX_BYTES = 2048;

    // the index managers of this node that have an index that reports pressure
    private static final AtomicInteger reportingManagers = new AtomicInteger();
    private static final AtomicLong droppedItems = new AtomicLong();

    private final List<Item> items = new ArrayList<>(2);

    ReplicaPressure()
    {
    }

    /** Counts the index managers that start, or stop, having an index that reports pressure. */
    static void onReportingManagers(int delta)
    {
        reportingManagers.addAndGet(delta);
    }

    @VisibleForTesting
    static int reportingManagers()
    {
        return reportingManagers.get();
    }

    /** @return the items dropped from values over {@link #MAX_BYTES} since the node started */
    @VisibleForTesting
    static long droppedItems()
    {
        return droppedItems.get();
    }

    /**
     * Adds the pressure that the index {@code index} of {@code table} reports. A negative percent, or a slice whose
     * tokens are not those of the partitioner of the table, is logged and dropped.
     */
    void add(TableMetadata table, Index.ReportedPressure pressure, String index)
    {
        Class<?> tokens = table.partitioner.getMinimumToken().getClass();
        if (pressure.percent < 0 || pressure.slice.left.getClass() != tokens || pressure.slice.right.getClass() != tokens)
        {
            noSpamLogger.error("Index {} reported a pressure that cannot be sent, of {} percent on {}",
                               index, pressure.percent, pressure.slice);
            return;
        }
        items.add(new Item(table.id, table.partitioner, pressure));
    }

    @VisibleForTesting
    int size()
    {
        return items.size();
    }

    @VisibleForTesting
    TableId table(int i)
    {
        return items.get(i).table;
    }

    @VisibleForTesting
    Index.ReportedPressure pressure(int i)
    {
        return items.get(i).pressure;
    }

    /**
     * Adds to the answer to a write the pressure that the indexes of its table report for {@code update}, which the
     * replica applied. Nothing is added when no index reports one, or when {@code destination} is older than 4.0.
     */
    public static void addToResponse(PartitionUpdate update, Message.Builder<?> response,
                                     InetAddressAndPort destination)
    {
        if (reportingManagers.get() == 0)
            return;
        try
        {
            add(collect(update, null), response, destination);
        }
        catch (Throwable t)
        {
            failedToReport(t);
        }
    }

    /** As {@link #addToResponse(PartitionUpdate, Message.Builder, InetAddressAndPort)}, for a mutation. */
    public static void addToResponse(Collection<PartitionUpdate> updates, Message.Builder<?> response,
                                     InetAddressAndPort destination)
    {
        if (reportingManagers.get() == 0)
            return;
        try
        {
            ReplicaPressure pressure = null;
            for (PartitionUpdate update : updates)
                pressure = collect(update, pressure);
            add(pressure, response, destination);
        }
        catch (Throwable t)
        {
            failedToReport(t);
        }
    }

    @Nullable
    private static ReplicaPressure collect(PartitionUpdate update, @Nullable ReplicaPressure pressure)
    {
        // never waits for a keyspace that is being loaded or unloaded
        Keyspace keyspace = Schema.instance.getKeyspaceInstance(update.metadata().keyspace);
        if (keyspace == null || !keyspace.hasColumnFamilyStore(update.metadata().id))
            return pressure;
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(update.metadata().id);
        if (!cfs.indexManager.reportsPressure())
            return pressure;
        return cfs.indexManager.reportedPressure(update, pressure);
    }

    private static void add(@Nullable ReplicaPressure pressure, Message.Builder<?> response,
                            InetAddressAndPort destination) throws IOException
    {
        if (pressure == null || pressure.size() == 0)
            return;
        // a peer older than 4.0 would receive the parameter under a legacy name, and has no use for it
        if (MessagingService.instance().versions.get(destination) < MessagingService.VERSION_40)
            return;
        byte[] value = pressure.serialize();
        if (value != null)
            response.withCustomParam(PARAM, value);
    }

    private static void failedToReport(Throwable t)
    {
        JVMStabilityInspector.inspectThrowable(t);
        noSpamLogger.error("The pressure of the indexes could not be added to the answer to a write", t);
    }

    /**
     * Hands the pressures carried by an answer, if any, to the indexes of their tables on this node. A table that
     * does not exist here, or whose keyspace is being loaded or unloaded, is skipped. Never throws: a value that
     * cannot be read is logged and ignored.
     */
    public static void onResponse(Message<?> message)
    {
        if (reportingManagers.get() == 0)
            return;
        Map<String, byte[]> params = message.header.customParams();
        if (params == null)
            return;
        byte[] value = params.get(PARAM);
        if (value == null)
            return;

        ReplicaPressure pressure;
        try
        {
            pressure = deserialize(value, ReplicaPressure::partitionerOf);
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            noSpamLogger.warn("Ignored the pressure of the indexes in an answer from {}", message.from(), t);
            return;
        }
        if (pressure == null)
            return;
        InetAddressAndPort replica = message.from();
        for (Item item : pressure.items)
        {
            ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(item.table);
            if (cfs != null)
                cfs.indexManager.onReplicaPressure(replica, item.pressure);
        }
    }

    @Nullable
    private static IPartitioner partitionerOf(TableId table)
    {
        TableMetadata metadata = Schema.instance.getTableMetadata(table);
        return metadata == null ? null : metadata.partitioner;
    }

    /**
     * @return the value, with the items that fit in {@link #MAX_BYTES}: first those of slices that are not served, then
     * those of the highest percents; or {@code null} if none fits
     */
    @VisibleForTesting
    @Nullable
    byte[] serialize() throws IOException
    {
        List<Item> kept = items;
        int bytes = size(kept);
        if (bytes > MAX_BYTES)
        {
            kept = new ArrayList<>(items);
            kept.sort((a, b) -> a.pressure.servesReads == b.pressure.servesReads
                                ? Integer.compare(b.pressure.percent, a.pressure.percent)
                                : Boolean.compare(a.pressure.servesReads, b.pressure.servesReads));
            int fit = 0;
            for (int length = 1 + TypeSizes.sizeofUnsignedVInt(items.size()); fit < kept.size(); fit++)
            {
                length += TypeSizes.sizeofUnsignedVInt(kept.get(fit).size) + kept.get(fit).size;
                if (length > MAX_BYTES)
                    break;
            }
            int dropped = kept.size() - fit;
            droppedItems.addAndGet(dropped);
            noSpamLogger.warn("Dropped {} of the {} pressures of the indexes in an answer to a write: they take more " +
                              "than {} bytes", dropped, kept.size(), MAX_BYTES);
            if (fit == 0)
                return null;
            kept = kept.subList(0, fit);
            bytes = size(kept);
        }

        byte[] value = new byte[bytes];
        try (DataOutputBufferFixed out = new DataOutputBufferFixed(ByteBuffer.wrap(value)))
        {
            out.writeByte(VERSION);
            out.writeUnsignedVInt32(kept.size());
            for (Item item : kept)
            {
                Token.TokenFactory tokens = item.partitioner.getTokenFactory();
                out.writeUnsignedVInt32(item.size);
                item.table.serialize(out);
                out.writeUnsignedVInt32(tokens.byteSize(item.pressure.slice.left));
                tokens.serialize(item.pressure.slice.left, out);
                out.writeUnsignedVInt32(tokens.byteSize(item.pressure.slice.right));
                tokens.serialize(item.pressure.slice.right, out);
                out.writeUnsignedVInt32(item.pressure.percent);
                out.writeBoolean(item.pressure.refuseForThisReplica);
                out.writeBoolean(item.pressure.servesReads);
            }
        }
        return value;
    }

    // the bytes of a value of these items; the count is sized for all the items, so that a subset is not larger
    private int size(List<Item> kept)
    {
        int bytes = 1 + TypeSizes.sizeofUnsignedVInt(items.size());
        for (Item item : kept)
            bytes += TypeSizes.sizeofUnsignedVInt(item.size) + item.size;
        return bytes;
    }

    /**
     * @param partitioners the partitioner of a table, or {@code null} for a table that this node does not have
     * @return the pressures in {@code value}, without those of the tables this node does not have, or {@code null} if
     * the version of the value is unknown
     * @throws IOException if the value cannot be read
     */
    @VisibleForTesting
    @Nullable
    static ReplicaPressure deserialize(byte[] value, Function<TableId, IPartitioner> partitioners) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(value))
        {
            int version = in.readUnsignedByte();
            if (version != VERSION)
                return null;
            int count = in.readUnsignedVInt32();
            ReplicaPressure pressure = new ReplicaPressure();
            // never sized by the count, which the length of the value bounds
            for (int i = 0; i < count; i++)
            {
                try (DataInputBuffer item = new DataInputBuffer(readBytes(in)))
                {
                    TableId table = TableId.deserialize(item);
                    IPartitioner partitioner = partitioners.apply(table);
                    if (partitioner == null)
                        continue;
                    Token.TokenFactory tokens = partitioner.getTokenFactory();
                    Token start = tokens.fromByteArray(ByteBuffer.wrap(readBytes(item)));
                    Token end = tokens.fromByteArray(ByteBuffer.wrap(readBytes(item)));
                    int percent = item.readUnsignedVInt32();
                    boolean refuse = item.readBoolean();
                    boolean serves = item.readBoolean();
                    pressure.items.add(new Item(table, partitioner,
                                                new Index.ReportedPressure(new Range<>(start, end), percent, refuse,
                                                                           serves)));
                }
            }
            return pressure;
        }
    }

    private static byte[] readBytes(DataInputBuffer in) throws IOException
    {
        int length = in.readUnsignedVInt32();
        if (length > in.available())
            throw new EOFException("A length of " + length + " passes the end of the value");
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return bytes;
    }

    private static final class Item
    {
        final TableId table;
        final IPartitioner partitioner;
        final Index.ReportedPressure pressure;
        // the bytes of the item after its length
        final int size;

        Item(TableId table, IPartitioner partitioner, Index.ReportedPressure pressure)
        {
            this.table = table;
            this.partitioner = partitioner;
            this.pressure = pressure;
            Token.TokenFactory tokens = partitioner.getTokenFactory();
            int start = tokens.byteSize(pressure.slice.left);
            int end = tokens.byteSize(pressure.slice.right);
            this.size = table.serializedSize()
                        + TypeSizes.sizeofUnsignedVInt(start) + start
                        + TypeSizes.sizeofUnsignedVInt(end) + end
                        + TypeSizes.sizeofUnsignedVInt(pressure.percent)
                        + TypeSizes.sizeof(pressure.refuseForThisReplica)
                        + TypeSizes.sizeof(pressure.servesReads);
        }
    }
}
