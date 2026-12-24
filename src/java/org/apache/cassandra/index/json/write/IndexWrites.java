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

package org.apache.cassandra.index.json.write;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.WriteOrigin;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentValidator;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.space.ParseBounds;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The writes of a JSON index: the validation of the documents of the writes that this node coordinates, and the
 * indexers of the writes that reach it. Only the document index of a table handles them, and an inert index none.
 */
public final class IndexWrites
{
    private final Supplier<IndexView> view;
    private final boolean inert;
    private final Supplier<ParseSpace> space;

    /**
     * @param view the index as the schema says now
     * @param space the space of the validation
     */
    public IndexWrites(Supplier<IndexView> view, boolean inert, Supplier<ParseSpace> space)
    {
        this.view = view;
        this.inert = inert;
        this.space = space;
    }

    /**
     * Rejects a document that is not valid JSON, is over a limit of the index or breaks one of its rules. Before it
     * parses a document it takes a permit for the heap of the parse from the space of the validation, and waits for it
     * at most until the deadline of the request; then it refuses the write as overloaded. A text over
     * {@code max_document_bytes} is rejected without a permit. Nothing is checked when
     * {@code json_index.skip_validation} is true.
     *
     * @param deadlineNanos the deadline of the request, the same for every update of a statement or a batch
     * @see Index#validate(PartitionUpdate, ClientState, long)
     */
    public void validate(PartitionUpdate update, ClientState state, long deadlineNanos)
    {
        IndexView current = view.get();
        if (inert || !current.handlesDocuments() || DatabaseDescriptor.getRawConfig().json_index.skip_validation)
            return;

        for (Row row : update.rows())
        {
            Cell<?> cell = row.getCell(current.column());
            if (cell != null && !cell.isTombstone())
                validate(cell.buffer(), current, deadlineNanos);
        }
    }

    /**
     * As {@link #validate(PartitionUpdate, ClientState, long)}, for an update without a request: the wait is bounded
     * by the write timeout from now.
     *
     * @see Index#validate(PartitionUpdate, ClientState)
     */
    public void validate(PartitionUpdate update, ClientState state)
    {
        validate(update, state, nanoTime() + DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS));
    }

    private void validate(ByteBuffer document, IndexView current, long deadline)
    {
        DocumentLimits limits = current.limits();
        if (document.remaining() > limits.maxDocumentBytes)
            throw invalid(current, "The document has " + document.remaining() + " bytes, more than " +
                                   limits.maxDocumentBytes);

        long bound = ParseBounds.NODE.tree(document.remaining(), limits.maxParsedValues);
        ParseSpace.Permit permit;
        try
        {
            permit = space.get().acquire(bound, Math.max(0, deadline - nanoTime()), TimeUnit.NANOSECONDS);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
        if (permit == null)
            throw new OverloadedException("The JSON index " + current.metadata().name + " has no space to validate " +
                                          "the document in time");
        try (ParseSpace.Permit taken = permit)
        {
            DocumentValidator.validate(document, limits, current.vectorPaths());
        }
        catch (InvalidJsonException e)
        {
            throw invalid(current, e.getMessage());
        }
    }

    private static InvalidRequestException invalid(IndexView current, String reason)
    {
        return new InvalidRequestException("Invalid document for the JSON index " + current.metadata().name + ": " +
                                           reason);
    }

    /**
     * No document is indexed yet.
     *
     * @see Index#indexerFor
     */
    @Nullable
    public Index.Indexer indexerFor(DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext context,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        return null;
    }

    /** @see Index.Group#indexerFor */
    @Nullable
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext context,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        return null;
    }

    /** @see Index.Group#handles(IndexTransaction.Type) */
    public boolean handles(IndexTransaction.Type type)
    {
        return true;
    }

    /** @see Index#preparesWrites() */
    public boolean preparesWrites()
    {
        return false;
    }

    /** @see Index#prepareWrite */
    @Nullable
    public Index.PreparedWrite prepareWrite(PartitionUpdate update, WriteOptions options, WriteOrigin origin)
    {
        return null;
    }

    /** @see Index#abortWrite */
    public void abortWrite(Index.PreparedWrite prepared)
    {
    }

    /** @see Index#reportedPressure */
    @Nullable
    public Index.ReportedPressure reportedPressure(PartitionUpdate update)
    {
        return null;
    }

    /** @see Index#onReplicaPressure */
    public void onReplicaPressure(InetAddressAndPort replica, Index.ReportedPressure pressure)
    {
    }

    /** @see Index#notifyIndexerAboutRowsInFullyExpiredSSTables() */
    public boolean notifyIndexerAboutRowsInFullyExpiredSSTables()
    {
        return false;
    }
}
