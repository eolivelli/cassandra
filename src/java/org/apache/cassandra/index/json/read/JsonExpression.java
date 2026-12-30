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

package org.apache.cassandra.index.json.read;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.engine.AnalysisFailedException;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.metrics.ReadMetrics;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.QuerySort;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The custom expression of a JSON index, parsed: on the coordinator from the text of the statement, on a replica from
 * the value of the message. Its value is the one sent to the replicas, with the nonce of the document index before the
 * text. It evaluates a row with the matcher, and holds nothing that the drop of the index releases.
 */
final class JsonExpression extends RowFilter.CustomExpression
{
    private static final Logger logger = LoggerFactory.getLogger(JsonExpression.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private final ByteBuffer text;
    private final String documentIndexNonce;
    private final List<String> pathIndexNonces;
    private final TableMetadata table;
    private final IdConditions ids;
    private final JsonMatcher matcher;
    private final ColumnMetadata column;
    @Nullable
    private final QuerySort sort;
    private final ReadMetrics metrics;

    /**
     * @param value as sent to the replicas
     * @param text the text of the client, in {@code value}
     * @param documentIndexNonce of the fingerprint
     * @param pathIndexNonces of the fingerprint
     * @param column of the documents
     * @param sort {@code null} when the rows are not sorted
     * @param metrics of the reads of the index
     */
    JsonExpression(TableMetadata table,
                   IndexMetadata index,
                   ByteBuffer value,
                   ByteBuffer text,
                   String documentIndexNonce,
                   List<String> pathIndexNonces,
                   IdConditions ids,
                   ColumnMetadata column,
                   @Nullable QuerySort sort,
                   ReadMetrics metrics)
    {
        super(table, index, value);
        this.table = table;
        this.text = text;
        this.documentIndexNonce = documentIndexNonce;
        this.pathIndexNonces = pathIndexNonces;
        this.ids = ids;
        this.matcher = new JsonMatcher(ids, sort == null ? null : sort.text());
        this.column = column;
        this.sort = sort;
        this.metrics = metrics;
    }

    /**
     * @return the text of the client; its position must not be changed
     */
    ByteBuffer text()
    {
        return text;
    }

    TableMetadata table()
    {
        return table;
    }

    /**
     * @return the nonce of the document index in the fingerprint
     */
    String documentIndexNonce()
    {
        return documentIndexNonce;
    }

    /**
     * @return the nonces of the path indexes in the fingerprint
     */
    List<String> pathIndexNonces()
    {
        return pathIndexNonces;
    }

    /**
     * @return the conditions on {@code _id}, which hold the parsed expression
     */
    IdConditions ids()
    {
        return ids;
    }

    /**
     * @return the order of the rows, or {@code null}
     */
    @Nullable
    QuerySort sort()
    {
        return sort;
    }

    /**
     * @return the rows beyond which a count does not go on, at least 1
     */
    long maxCount()
    {
        Long max = ids.expression().maxCount();
        return max == null ? Long.MAX_VALUE : max;
    }

    @Override
    public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
    {
        // there is no command here to tell how much of its time is left
        long timeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS);
        long deadline = approxTime.now() + timeout;
        try
        {
            return matches(partitionKey, document(row, nowInSec), () -> approxTime.now() >= deadline);
        }
        catch (OperationStoppedException e)
        {
            throw new FilterTimeoutException();
        }
    }

    boolean matches(DecoratedKey partitionKey, @Nullable ByteBuffer document, BooleanSupplier stopped)
    {
        return matches(partitionKey, document, stopped, tokens -> {});
    }

    /**
     * A row on which the matcher fails matches no filter, as one whose document is not valid: it is counted and logged,
     * and the other rows are answered. One whose text an analyzer cannot split fails the read: its document is valid,
     * and nothing tells whether it matches. The log has the path index and its key.
     *
     * @param document the text of the row, null when it has none
     * @param stopped as {@link JsonMatcher#matches}
     * @param analyzed as {@link JsonMatcher#matches}
     */
    boolean matches(DecoratedKey partitionKey, @Nullable ByteBuffer document, BooleanSupplier stopped,
                    IntConsumer analyzed)
    {
        try
        {
            return matcher.matches(partitionKey.getKey(), document, stopped, analyzed);
        }
        catch (OperationStoppedException e)
        {
            throw e;
        }
        catch (AnalysisFailedException e)
        {
            noSpamLogger.error("Every $match and every sort by score on the path index {} that reads the row of {} " +
                               "fails until its document changes: an analyzer failed on it",
                               e.index(), partitionKey, e);
            throw new TextNotAnalyzedException(e.index());
        }
        catch (RuntimeException e)
        {
            leaveOut(partitionKey, e);
            return false;
        }
    }

    /**
     * @param document that matches
     * @return the position of the row in a sort, null when it has none because its document made the code fail
     */
    @Nullable
    SortPosition position(DocumentSort sort, DecoratedKey partitionKey, ByteBuffer document)
    {
        try
        {
            return sort.position(partitionKey.getKey(), partitionKey.getToken().getLongValue(), document);
        }
        catch (InvalidJsonException | RuntimeException e)
        {
            leaveOut(partitionKey, e);
            return null;
        }
    }

    private void leaveOut(DecoratedKey partitionKey, Exception e)
    {
        metrics.matchFailures.mark();
        // the message may have a value of the document
        noSpamLogger.error("A query of the JSON index {} leaves out the row of {}, on which its filter or its sort " +
                           "failed: {}", getTargetIndex().name, partitionKey, e.getClass().getName());
        logger.debug("A filter or a sort failed on a row", e);
    }

    /**
     * Tells the client of the statement, once its rows are read, which rows its answer can miss. The start of each
     * warning is a contract with the clients.
     *
     * @param lacksReceived whether a replica searched had received rows that its index lacks
     * @param lacksHinted whether only a replica that was down and waits for its hints was left for some rows
     * @param unplaced how many documents a sort left out at most, since its index cannot sort them, or since they have
     * no indexed text for a sort by score
     */
    void warnIncomplete(boolean lacksReceived, boolean lacksHinted, long unplaced)
    {
        if (!lacksReceived && !lacksHinted && unplaced == 0)
            return;
        metrics.incompleteAnswers.mark();
        String start = "The answer of the JSON index " + getTargetIndex().name + " can miss ";
        if (lacksReceived)
            warn("received", start + "rows received by an import or a repair until they are indexed");
        if (lacksHinted)
            warn("hints", start + "rows written while a replica was down, until its hints are delivered");
        if (unplaced > 0)
            warn("unplaced", start + "up to " + unplaced + (sort != null && sort.text() != null
                                                            ? " rows: their documents have no indexed text"
                                                            : " rows whose documents the sort cannot place"));
    }

    /**
     * Tells the client of the documents of a count that the index cannot decide on, and whose rows were not read.
     */
    void warnUndecided(long documents)
    {
        metrics.incompleteAnswers.mark();
        warn("undecided", "The answer of the JSON index " + getTargetIndex().name + " can be off because of " +
                          documents + " documents: the index cannot tell whether they match, and they are too many " +
                          "to be read");
    }

    /**
     * Tells the client of a sort by score that the replicas gave as many entries as they may, and that too few of their
     * rows match.
     */
    void warnTooFewEntries(int maxEntries)
    {
        metrics.incompleteAnswers.mark();
        warn("entries", "The answer of the JSON index " + getTargetIndex().name + " can miss rows with a lower " +
                        "score: a replica gives " + maxEntries + " of them at most, search_max_limit, and too few " +
                        "match");
    }

    /**
     * Tells the client of the rows of its answer whose score is that of a part of their text.
     */
    void warnCutTexts(long rows)
    {
        warn("cut", "The answer of the JSON index " + getTargetIndex().name + " has " + rows + " rows with the score " +
                    "of a part of their text: the rest, after max_analyzed_tokens, is not indexed");
    }

    /** @param cause each one of each index is logged on its own */
    private void warn(String cause, String warning)
    {
        ClientWarn.instance.warn(warning);
        String table = column.ksName + '.' + column.cfName;
        NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, table + '.' + getTargetIndex().name + ' ' + cause, 1,
                         TimeUnit.MINUTES, "{}: {}", table, warning);
    }

    /**
     * @param row null when the key has none
     * @return the text of the document, null when the row has none
     */
    @Nullable
    ByteBuffer document(@Nullable Row row, long nowInSec)
    {
        Cell<?> cell = row == null ? null : row.getCell(column);
        return cell == null || !cell.isLive(nowInSec) ? null : cell.buffer();
    }

    /**
     * @return the column of the documents
     */
    ColumnMetadata documentColumn()
    {
        return column;
    }

    /**
     * The filter took too long on one row: a timeout for the client when the coordinator tests the row, and the reason
     * of the failure when a replica does.
     */
    private static final class FilterTimeoutException extends ReadTimeoutException implements ExpectedReadFailure
    {
        private FilterTimeoutException()
        {
            super(ConsistencyLevel.ONE);
        }

        @Override
        public RequestFailureReason getReason()
        {
            return RequestFailureReason.TIMEOUT;
        }
    }

    /**
     * The text of a row cannot be split into tokens, so nothing tells whether the row matches: no replica can.
     */
    private static final class TextNotAnalyzedException extends ReadFailureException implements ExpectedReadFailure
    {
        private final String index;

        private TextNotAnalyzedException(String index)
        {
            super("An analyzer of the path index " + index + " failed on the text of a row", ConsistencyLevel.ONE, 0, 1,
                  false, Map.of(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.UNKNOWN));
            this.index = index;
        }

        @Override
        public RequestFailureReason getReason()
        {
            return RequestFailureReason.UNKNOWN;
        }

        @Override
        public String logKey()
        {
            return index;
        }

        @Override
        public boolean needsOperator()
        {
            return true;
        }
    }
}
