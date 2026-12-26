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
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.QuerySort;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The custom expression of a JSON index, parsed: on the coordinator from the text of the statement, on a replica from
 * the value of the message. Its value is the one sent to the replicas, with the nonce of the document index before the
 * text. It evaluates a row with the matcher, and holds nothing that the drop of the index releases.
 */
final class JsonExpression extends RowFilter.CustomExpression
{
    private static final BooleanSupplier NEVER_STOPPED = () -> false;

    private final ByteBuffer text;
    private final String documentIndexNonce;
    private final List<String> pathIndexNonces;
    private final IdConditions ids;
    private final JsonMatcher matcher;
    private final ColumnMetadata column;
    @Nullable
    private final QuerySort sort;

    /**
     * @param value as sent to the replicas
     * @param text the text of the client, in {@code value}
     * @param documentIndexNonce of the fingerprint
     * @param pathIndexNonces of the fingerprint
     * @param column of the documents
     * @param sort {@code null} when the rows are not sorted
     */
    JsonExpression(TableMetadata table,
                   IndexMetadata index,
                   ByteBuffer value,
                   ByteBuffer text,
                   String documentIndexNonce,
                   List<String> pathIndexNonces,
                   IdConditions ids,
                   ColumnMetadata column,
                   @Nullable QuerySort sort)
    {
        super(table, index, value);
        this.text = text;
        this.documentIndexNonce = documentIndexNonce;
        this.pathIndexNonces = pathIndexNonces;
        this.ids = ids;
        this.matcher = new JsonMatcher(ids);
        this.column = column;
        this.sort = sort;
    }

    /**
     * @return the text of the client; its position must not be changed
     */
    ByteBuffer text()
    {
        return text;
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

    @Override
    public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
    {
        return matches(partitionKey, row, nowInSec, NEVER_STOPPED);
    }

    /**
     * @param row the row of the key, null when it has none
     * @param stopped as {@link JsonMatcher#matches}
     */
    boolean matches(DecoratedKey partitionKey, @Nullable Row row, long nowInSec, BooleanSupplier stopped)
    {
        return matches(partitionKey, document(row, nowInSec), stopped);
    }

    /**
     * @param document the text of the row, null when it has none
     * @param stopped as {@link JsonMatcher#matches}
     */
    boolean matches(DecoratedKey partitionKey, @Nullable ByteBuffer document, BooleanSupplier stopped)
    {
        return matcher.matches(partitionKey.getKey(), document, stopped);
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
}
