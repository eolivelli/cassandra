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

package org.apache.cassandra.index.json.document;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.query.QuerySort;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The sort of a query on the documents that {@link DocumentBuilder} makes with the same settings: the order of their
 * fields, and the position that a row has in it whatever its document says.
 */
public final class DocumentSort
{
    private final DocumentSettings settings;
    /** One for each key of the sort, {@code null} for the partition key. */
    private final List<SortPath> paths;
    private final SortOrder order;

    /**
     * @param sort by paths that the documents have a sort key for
     */
    public DocumentSort(DocumentSettings settings, QuerySort sort)
    {
        this.settings = settings;
        this.paths = new ArrayList<>(sort.keys().size());
        List<SortOrder.Field> fields = new ArrayList<>(sort.keys().size());
        for (QuerySort.Key key : sort.keys())
        {
            SortPath path = key.nonce() == null ? null : new SortPath(key.nonce(), key.path());
            paths.add(path);
            fields.add(key.isDescending() ? SortOrder.Field.descending(sortKeys(path))
                                          : SortOrder.Field.ascending(sortKeys(path)));
        }
        this.order = SortOrder.of(fields);
    }

    private static FieldDescription sortKeys(@Nullable SortPath path)
    {
        return path == null ? Fields.ID_SORT_KEY : path.sortKeys;
    }

    public SortOrder order()
    {
        return order;
    }

    /**
     * @return the documents whose sort keys in the index are not those of their rows
     */
    public QueryDescription unsortedDocuments()
    {
        return isByPath() ? QueryBuilder.UNSORTED_DOCUMENTS : QueryBuilder.DOCUMENTS_WITHOUT_ID;
    }

    /**
     * @return the documents that have the sort keys of their rows: whatever a filter matches is one of these or of
     * {@link #unsortedDocuments}
     */
    public QueryDescription sortableDocuments()
    {
        return isByPath() ? QueryBuilder.SORTABLE_DOCUMENTS : QueryBuilder.DOCUMENTS_WITH_ID;
    }

    private boolean isByPath()
    {
        for (SortPath path : paths)
        {
            if (path != null)
                return true;
        }
        return false;
    }

    /**
     * Parses the whole text, whatever the limits of the documents.
     *
     * @param key the serialized partition key; its position is not changed
     * @param json the stored text; its position is not changed
     * @return the position that the document of this text has when nothing of it is cut
     */
    public SortPosition position(ByteBuffer key, long token, ByteBuffer json) throws InvalidJsonException
    {
        ObjectValue root = DocumentParser.parse(json, settings.limits.maxNumberLength, DocumentParser.UNLIMITED_VALUES,
                                                settings.indexedPaths).root();
        List<Bytes> sortKeys = new ArrayList<>(paths.size());
        for (SortPath path : paths)
            sortKeys.add(path == null ? Bytes.wrap(settings.idType.value(key).sortKey(settings.sortKeyBytes))
                                      : path.sortKey(root, settings.sortKeyBytes));
        return new SortPosition(sortKeys, token, Bytes.wrap(ByteBufferUtil.getArray(key)));
    }
}
