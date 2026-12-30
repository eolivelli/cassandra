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

package org.apache.cassandra.index.json.query;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The order that a query asks for, by paths that the indexes of the table declare as sort paths or by {@code _id}, and
 * where its page starts in it; or by the score of a text, which has one page. Documents with equal keys or scores are
 * in the order of their token, then of their partition key, both ascending.
 */
public final class QuerySort
{
    private final List<Key> keys;
    private final long skip;
    @Nullable
    private final SortCursor after;
    @Nullable
    private final TextQuery text;

    private QuerySort(List<Key> keys, long skip, @Nullable SortCursor after, @Nullable TextQuery text)
    {
        this.keys = Collections.unmodifiableList(keys);
        this.skip = skip;
        this.after = after;
        this.text = text;
    }

    /**
     * @param sortPaths the sort paths of the table, in the form of {@link EscapedPaths}, each with the nonce of the
     * index that declares it
     * @param sortKeyBytes the bytes of a string that are compared
     * @param idFormat of the partition key
     * @return {@code null} when the expression has no sort
     * @throws InvalidExpressionException if a path is not a sort path, the keys of the table have no order, or the
     * cursor is not one of this sort
     */
    @Nullable
    public static QuerySort of(QueryExpression expression,
                               TableMetadata table,
                               Map<String, String> sortPaths,
                               int sortKeyBytes,
                               IdFormat idFormat) throws InvalidExpressionException
    {
        Sort sort = expression.sort();
        if (sort == null)
            return null;
        if (sort.keys.get(0).text != null)
            return new QuerySort(List.of(), 0, null, sort.keys.get(0).text);

        KeyLiterals literals = new KeyLiterals(table, expression.maxNumberLength(), idFormat);
        List<Key> keys = new ArrayList<>(sort.keys.size());
        for (Sort.Key key : sort.keys)
        {
            String nonce = sortPaths.get(key.path);
            if (key.isId)
                literals.id(key.position).checkOrdered(key.position);
            else if (nonce == null)
                throw InvalidExpressionException.at(key.position, "Not a sort path of the table");
            keys.add(new Key(key.path, key.isId ? null : nonce, key.isDescending));
        }
        SortCursor after = sort.after == null ? null : SortCursor.of(sort, literals, sortKeyBytes);
        return new QuerySort(keys, sort.skip, after, null);
    }

    /**
     * @return the text whose score is the order, the highest first, or {@code null} for a sort by paths
     */
    @Nullable
    public TextQuery text()
    {
        return text;
    }

    /**
     * @return the keys in the order in which they are compared, at least one; none with a {@link #text}
     */
    public List<Key> keys()
    {
        return keys;
    }

    /**
     * @return how many of the first documents are left out, a number that nothing has bounded yet; 0 with a cursor
     */
    public long skip()
    {
        return skip;
    }

    /**
     * @return the position after which the page starts, or {@code null} for the first one
     */
    @Nullable
    public SortCursor after()
    {
        return after;
    }

    /**
     * @return the nonces of the indexes that declare the paths or analyze the text, in ascending order
     */
    public Set<String> nonces()
    {
        Set<String> nonces = new TreeSet<>();
        if (text != null)
            nonces.add(text.index().nonce());
        for (Key key : keys)
        {
            if (key.nonce != null)
                nonces.add(key.nonce);
        }
        return nonces;
    }

    /**
     * @return whether a key is {@code _id}
     */
    public boolean usesId()
    {
        for (Key key : keys)
        {
            if (key.nonce == null)
                return true;
        }
        return false;
    }

    /**
     * A sort path, or {@code _id}.
     */
    public static final class Key
    {
        private final String path;
        @Nullable
        private final String nonce;
        private final boolean isDescending;

        private Key(String path, @Nullable String nonce, boolean isDescending)
        {
            this.path = path;
            this.nonce = nonce;
            this.isDescending = isDescending;
        }

        /**
         * @return the path in the form of {@link EscapedPaths}
         */
        public String path()
        {
            return path;
        }

        /**
         * @return the nonce of the index that declares the path, or {@code null} for {@code _id}
         */
        @Nullable
        public String nonce()
        {
            return nonce;
        }

        public boolean isDescending()
        {
            return isDescending;
        }
    }
}
