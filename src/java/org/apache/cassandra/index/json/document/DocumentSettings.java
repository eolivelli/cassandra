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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.index.json.query.IdType;

/**
 * What the definition of the indexes of a table says about the content of a document. The ranges of the values are
 * checked when an index is created.
 */
public final class DocumentSettings
{
    final DocumentLimits limits;
    final int maxExactBytes;
    final int sortKeyBytes;
    /** {@code null} when the partition key has several columns. */
    @Nullable
    final IdType idType;
    final PathTree vectorPaths;
    final IndexedPaths indexedPaths;
    /** Of the objects whose members have terms of their values, in the form of {@link EscapedPaths}. */
    final Set<String> valuePaths;
    final List<SortPath> sortPaths;
    final List<String> vectorIndexes;
    /** Of a document without a vector: a value for each of {@link #vectorIndexes}, in the same order. */
    final List<FieldValue> noVectors;

    private DocumentSettings(Builder builder)
    {
        limits = builder.limits;
        maxExactBytes = builder.maxExactBytes;
        sortKeyBytes = builder.sortKeyBytes;
        // the same limit as for the numbers of the text, so that a key and a literal are read alike
        idType = builder.idType == null ? null : new IdType(builder.idType, limits.maxNumberLength,
                                                                builder.idFormat);
        vectorPaths = builder.vectorPaths;
        indexedPaths = builder.indexedPaths;
        valuePaths = Set.copyOf(builder.valuePaths);
        sortPaths = List.copyOf(builder.sortPaths);
        vectorIndexes = List.copyOf(builder.vectorIndexes);
        List<FieldValue> values = new ArrayList<>(vectorIndexes.size());
        for (String nonce : vectorIndexes)
            values.add(PathIndexValues.noVector(nonce));
        noVectors = List.copyOf(values);
    }

    /**
     * @param earlier other settings of the same index
     * @return the documents without the sort key of a path that both settings have, which is one of a path added after
     * they were made; null when the settings have no path in common
     */
    @Nullable
    public QueryDescription documentsWithoutSortKeys(DocumentSettings earlier)
    {
        Set<FieldDescription> earlierKeys = new HashSet<>();
        for (SortPath path : earlier.sortPaths)
            earlierKeys.add(path.sortKeys);
        List<QueryDescription> withSortKeys = new ArrayList<>(sortPaths.size());
        for (SortPath path : sortPaths)
        {
            if (earlierKeys.contains(path.sortKeys))
                withSortKeys.add(QueryDescription.termRange(path.sortKeys, null, false, null, false));
        }
        return withSortKeys.isEmpty() ? null : QueryDescription.andNot(QueryDescription.marked(Fields.DOCUMENT),
                                                                       QueryDescription.and(withSortKeys));
    }

    /**
     * @return a builder that starts from the default of every setting: no {@code _id}, no vector and no sort
     */
    public static Builder builder()
    {
        return new Builder();
    }

    public static final class Builder
    {
        private DocumentLimits limits = DocumentLimits.builder().build();
        private int maxExactBytes = 1024;
        private int sortKeyBytes = 256;
        @Nullable
        private AbstractType<?> idType;
        private IdFormat idFormat = IdFormat.CQL;
        private PathTree vectorPaths = PathTree.EMPTY;
        private IndexedPaths indexedPaths = IndexedPaths.EVERYTHING;
        private Collection<String> valuePaths = List.of();
        private List<SortPath> sortPaths = List.of();
        private List<String> vectorIndexes = List.of();

        private Builder()
        {
        }

        public Builder limits(DocumentLimits limits)
        {
            this.limits = limits;
            return this;
        }

        /** The bytes of a string in a term. */
        public Builder maxExactBytes(int bytes)
        {
            maxExactBytes = bytes;
            return this;
        }

        /** The bytes of a string in a sort key. */
        public Builder sortKeyBytes(int bytes)
        {
            sortKeyBytes = bytes;
            return this;
        }

        /** The type of the partition key; not given when the key has several columns. */
        public Builder idType(AbstractType<?> type)
        {
            idType = type;
            return this;
        }

        /** What the partition key holds, when it has one column. */
        public Builder idFormat(IdFormat format)
        {
            idFormat = format;
            return this;
        }

        /** The paths of all the vector indexes of the schema, those that are not maintained included. */
        public Builder vectorPaths(PathTree paths)
        {
            vectorPaths = paths;
            return this;
        }

        /** The paths that are indexed; the sort paths and the value paths are among them. */
        public Builder indexedPaths(IndexedPaths paths)
        {
            indexedPaths = paths;
            return this;
        }

        public Builder valuePaths(Collection<String> escapedPaths)
        {
            valuePaths = escapedPaths;
            return this;
        }

        public Builder sortPaths(List<SortPath> paths)
        {
            sortPaths = paths;
            return this;
        }

        /** The nonces of the vector indexes that are maintained: every document has the vector id of each. */
        public Builder vectorIndexes(List<String> nonces)
        {
            vectorIndexes = nonces;
            return this;
        }

        /**
         * @throws IllegalArgumentException if a sort path is the path of a vector index
         */
        public DocumentSettings build()
        {
            for (SortPath path : sortPaths)
            {
                if (path.isIn(vectorPaths))
                    throw new IllegalArgumentException("A sort path cannot be the path of a vector index: " +
                                                       EscapedPaths.quote(path.path()));
            }
            return new DocumentSettings(this);
        }
    }
}
