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
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextIndexes;
import org.apache.cassandra.index.json.space.ParseBounds;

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
    final TextIndexes textIndexes;
    /** What the path indexes add to a document. */
    final PathIndexer pathIndexer;
    private final int maxAnalyzedTokens;
    /** Of every document of a valid text: its place in {@link Fields#ANALYZED} for each of {@link #textIndexes}. */
    final List<FieldValue> analyzedMarks;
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
        textIndexes = builder.textIndexes;
        maxAnalyzedTokens = builder.maxAnalyzedTokens;
        pathIndexer = textIndexes.all().isEmpty() ? PathIndexer.NONE
                                                  : new TextIndexer(textIndexes.all(), maxAnalyzedTokens);
        List<FieldValue> marks = new ArrayList<>(textIndexes.all().size());
        for (TextIndex index : textIndexes.all())
            marks.add(FieldValue.ofBytes(Fields.ANALYZED, analyzedMark(index.nonce())));
        analyzedMarks = List.copyOf(marks);
        List<FieldValue> values = new ArrayList<>(vectorIndexes.size());
        for (String nonce : vectorIndexes)
            values.add(PathIndexValues.noVector(nonce));
        noVectors = List.copyOf(values);
    }

    /**
     * @param textBytes the bytes of the text of a document
     * @return the most bytes of heap that its analysis for all the path indexes takes
     */
    public long analysisBound(long textBytes)
    {
        return analysisBound(textBytes, textIndexes.all(), maxAnalyzedTokens);
    }

    /**
     * As {@link #analysisBound(long)}, for other indexes.
     *
     * @param maxAnalyzedTokens of a document in each of them
     */
    public static long analysisBound(long textBytes, List<TextIndex> indexes, int maxAnalyzedTokens)
    {
        long buffers = 0;
        long tokens = 0;
        for (TextIndex index : indexes)
        {
            // one analysis follows the other
            buffers = Math.max(buffers, index.bufferBytes(textBytes));
            tokens += ParseBounds.NODE.tokens(textBytes, index.expansion(), maxAnalyzedTokens,
                                              index.paths().size() > 1);
        }
        return buffers + tokens;
    }

    /**
     * @return the documents whose text at the paths of an index was cut, null when there is no index with an analyzer
     */
    @Nullable
    public QueryDescription documentsWithAnalysisCuts()
    {
        List<Bytes> cuts = new ArrayList<>(textIndexes.all().size());
        for (TextIndex index : textIndexes.all())
            cuts.add(analysisCut(index.nonce()));
        return cuts.isEmpty() ? null : QueryDescription.terms(Fields.CUTS, cuts);
    }

    /**
     * @param earlier other settings of the same index
     * @return the documents that may lack what a path index that both settings have adds to them, which were made
     * before the index was added: those without the sort key of a path, or without the mark of an index with an
     * analyzer. Null when the settings have no path index and no sort path in common
     */
    @Nullable
    public QueryDescription documentsWithoutPathFields(DocumentSettings earlier)
    {
        List<QueryDescription> lacking = new ArrayList<>();
        Set<FieldDescription> earlierKeys = new HashSet<>();
        for (SortPath path : earlier.sortPaths)
            earlierKeys.add(path.sortKeys);
        List<QueryDescription> withSortKeys = new ArrayList<>(sortPaths.size());
        for (SortPath path : sortPaths)
        {
            if (earlierKeys.contains(path.sortKeys))
                withSortKeys.add(QueryDescription.termRange(path.sortKeys, null, false, null, false));
        }
        if (!withSortKeys.isEmpty())
            lacking.add(QueryDescription.andNot(QueryDescription.marked(Fields.DOCUMENT),
                                                QueryDescription.and(withSortKeys)));

        Set<String> earlierIndexes = new HashSet<>();
        for (TextIndex index : earlier.textIndexes.all())
            earlierIndexes.add(index.nonce());
        for (TextIndex index : textIndexes.all())
        {
            if (earlierIndexes.contains(index.nonce()))
                lacking.add(QueryDescription.andNot(QueryDescription.marked(Fields.DOCUMENT),
                                                    QueryDescription.term(Fields.ANALYZED,
                                                                          analyzedMark(index.nonce()))));
        }
        return lacking.isEmpty() ? null : lacking.size() == 1 ? lacking.get(0) : QueryDescription.or(lacking);
    }

    private static Bytes analyzedMark(String nonce)
    {
        return Bytes.wrap(Encodings.nonceTerm(nonce));
    }

    /** @return the mark of a document of which the index with this nonce has not all the tokens */
    static Bytes analysisCut(String nonce)
    {
        return Bytes.wrap(Encodings.analysisCutTerm(nonce));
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
        private TextIndexes textIndexes = TextIndexes.NONE;
        private int maxAnalyzedTokens = 10_000;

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

        /** The path indexes with an analyzer that are maintained. */
        public Builder textIndexes(TextIndexes indexes)
        {
            textIndexes = indexes;
            return this;
        }

        /** The tokens of a document in each of the text indexes. */
        public Builder maxAnalyzedTokens(int tokens)
        {
            maxAnalyzedTokens = tokens;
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
