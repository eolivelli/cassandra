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

package org.apache.cassandra.index.json.lifecycle;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.SortPath;
import org.apache.cassandra.index.json.journal.JournalHeader;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextIndexes;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Pair;

/**
 * What a JSON index is, as the schema of its table says at one time: its frozen options and role, the vector paths of
 * the table, and the rule that the table breaks, if any. Immutable: a change of the schema makes a new one.
 */
public final class IndexView
{
    /** What an index does in its table. */
    public enum Role
    {
        /** The document index of the table, which indexes and validates the documents. */
        DOCUMENT,
        /** A document index created at once with another one of a lower id: it owns nothing and handles no write. */
        LOSING_DOCUMENT,
        /** A path index. */
        PATH,
        /** An index whose options this release cannot read. */
        UNREADABLE
    }

    private static final Logger logger = LoggerFactory.getLogger(IndexView.class);

    private final IndexMetadata metadata;
    private final Role role;
    @Nullable
    private final IndexOptions options;
    @Nullable
    private final String definitionHash;
    @Nullable
    private final ColumnMetadata column;
    private final DocumentLimits limits;
    private final PathTree vectorPaths;
    /** The nonce of the index that declares each. */
    private final Map<String, String> sortPaths;
    private final TextIndexes textIndexes;
    @Nullable
    private final String failure;

    private IndexView(IndexMetadata metadata,
                      Role role,
                      @Nullable IndexOptions options,
                      @Nullable ColumnMetadata column,
                      DocumentLimits limits,
                      PathTree vectorPaths,
                      Map<String, String> sortPaths,
                      TextIndexes textIndexes,
                      @Nullable String failure)
    {
        this.metadata = metadata;
        this.role = role;
        this.options = options;
        boolean documentIndex = options != null && options.isDocumentIndex();
        this.definitionHash = documentIndex ? JournalHeader.definitionHash(metadata.options) : null;
        this.column = column;
        this.limits = limits;
        this.vectorPaths = vectorPaths;
        this.sortPaths = sortPaths;
        this.textIndexes = textIndexes;
        this.failure = failure;
    }

    /**
     * @param index the metadata of the index, which may be newer than the table if it is being reloaded
     */
    public static IndexView of(TableMetadata table, IndexMetadata index)
    {
        TableIndexes indexes = TableIndexes.of(table);
        IndexOptions options;
        ColumnMetadata column;
        try
        {
            options = IndexOptions.read(index.options);
            column = column(table, index.options.get(IndexTarget.TARGET_OPTION_NAME));
        }
        catch (RuntimeException e)
        {
            // the schema of another node or release: the index fails, not the table
            return new IndexView(index, Role.UNREADABLE, null, null, indexes.documentLimits(), indexes.vectorPathTree(),
                                 indexes.sortPathNonces(), TextIndexes.NONE,
                                 "The options of the index cannot be read: " + TableIndexes.reason(e));
        }

        if (!options.isDocumentIndex())
            return new IndexView(index, Role.PATH, options, column, indexes.documentLimits(), indexes.vectorPathTree(),
                                 indexes.sortPathNonces(), TextIndexes.NONE, pathFailure(index, options, indexes));

        IndexMetadata document = indexes.documentIndex();
        if (document != null && !document.name.equals(index.name))
            return new IndexView(index, Role.LOSING_DOCUMENT, options, column, options.limits(),
                                 indexes.vectorPathTree(), indexes.sortPathNonces(), TextIndexes.NONE,
                                 "The table has the document index " + document.name + ", created at the same time " +
                                 "with a lower id: drop this index");

        return new IndexView(index, Role.DOCUMENT, options, column, options.limits(), indexes.vectorPathTree(),
                             indexes.sortPathNonces(), textIndexes(table, indexes),
                             TableRules.brokenRule(table, column));
    }

    /**
     * @return the indexes with an analyzer of the table that this release can make; the view of another one tells why
     */
    private static TextIndexes textIndexes(TableMetadata table, TableIndexes indexes)
    {
        List<TextIndex> made = new ArrayList<>();
        for (IndexMetadata index : indexes.textIndexes())
        {
            try
            {
                made.add(indexes.options(index).textIndex(table + "." + index.name));
            }
            catch (RuntimeException e)
            {
                logger.debug("The analyzers of the index {} cannot be made", index.name, e);
            }
        }
        return new TextIndexes(made);
    }

    /**
     * @return why a path index cannot serve: another index of the table keeps its path, or this release cannot make its
     * analyzers
     */
    @Nullable
    private static String pathFailure(IndexMetadata index, IndexOptions options, TableIndexes indexes)
    {
        if (options.hasAnalyzer())
        {
            IndexMetadata owner = indexes.textIndexWithPathOf(index);
            if (owner != null)
                return "The index " + owner.name + " of the table analyzes a value of the paths '" +
                       options.path().toOption() + "' already: drop this index";
            try
            {
                options.textIndex(index.name);
                return null;
            }
            catch (RuntimeException e)
            {
                return "The analyzers of the index cannot be made: " + TableIndexes.reason(e);
            }
        }
        if (!options.isSortable())
            return null;
        String path = options.path().normalized().iterator().next();
        IndexMetadata owner = indexes.sortPaths().get(path);
        if (owner == null)
            owner = indexes.vectorPaths().get(path);
        if (owner == null || owner.name.equals(index.name))
            return null;
        return "The path '" + path + "' belongs to the index " + owner.name + " of the table: drop this index";
    }

    private static ColumnMetadata column(TableMetadata table, @Nullable String target)
    {
        Pair<ColumnMetadata, IndexTarget.Type> parsed = target == null ? null : TargetParser.parse(table, target);
        if (parsed == null)
            throw new InvalidRequestException("the target " + target + " names no column of the table");
        return parsed.left;
    }

    public IndexMetadata metadata()
    {
        return metadata;
    }

    public Role role()
    {
        return role;
    }

    /**
     * @return the frozen options, null if this release cannot read them
     */
    @Nullable
    public IndexOptions options()
    {
        return options;
    }

    /**
     * @return the creation nonce, null if the options cannot be read
     */
    @Nullable
    public String nonce()
    {
        return options == null ? null : options.nonce();
    }

    /**
     * @return the hash of the definition of a document index, null for another index
     */
    @Nullable
    public String definitionHash()
    {
        return definitionHash;
    }

    /**
     * @return the column of the documents, null if the options cannot be read
     */
    @Nullable
    public ColumnMetadata column()
    {
        return column;
    }

    /**
     * @return the limits of the documents of the table
     */
    public DocumentLimits limits()
    {
        return limits;
    }

    /**
     * @return the paths of the vector indexes of the table, in the escaped form of the expressions
     */
    public PathTree vectorPaths()
    {
        return vectorPaths;
    }

    /**
     * @return the sort paths of the table, in the escaped form of the expressions, each with the nonce of the index
     * that declares it
     */
    public Map<String, String> sortPaths()
    {
        return sortPaths;
    }

    /**
     * @return the path indexes with an analyzer that a document index maintains, none for another index
     */
    public TextIndexes textIndexes()
    {
        return textIndexes;
    }

    /**
     * @return why the index cannot serve, or null if nothing keeps it from serving
     */
    @Nullable
    public String failure()
    {
        return failure;
    }

    /**
     * @param table of the index
     * @return the sort paths of the table, those of its path indexes included, but those kept by a vector index
     */
    List<SortPath> keptSortPaths(TableMetadata table)
    {
        List<SortPath> sortPaths = new ArrayList<>();
        for (Map.Entry<String, String> sortPath : TableIndexes.of(table).sortPathNonces().entrySet())
        {
            sortPaths.add(new SortPath(sortPath.getValue(), sortPath.getKey()));
        }
        return sortPaths;
    }

    /**
     * @param table of the index, which is its document index
     * @return the nonces of the path indexes that add fields to the documents, by their names
     */
    Map<String, String> pathIndexes(TableMetadata table)
    {
        Map<String, String> nonces = new HashMap<>();
        TableIndexes indexes = TableIndexes.of(table);
        for (IndexMetadata index : indexes.sortPaths().values())
        {
            if (!indexes.options(index).isDocumentIndex())
                nonces.put(index.name, indexes.options(index).nonce());
        }
        for (TextIndex text : textIndexes.all())
        {
            for (IndexMetadata index : indexes.textIndexes())
            {
                if (indexes.options(index).nonce().equals(text.nonce()))
                    nonces.put(index.name, text.nonce());
            }
        }
        return nonces;
    }

    /**
     * @param table of the index, which is its document index
     * @return what the definition of the index and of the table says of the documents
     */
    public DocumentSettings documentSettings(TableMetadata table)
    {
        int maxAnalyzedTokens = options().number(IndexOptions.MAX_ANALYZED_TOKENS);
        DocumentSettings.Builder builder = DocumentSettings.builder()
                                                           .limits(limits())
                                                           .maxExactBytes(options().number(IndexOptions.MAX_EXACT_BYTES))
                                                           .sortKeyBytes(options().number(IndexOptions.SORT_KEY_BYTES))
                                                           .vectorPaths(vectorPaths())
                                                           .indexedPaths(options().indexedPaths())
                                                           .valuePaths(options().valuePaths().escaped())
                                                           .sortPaths(keptSortPaths(table))
                                                           .textIndexes(textIndexes)
                                                           .maxAnalyzedTokens(maxAnalyzedTokens);
        if (table.partitionKeyColumns().size() == 1)
            builder.idType(table.partitionKeyColumns().get(0).type).idFormat(options().idFormat());
        return builder.build();
    }

    /**
     * @return whether the index is a path index that adds fields to the documents
     */
    public boolean addsFields()
    {
        return role == Role.PATH && options.laterFeature() == null && failure == null;
    }

    /**
     * @return whether the index validates and indexes the documents of the table
     */
    public boolean handlesDocuments()
    {
        return role == Role.DOCUMENT;
    }
}
