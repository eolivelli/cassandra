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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.index.json.journal.IndexDefinition;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The JSON indexes of a table, and what follows from all of them: which one is the document index, the sort paths
 * and the vector paths. Of two indexes that conflict, the one with the lowest id wins, so that every node decides
 * alike.
 */
public final class TableIndexes
{
    /** The class of the JSON index, which this package cannot name without depending on the wiring classes. */
    public static final String JSON_INDEX_CLASS = "org.apache.cassandra.index.json.JsonIndex";

    /** The definitions of the JSON indexes of a table, as the journal writes them, are at most this many bytes. */
    public static final long MAX_DEFINITIONS_BYTES = 256 << 10;

    private final Map<IndexMetadata, IndexOptions> indexes = new LinkedHashMap<>();
    /** The JSON indexes whose options this release cannot read, with the reason. */
    private final Map<IndexMetadata, String> unreadable = new LinkedHashMap<>();
    @Nullable
    private final IndexMetadata documentIndex;
    /** The sort paths with the index that declares each, in the normalized form of the options. */
    private final Map<String, IndexMetadata> sortPaths = new LinkedHashMap<>();
    /** The vector paths with their index. */
    private final Map<String, IndexMetadata> vectorPaths = new LinkedHashMap<>();
    /** The indexes with an analyzer that keep their paths, by id. */
    private final List<IndexMetadata> textIndexes = new ArrayList<>();
    /** The other indexes with an analyzer, with one that has a path of theirs. */
    private final Map<IndexMetadata, IndexMetadata> overlappingTextIndexes = new HashMap<>();
    /** The escaped form of each vector path. */
    private final Map<String, String> escapedVectorPaths = new HashMap<>();

    private TableIndexes(Iterable<IndexMetadata> all)
    {
        IndexMetadata document = null;
        for (IndexMetadata index : all)
        {
            if (!isJsonIndex(index))
                continue;
            try
            {
                IndexOptions options = IndexOptions.read(index.options);
                indexes.put(index, options);
                if (options.isDocumentIndex() && (document == null || isLower(index, document)))
                    document = index;
            }
            catch (RuntimeException e)
            {
                // the schema of another node or release: whatever fails here makes the index unreadable, not the table
                unreadable.put(index, reason(e));
            }
        }
        documentIndex = document;

        if (document != null)
        {
            for (String path : indexes.get(document).sortPaths().normalized())
                sortPaths.put(path, document);
        }
        for (Map.Entry<IndexMetadata, IndexOptions> entry : indexes.entrySet())
        {
            IndexOptions options = entry.getValue();
            if (!options.isSortable() && !options.isVectorIndex())
                continue;
            // a sortable path index and a vector index have one path
            String path = options.path().normalized().iterator().next();
            if (options.isSortable())
                keepLowest(sortPaths, path, entry.getKey());
            if (options.isVectorIndex())
            {
                keepLowest(vectorPaths, path, entry.getKey());
                escapedVectorPaths.put(path, options.path().escaped().get(0));
            }
        }
        // a path is not both a sort path and a vector path: the index with the lowest id keeps it
        for (String path : new ArrayList<>(sortPaths.keySet()))
        {
            IndexMetadata vector = vectorPaths.get(path);
            if (vector == null)
                continue;
            if (isLower(vector, sortPaths.get(path)))
                sortPaths.remove(path);
            else
                vectorPaths.remove(path);
        }
        keepTextIndexes();
    }

    /** Of two indexes that would analyze the same value the one with the lowest id does. */
    private void keepTextIndexes()
    {
        List<IndexMetadata> analyzers = new ArrayList<>();
        for (Map.Entry<IndexMetadata, IndexOptions> entry : indexes.entrySet())
        {
            if (entry.getValue().hasAnalyzer())
                analyzers.add(entry.getKey());
        }
        analyzers.sort(Comparator.comparing(index -> index.id));
        for (IndexMetadata index : analyzers)
        {
            IndexMetadata kept = overlapping(options(index).path());
            if (kept == null)
                textIndexes.add(index);
            else
                overlappingTextIndexes.put(index, kept);
        }
    }

    /**
     * @param paths of an index with an analyzer
     * @return the first of {@link #textIndexes()} that has a value of these paths too, null for none
     */
    @Nullable
    private IndexMetadata overlapping(PathList paths)
    {
        for (IndexMetadata index : textIndexes)
        {
            if (overlap(options(index).path(), paths))
                return index;
        }
        return null;
    }

    /**
     * @param paths of an index with an analyzer that is to be created
     * @return an index that has a value of these paths too, one that lost its own to another index included: it gets
     * them back when that one is dropped. Null for none
     */
    @Nullable
    IndexMetadata withPathOf(PathList paths)
    {
        for (Map.Entry<IndexMetadata, IndexOptions> entry : indexes.entrySet())
        {
            if (entry.getValue().hasAnalyzer() && overlap(entry.getValue().path(), paths))
                return entry.getKey();
        }
        return null;
    }

    private static boolean overlap(PathList paths, PathList others)
    {
        for (PathPattern path : paths.entries())
        {
            for (PathPattern other : others.entries())
            {
                if (path.overlaps(other))
                    return true;
            }
        }
        return false;
    }

    /**
     * @return the message of a failure to read the definition of an index
     */
    static String reason(RuntimeException e)
    {
        return e instanceof RequestValidationException ? e.getMessage() : e.toString();
    }

    /**
     * @return the JSON indexes of the table
     */
    public static TableIndexes of(TableMetadata table)
    {
        return new TableIndexes(table.indexes);
    }

    /**
     * @return the JSON indexes of the table and another one, which is not in it yet
     */
    public static TableIndexes with(TableMetadata table, IndexMetadata added)
    {
        List<IndexMetadata> all = new ArrayList<>();
        for (IndexMetadata index : table.indexes)
            all.add(index);
        all.add(added);
        return new TableIndexes(all);
    }

    public static boolean isJsonIndex(IndexMetadata index)
    {
        return index.isCustom() && JSON_INDEX_CLASS.equals(index.getIndexClassName());
    }

    private static boolean isLower(IndexMetadata index, IndexMetadata other)
    {
        return index.id.compareTo(other.id) < 0;
    }

    private static void keepLowest(Map<String, IndexMetadata> owners, String path, IndexMetadata index)
    {
        IndexMetadata owner = owners.get(path);
        if (owner == null || isLower(index, owner))
            owners.put(path, index);
    }

    /**
     * @return the document index of the table: of several, the one with the lowest id
     */
    @Nullable
    public IndexMetadata documentIndex()
    {
        return documentIndex;
    }

    public boolean hasDocumentIndex()
    {
        return documentIndex != null;
    }

    /**
     * @return the options of a JSON index of the table, null if it has none that this release reads
     */
    @Nullable
    public IndexOptions options(IndexMetadata index)
    {
        return indexes.get(index);
    }

    /**
     * @return why this release cannot read the options of the index, or null if it can
     */
    @Nullable
    public String unreadable(IndexMetadata index)
    {
        return unreadable.get(index);
    }

    /**
     * @return the path indexes of the table
     */
    public List<IndexMetadata> pathIndexes()
    {
        List<IndexMetadata> paths = new ArrayList<>();
        for (Map.Entry<IndexMetadata, IndexOptions> entry : indexes.entrySet())
        {
            if (!entry.getValue().isDocumentIndex())
                paths.add(entry.getKey());
        }
        return paths;
    }

    /**
     * @return the limits of the documents of the table: those of its document index, the defaults if it has none
     */
    public DocumentLimits documentLimits()
    {
        return documentIndex == null ? DocumentLimits.builder().build() : indexes.get(documentIndex).limits();
    }

    /**
     * @return the sort paths of the table, in the normalized form of the options, each with the index that makes it one
     */
    public Map<String, IndexMetadata> sortPaths()
    {
        return Collections.unmodifiableMap(sortPaths);
    }

    /**
     * @return {@link #sortPaths()} in the escaped form of the expressions, each with the nonce of the index that makes
     * it one
     */
    public Map<String, String> sortPathNonces()
    {
        Map<String, String> nonces = new LinkedHashMap<>();
        for (Map.Entry<String, IndexMetadata> sortPath : sortPaths.entrySet())
        {
            IndexOptions options = indexes.get(sortPath.getValue());
            PathList declared = options.isDocumentIndex() ? options.sortPaths() : options.path();
            int position = new ArrayList<>(declared.normalized()).indexOf(sortPath.getKey());
            nonces.put(declared.escaped().get(position), options.nonce());
        }
        return Collections.unmodifiableMap(nonces);
    }

    /**
     * @return the paths of the vector indexes of the table, those that this release does not support included, but
     * those of the indexes that lost the path to a sort path
     */
    public Map<String, IndexMetadata> vectorPaths()
    {
        return Collections.unmodifiableMap(vectorPaths);
    }

    /**
     * @return the path indexes with an analyzer that analyze the text of their paths: no two have a value in common
     */
    public List<IndexMetadata> textIndexes()
    {
        return Collections.unmodifiableList(textIndexes);
    }

    /**
     * @return the index that keeps a path of an index with an analyzer, which then analyzes nothing; null for one of
     * {@link #textIndexes()} and for another index
     */
    @Nullable
    IndexMetadata textIndexWithPathOf(IndexMetadata index)
    {
        return overlappingTextIndexes.get(index);
    }

    /**
     * @return {@link #vectorPaths()} in the escaped form of the expressions, as the documents need them
     */
    public PathTree vectorPathTree()
    {
        List<String> escaped = new ArrayList<>();
        for (String path : vectorPaths.keySet())
            escaped.add(escapedVectorPaths.get(path));
        return PathTree.of(escaped);
    }

    /**
     * @return the bytes of the definitions of the JSON indexes of the table, as the journal writes them
     */
    public long definitionsBytes()
    {
        long bytes = 0;
        for (IndexMetadata index : indexes.keySet())
            bytes += IndexDefinition.serializedSize(index.name, index.options);
        for (IndexMetadata index : unreadable.keySet())
            bytes += IndexDefinition.serializedSize(index.name, index.options);
        return bytes;
    }
}
