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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.index.json.model.PathPattern;

/**
 * The path indexes with an analyzer of a table.
 */
public final class TextIndexes
{
    public static final TextIndexes NONE = new TextIndexes(List.of());

    private final List<TextIndex> indexes;

    /**
     * @param indexes no two of them cover the same string of a document
     */
    public TextIndexes(List<TextIndex> indexes)
    {
        this.indexes = List.copyOf(indexes);
    }

    public List<TextIndex> all()
    {
        return indexes;
    }

    /**
     * Finds what a condition on words searches.
     *
     * @param list one or several paths, written as an index declares them
     * @throws IllegalArgumentException if no index has these paths, as its whole list or as one entry of it; the
     * message is that of the error
     */
    Target find(String list)
    {
        Set<PathPattern> paths = new HashSet<>();
        for (String text : PathPattern.split(list))
        {
            PathPattern path;
            try
            {
                path = PathPattern.parse(text);
            }
            catch (IllegalArgumentException e)
            {
                throw new IllegalArgumentException("The list of paths " + e.getMessage(), e);
            }
            if (!paths.add(path))
                throw new IllegalArgumentException("The list of paths has a path twice");
        }

        for (TextIndex index : indexes)
        {
            if (paths.size() == index.paths().size() && paths.containsAll(index.paths()))
                return new Target(index, TextIndex.EVERY_PATH);
            if (paths.size() == 1 && index.paths().containsAll(paths))
                return new Target(index, index.paths().indexOf(paths.iterator().next()));
        }
        throw new IllegalArgumentException(notFound(paths));
    }

    private String notFound(Set<PathPattern> paths)
    {
        List<String> covering = new ArrayList<>();
        for (TextIndex index : indexes)
        {
            for (PathPattern path : paths)
            {
                if (overlapsAny(path, index))
                {
                    covering.add(index.quotedPaths());
                    break;
                }
            }
        }
        if (covering.isEmpty())
            return "No path index with an analyzer has this path";
        return "The paths must be written as a path index with an analyzer has them, all of them or one entry: " +
               String.join(" and ", covering);
    }

    private static boolean overlapsAny(PathPattern path, TextIndex index)
    {
        for (PathPattern other : index.paths())
        {
            if (path.overlaps(other))
                return true;
        }
        return false;
    }

    static final class Target
    {
        final TextIndex index;
        /** As for {@link TextIndex#analyze}. */
        final int path;

        private Target(TextIndex index, int path)
        {
            this.index = index;
            this.path = path;
        }
    }
}
