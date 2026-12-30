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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.model.SpecialNames;

/**
 * A list of paths in an index option, see {@link Kind}. Entries are separated by commas, and each one is a
 * {@link PathPattern}. Lists are compared as sets of normalized entries.
 */
public final class PathList
{
    public static final PathList EMPTY = new PathList(Collections.emptyMap());

    /** The paths that only the option {@code path} accepts, as its only entry. */
    static final Set<String> RESERVED_PATHS = Set.of("$lexical", "$vector");

    /** By their normalized form, in the order of the option. */
    private final Map<String, PathPattern> entries;

    private PathList(Map<String, PathPattern> entries)
    {
        this.entries = entries;
    }

    /**
     * What a list accepts.
     */
    enum Kind
    {
        /**
         * {@code indexed_paths} and {@code excluded_paths}: a star alone, for every path, or entries that may also be
         * {@code _id} or a reserved field; a segment of only digits is a name or a position. An entry that no valid
         * document has, below {@code _id} or over a limit, is accepted, as in the Data API.
         */
        SCOPE,
        /** {@code sort_paths}, {@code dedicated_paths} and {@code value_paths}. */
        DECLARED,
        /**
         * {@code path}: entries that may have wildcards, or {@code $lexical} or {@code $vector} alone. How many entries
         * the path index accepts is for its kind to say.
         */
        PATH_INDEX
    }

    /**
     * @param option the name of the option, for the messages
     * @param maxPathLength the characters of the names of a path, plus one dot between two names
     * @param maxDepth the segments of a path
     * @throws InvalidRequestException if an entry is empty, not well escaped, a duplicate, over a limit, or not
     * accepted by the option
     */
    static PathList parse(String option, String value, Kind kind, int maxPathLength, int maxDepth)
    {
        // read as every path by the Data API, and as none by others
        if (kind == Kind.SCOPE && value.replace(" ", "").isEmpty())
            throw invalid(option, "is empty, which is ambiguous: omit it to index every path, or use '%s': '*' to " +
                                  "index none", IndexOptions.EXCLUDED_PATHS);

        Map<String, PathPattern> entries = new LinkedHashMap<>();
        for (String text : PathPattern.split(value))
        {
            PathPattern entry;
            try
            {
                entry = PathPattern.parse(text);
            }
            catch (IllegalArgumentException e)
            {
                throw invalid(option, "%s", e.getMessage());
            }
            check(option, entry, kind);
            if (kind != Kind.SCOPE)
                checkLimits(option, entry, maxPathLength, maxDepth);
            if (entries.put(entry.normalized(), entry) != null)
                throw invalid(option, "has the path %s twice", EscapedPaths.quote(entry.normalized()));
        }
        if (kind == Kind.SCOPE && entries.size() > 1 && entries.containsKey(PathPattern.EVERY_NAME))
            throw invalid(option, "accepts a star only as its only path");
        if (kind == Kind.PATH_INDEX && entries.size() > 1)
        {
            for (String path : entries.keySet())
            {
                if (RESERVED_PATHS.contains(path))
                    throw invalid(option, "accepts %s only as its only path", path);
            }
        }
        return new PathList(entries);
    }

    private static void check(String option, PathPattern entry, Kind kind)
    {
        String quoted = EscapedPaths.quote(entry.normalized());
        if (kind == Kind.PATH_INDEX && entry.size() == 1 && RESERVED_PATHS.contains(entry.segments().get(0)))
            return;
        String first = entry.segments().get(0);
        if (kind == Kind.SCOPE)
        {
            if (entry.hasWildcard() && entry.size() > 1)
                throw invalid(option, "accepts a star only as its only path, but has %s", quoted);
            if (first.startsWith("$") && (entry.size() > 1 || !SpecialNames.isReservedField(first)))
                throw invalid(option, "accepts no path that starts with $ but the reserved fields, and has %s", quoted);
            return;
        }
        if (entry.hasWildcard() && kind != Kind.PATH_INDEX)
            throw invalid(option, "accepts no wildcard, but has %s", quoted);
        if (first.equals(SpecialNames.ID))
            throw invalid(option, "accepts no path of _id, but has %s", quoted);
        for (int i = 0; i < entry.size(); i++)
        {
            if (entry.isWildcard(i))
                continue;
            String segment = entry.segments().get(i);
            if (EscapedPaths.isAllDigits(segment))
                throw invalid(option, "accepts no all-digit segment, but has %s", quoted);
            if (segment.startsWith("$"))
                throw invalid(option, "accepts no segment that starts with $, but has %s", quoted);
        }
    }

    private static void checkLimits(String option, PathPattern entry, int maxPathLength, int maxDepth)
    {
        if (entry.size() > maxDepth)
            throw invalid(option, "has the path %s of %d segments, more than max_depth (%d)",
                          EscapedPaths.quote(entry.normalized()), entry.size(), maxDepth);
        if (entry.length() > maxPathLength)
            throw invalid(option, "has the path %s of %d characters, more than max_path_length (%d)",
                          EscapedPaths.quote(entry.normalized()), entry.length(), maxPathLength);
    }

    private static InvalidRequestException invalid(String option, String format, Object... arguments)
    {
        return new InvalidRequestException("The option " + option + ' ' + String.format(format, arguments));
    }

    /**
     * @return the normalized entries in the order of the option
     */
    public Set<String> normalized()
    {
        return Collections.unmodifiableSet(entries.keySet());
    }

    /**
     * @return the paths in the escaped form of the expressions; a wildcard has no such form
     */
    public List<String> escaped()
    {
        List<String> paths = new ArrayList<>(entries.size());
        for (PathPattern entry : entries.values())
            paths.add(entry.escaped());
        return paths;
    }

    /**
     * @return the entries in the order of the option
     */
    List<PathPattern> entries()
    {
        return new ArrayList<>(entries.values());
    }

    /**
     * @return whether the only entry is a star, for every path
     */
    boolean isEveryPath()
    {
        return entries.size() == 1 && entries.containsKey(PathPattern.EVERY_NAME);
    }

    public boolean isEmpty()
    {
        return entries.isEmpty();
    }

    public int size()
    {
        return entries.size();
    }

    /**
     * @return the option value: the normalized entries, separated by a comma and a space
     */
    public String toOption()
    {
        return String.join(", ", entries.keySet());
    }

    /** Lists are equal when they have the same normalized entries, in any order. */
    @Override
    public boolean equals(Object o)
    {
        return o instanceof PathList && entries.keySet().equals(((PathList) o).entries.keySet());
    }

    @Override
    public int hashCode()
    {
        return entries.keySet().hashCode();
    }

    @Override
    public String toString()
    {
        return toOption();
    }
}
