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

package org.apache.cassandra.index.json.model;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The paths of a document that an index has: every path, only those at and below some of them, or every path but those
 * at and below some of them. It is what the index has below one place of the document, the root at first, and
 * {@link #member} goes down. The elements of an array are at the path of the array.
 * <p>
 * An excluded value is treated as one that the document does not have. The partition key and the reserved fields are
 * always indexed, unless the reserved field is itself in a list of excluded paths. Immutable.
 */
public final class IndexedPaths
{
    public static final IndexedPaths EVERYTHING = new IndexedPaths(Map.of(), true);
    static final IndexedPaths NOTHING = new IndexedPaths(Map.of(), false);

    /** What is below the members that are not like the others. */
    private final Map<String, IndexedPaths> members;
    /** Whether the other members are indexed, and so is the value itself, without the members that are not. */
    private final boolean isIndexed;

    private IndexedPaths(Map<String, IndexedPaths> members, boolean isIndexed)
    {
        this.members = members;
        this.isIndexed = isIndexed;
    }

    /**
     * @param escapedPaths paths in the form of {@link EscapedPaths}; one of the others covers those below it. A segment
     * of only digits is the name of a member or a position
     */
    public static IndexedPaths only(Collection<String> escapedPaths)
    {
        IndexedPaths root = new IndexedPaths(new HashMap<>(), false);
        for (String reserved : SpecialNames.reservedFields())
            root.members.put(reserved, EVERYTHING);
        return root.with(escapedPaths, EVERYTHING);
    }

    /**
     * @param escapedPaths as those of {@link #only}
     */
    public static IndexedPaths allBut(Collection<String> escapedPaths)
    {
        return new IndexedPaths(new HashMap<>(), true).with(escapedPaths, NOTHING);
    }

    /**
     * Adds the paths to the root of a tree that is being made.
     */
    private IndexedPaths with(Collection<String> escapedPaths, IndexedPaths leaf)
    {
        for (String path : escapedPaths)
        {
            List<String> segments = EscapedPaths.split(path);
            if (segments.isEmpty())
                throw new IllegalArgumentException("The root is not allowed in a set of paths");

            if (isBelowExtendedValue(segments))
                continue;

            IndexedPaths node = this;
            int last = segments.size() - 1;
            for (int i = 0; i < last && node != leaf; i++)
            {
                node = node.members.computeIfAbsent(segments.get(i),
                                                    name -> new IndexedPaths(new HashMap<>(), isIndexed));
            }
            if (node != leaf)
                node.members.put(segments.get(last), leaf);
        }
        // wherever it is in the document, a member with this name at the root is the partition key
        members.put(SpecialNames.ID, EVERYTHING);
        return this;
    }

    /**
     * @return whether the path goes through a member of an extended value, which is not an object: no document has it
     */
    private static boolean isBelowExtendedValue(List<String> segments)
    {
        for (int i = 1; i < segments.size(); i++)
        {
            if (segments.get(i).startsWith("$"))
                return true;
        }
        return false;
    }

    /**
     * @return what is indexed of the value of the member
     */
    IndexedPaths member(String name)
    {
        IndexedPaths member = members.get(name);
        if (member != null)
            return member;
        return isIndexed ? EVERYTHING : NOTHING;
    }

    /**
     * @return what is indexed of an array that is here. One with an indexed position is indexed as a whole: a filter on
     * the position compares all that is there
     */
    IndexedPaths ofArray()
    {
        if (isIndexed)
            return this;
        for (String name : members.keySet())
        {
            if (EscapedPaths.arrayPosition(name) >= 0)
                return EVERYTHING;
        }
        return NOTHING;
    }

    /**
     * @return whether a value here is indexed; members of it can still be excluded. When it is not, an object can have
     * indexed members
     */
    boolean isIndexed()
    {
        return isIndexed;
    }

    /**
     * Finds what a query can address with a path. A position in an array and the name of a member are written alike, so
     * a path that is excluded in one of its readings is refused: the query would miss what it asks for. In a list of
     * indexed paths a position must be in the list as it is in the query.
     *
     * @param segments of a path of a query, without escapes
     * @return what is indexed there, in each reading of the path, or none if the path is not indexed
     */
    public List<IndexedPaths> find(List<String> segments)
    {
        List<IndexedPaths> found = List.of(this);
        for (int i = 0; i < segments.size(); i++)
        {
            String segment = segments.get(i);
            boolean isPosition = i > 0 && EscapedPaths.arrayPosition(segment) >= 0;
            List<IndexedPaths> next = new ArrayList<>(2);
            for (IndexedPaths node : found)
            {
                addOnce(next, node.member(segment));
                if (isPosition && node.isIndexed)
                    addOnce(next, node);
            }
            if (next.contains(NOTHING))
                return List.of();
            found = next;
        }
        for (IndexedPaths node : found)
        {
            if (!node.isIndexed)
                return List.of();
        }
        return found;
    }

    /** How much of what a pattern covers is indexed. */
    public enum Coverage
    {
        NOTHING,
        PART,
        EVERYTHING
    }

    /**
     * @return how much is indexed of the values that a document can have at the paths of the pattern
     */
    public Coverage coverage(PathPattern pattern)
    {
        return coverage(pattern, 0);
    }

    /** Recursive: a path has as many segments as {@code max_depth} at most. */
    private Coverage coverage(PathPattern pattern, int depth)
    {
        if (members.isEmpty() || depth == pattern.size())
            return isIndexed ? Coverage.EVERYTHING : Coverage.NOTHING;
        if (!pattern.isWildcard(depth))
            return member(pattern.segments().get(depth)).coverage(pattern, depth + 1);
        Coverage coverage = isIndexed ? Coverage.EVERYTHING : Coverage.NOTHING;
        for (Map.Entry<String, IndexedPaths> member : members.entrySet())
        {
            if (PathPattern.isUnderWildcard(member.getKey(), depth)
                && member.getValue().coverage(pattern, depth + 1) != coverage)
                return Coverage.PART;
        }
        return coverage;
    }

    private static void addOnce(List<IndexedPaths> nodes, IndexedPaths node)
    {
        if (!nodes.contains(node))
            nodes.add(node);
    }

    /**
     * @param readings what {@link #find} gives for the path of the value, or this method for a value around it
     * @return what is indexed of a member of a value of a query, or none if the member is not indexed
     */
    public static List<IndexedPaths> member(List<IndexedPaths> readings, String name)
    {
        List<IndexedPaths> members = new ArrayList<>(readings.size());
        for (IndexedPaths node : readings)
        {
            IndexedPaths member = node.member(name);
            if (!member.isIndexed)
                return List.of();
            members.add(member);
        }
        return members;
    }

    /**
     * @return whether the path is one of an object that only leads to indexed members: it has no value of its own
     */
    public boolean isOnTheWay(ValuePath path)
    {
        return !isIndexed && !path.isRoot() && !find(this, path).isIndexed;
    }

    private static IndexedPaths find(IndexedPaths root, ValuePath path)
    {
        return path.isRoot() ? root : find(root, path.parent()).member(path.segment());
    }
}
