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
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;

/**
 * One entry of a list of paths: a path in the escaped form of the expressions, where {@code &.} is a dot and
 * {@code &&} an ampersand, with three more escapes: {@code &,} a comma, {@code &*} a star and {@code & } a space. A
 * segment {@code *} is a wildcard, which stands for one segment: the name of a member or a position in an array. A
 * star in a longer segment must be escaped.
 */
public final class PathPattern
{
    private static final char ESCAPE = '&';
    private static final char SEPARATOR = '.';
    private static final char ENTRY_SEPARATOR = ',';
    private static final char WILDCARD = '*';
    public static final String EVERY_NAME = String.valueOf(WILDCARD);

    private final List<String> segments;
    private final List<Boolean> wildcards;
    private final String normalized;
    @Nullable
    private final String escaped;
    private final int length;

    private PathPattern(List<String> segments, List<Boolean> wildcards)
    {
        this.segments = Collections.unmodifiableList(segments);
        this.wildcards = wildcards;
        StringBuilder text = new StringBuilder();
        int names = 0;
        int characters = 0;
        for (int i = 0; i < segments.size(); i++)
        {
            if (i > 0)
                text.append(SEPARATOR);
            if (wildcards.get(i))
            {
                text.append(WILDCARD);
                continue;
            }
            String segment = segments.get(i);
            appendEscaped(segment, text);
            names++;
            characters += segment.length();
        }
        this.normalized = text.toString();
        this.escaped = wildcards.contains(Boolean.TRUE) ? null : EscapedPaths.join(segments);
        this.length = characters + Math.max(0, names - 1);
    }

    private static void appendEscaped(String segment, StringBuilder text)
    {
        for (int i = 0; i < segment.length(); i++)
        {
            char c = segment.charAt(i);
            boolean edgeSpace = c == ' ' && (i == 0 || i == segment.length() - 1);
            if (c == ESCAPE || c == SEPARATOR || c == ENTRY_SEPARATOR || c == WILDCARD || edgeSpace)
                text.append(ESCAPE);
            text.append(c);
        }
    }

    /**
     * Splits a list at its commas.
     *
     * @return the text of each entry, to give to {@link #parse}
     */
    public static List<String> split(String list)
    {
        List<String> entries = new ArrayList<>();
        int start = 0;
        for (int i = 0; i <= list.length(); i++)
        {
            // the character after an ampersand separates no entry; a last ampersand is refused with its entry
            if (i < list.length() - 1 && list.charAt(i) == ESCAPE)
            {
                i++;
                continue;
            }
            if (i == list.length() || list.charAt(i) == ENTRY_SEPARATOR)
            {
                entries.add(list.substring(start, i));
                start = i + 1;
            }
        }
        return entries;
    }

    /**
     * @param text the spaces around it are dropped
     * @throws IllegalArgumentException if it is empty or not well escaped; the message goes on a sentence that begins
     * with what has the entry
     */
    public static PathPattern parse(String text)
    {
        int begin = 0;
        int end = text.length();
        while (begin < end && text.charAt(begin) == ' ')
            begin++;
        // a space after an ampersand is escaped: the trailing spaces stop at it
        while (end > begin && text.charAt(end - 1) == ' ' && !isEscaped(text, begin, end - 1))
            end--;
        if (begin == end)
            throw new IllegalArgumentException("has an empty entry");

        List<String> segments = new ArrayList<>();
        List<Boolean> wildcards = new ArrayList<>();
        StringBuilder segment = new StringBuilder();
        boolean unescapedStar = false;
        for (int i = begin; i <= end; i++)
        {
            if (i == end || text.charAt(i) == SEPARATOR)
            {
                String name = segment.toString();
                if (unescapedStar && !name.equals(EVERY_NAME))
                    throw new IllegalArgumentException("has a star in the segment " + EscapedPaths.quote(name) +
                                                       ": write &* for a star in a name");
                segments.add(name);
                wildcards.add(unescapedStar);
                segment.setLength(0);
                unescapedStar = false;
                continue;
            }
            char c = text.charAt(i);
            if (c == ESCAPE)
            {
                i++;
                if (i == end || !isEscapable(text.charAt(i)))
                    throw new IllegalArgumentException("has an ampersand that is not followed by . & , * or a space " +
                                                       "in " + EscapedPaths.quote(text.substring(begin, end)));
                c = text.charAt(i);
            }
            else if (c == WILDCARD)
            {
                unescapedStar = true;
            }
            segment.append(c);
        }
        return new PathPattern(segments, wildcards);
    }

    private static boolean isEscaped(String text, int begin, int position)
    {
        int ampersands = 0;
        for (int i = position - 1; i >= begin && text.charAt(i) == ESCAPE; i--)
            ampersands++;
        return ampersands % 2 == 1;
    }

    private static boolean isEscapable(char c)
    {
        return c == SEPARATOR || c == ESCAPE || c == ENTRY_SEPARATOR || c == WILDCARD || c == ' ';
    }

    public int size()
    {
        return segments.size();
    }

    /**
     * @return the names without escapes; a star for a wildcard
     */
    public List<String> segments()
    {
        return segments;
    }

    public boolean isWildcard(int position)
    {
        return wildcards.get(position);
    }

    /**
     * @return the segments before the first wildcard, all of them without one
     */
    public int namesBeforeWildcard()
    {
        int wildcard = wildcards.indexOf(Boolean.TRUE);
        return wildcard < 0 ? size() : wildcard;
    }

    public boolean hasWildcard()
    {
        return escaped == null;
    }

    /**
     * @return the entry with one way to write each path: equal ones are the same entry
     */
    public String normalized()
    {
        return normalized;
    }

    /**
     * @return the path in the escaped form of the expressions, null with a wildcard, which has no such form
     */
    @Nullable
    public String escaped()
    {
        return escaped;
    }

    /**
     * @return the characters of the names, plus one dot between two names; a wildcard counts none
     */
    public int length()
    {
        return length;
    }

    /**
     * Whether a document can have a string that {@link #visitStrings} gives for both.
     */
    public boolean overlaps(PathPattern other)
    {
        // a path has the strings of its array too, which are those of the path with one more wildcard
        return overlaps(this, size(), other, other.size())
               || wildcards.get(size() - 1) && overlaps(this, size() - 1, other, other.size())
               || other.wildcards.get(other.size() - 1) && overlaps(this, size(), other, other.size() - 1);
    }

    private static boolean overlaps(PathPattern left, int leftSize, PathPattern right, int rightSize)
    {
        if (leftSize != rightSize)
            return false;
        for (int i = 0; i < leftSize; i++)
        {
            String name = left.segments.get(i);
            String other = right.segments.get(i);
            boolean isAny = left.isWildcard(i);
            boolean isOtherAny = right.isWildcard(i);
            if (isAny || isOtherAny ? !isAny && !isUnderWildcard(name, i) || !isOtherAny && !isUnderWildcard(other, i)
                                    : !name.equals(other))
                return false;
        }
        return true;
    }

    private static boolean isUnderWildcard(String name, int depth)
    {
        return !name.startsWith("$") && (depth > 0 || !name.equals(SpecialNames.ID));
    }

    public interface StringVisitor
    {
        /**
         * @return whether to go on
         */
        boolean string(String text);
    }

    /**
     * Gives the strings of a document at the paths of this entry, in the order of the document: those that are the
     * value of a path, and the strings among the elements of an array that is one. A name matches no element of an
     * array; a wildcard matches neither {@code _id} nor a name that starts with {@code $}.
     *
     * @return false when the visitor stopped
     */
    public boolean visitStrings(ObjectValue document, StringVisitor visitor)
    {
        return visitStrings(document, 0, visitor);
    }

    /**
     * Recursive: a path has as many segments as {@code max_depth} at most.
     */
    private boolean visitStrings(JsonValue value, int depth, StringVisitor visitor)
    {
        if (depth == segments.size())
            return visitValue(value, visitor);
        if (!isWildcard(depth))
        {
            JsonValue member = value.kind() == Kind.OBJECT ? ((ObjectValue) value).get(segments.get(depth)) : null;
            return member == null || visitStrings(member, depth + 1, visitor);
        }
        if (value.kind() == Kind.OBJECT)
        {
            ObjectValue object = (ObjectValue) value;
            for (int i = 0; i < object.size(); i++)
            {
                if (isUnderWildcard(object.name(i), depth) && !visitStrings(object.value(i), depth + 1, visitor))
                    return false;
            }
        }
        else if (value.kind() == Kind.ARRAY)
        {
            ArrayValue array = (ArrayValue) value;
            for (int i = 0; i < array.size(); i++)
            {
                if (!visitStrings(array.element(i), depth + 1, visitor))
                    return false;
            }
        }
        return true;
    }

    private static boolean visitValue(JsonValue value, StringVisitor visitor)
    {
        if (value.kind() == Kind.STRING)
            return visitor.string(((TextValue) value).text());
        if (value.kind() != Kind.ARRAY)
            return true;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            JsonValue element = array.element(i);
            if (element.kind() == Kind.STRING && !visitor.string(((TextValue) element).text()))
                return false;
        }
        return true;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof PathPattern && normalized.equals(((PathPattern) other).normalized);
    }

    @Override
    public int hashCode()
    {
        return normalized.hashCode();
    }

    @Override
    public String toString()
    {
        return normalized;
    }
}
