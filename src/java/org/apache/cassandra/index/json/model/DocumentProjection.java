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

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.google.common.primitives.Ints;
import org.agrona.collections.IntArrayList;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Which part of a document a client wants, with the meaning of a projection of the Data API: either the paths to
 * include, <code>{"a": 1, "b.c": 1}</code>, or those to leave out, <code>{"a": 0}</code>, and arrays to slice,
 * <code>{"a": {"$slice": 2}}</code>.
 * <p>
 * At the top level {@code _id} is included unless it is left out by name, and the reserved fields only when they are
 * included by name; these four do not decide whether the projection includes or leaves out. <code>{"*": 1}</code> is
 * the whole document and <code>{"*": 0}</code> an empty object.
 * <p>
 * A path applies to every element of an array on its way, and a segment is always the name of a member, also when it
 * is a number. A value on the way that is neither an object nor an array is kept. Immutable.
 */
public final class DocumentProjection
{
    private static final String EVERYTHING = "*";
    private static final String SLICE = "$slice";
    /** As of a query expression. It also bounds what a projection in a column costs for each row. */
    public static final int MAX_BYTES = 65_535;
    private static final int MAX_SLICE_NUMBER_LENGTH = 100;

    private final Node root;
    /** What is kept of a member that no path names. */
    private final Node others;

    private DocumentProjection(Node root, Node others)
    {
        this.root = root;
        this.others = others;
    }

    /**
     * @param utf8 the JSON of the projection; its position is not changed
     */
    public static DocumentProjection parse(ByteBuffer utf8) throws InvalidJsonException
    {
        if (utf8.remaining() > MAX_BYTES)
            throw new InvalidJsonException("The text has " + utf8.remaining() + " bytes, more than " + MAX_BYTES);
        // the numbers are read from their text, which is exact
        ParsedDocument parsed = DocumentParser.parseExpression(utf8, 0);
        if (parsed.duplicateMember() != null)
            throw InvalidJsonException.at(parsed.duplicateMember(), "Duplicate member name");

        ObjectValue root = parsed.root();
        if (root.size() == 1 && root.name(0).equals(EVERYTHING))
        {
            boolean isIncluded = isIncluded(root.value(0), ValuePath.ROOT.member(EVERYTHING));
            return new DocumentProjection(Node.branch(), isIncluded ? Node.KEPT : Node.LEFT_OUT);
        }
        return new Builder().build(root);
    }

    private static boolean isIncluded(JsonValue value, ValuePath position) throws InvalidJsonException
    {
        if (value.kind() == Kind.BOOLEAN)
            return ((BooleanValue) value).value();
        if (value.kind() != Kind.NUMBER)
            throw InvalidJsonException.at(position.escaped(), "The value is neither a number nor a boolean");
        return !isZero(((NumberValue) value).text());
    }

    /**
     * Exact for every number of JSON, also one that no {@code double} can hold.
     */
    private static boolean isZero(String number)
    {
        for (int i = 0; i < number.length(); i++)
        {
            char c = number.charAt(i);
            if (c == 'e' || c == 'E')
                return true;
            if (c >= '1' && c <= '9')
                return false;
        }
        return true;
    }

    /**
     * Copies the part of the document that is wanted: without the white space between the values, and otherwise as it
     * is written, with the same order of the members, numbers and escapes. A member that is there twice is copied
     * twice. The whole text is checked, also what is left out.
     * <p>
     * Time and memory are proportional to the text, and nothing is recursive.
     *
     * @param utf8 the document, an object; its position is not changed
     */
    public ByteBuffer apply(ByteBuffer utf8) throws InvalidJsonException
    {
        CharBuffer text = DocumentParser.decode(utf8);
        try (JsonParser parser = DocumentParser.FACTORY.createParser(text.array(), text.arrayOffset(), text.length()))
        {
            DocumentParser.startRoot(parser);
            String projected = new Copy(parser, text.array(), others).copyRoot(root);
            DocumentParser.endRoot(parser);
            return ByteBufferUtil.bytes(projected);
        }
        catch (IOException e)
        {
            throw DocumentParser.invalid(e);
        }
    }

    /**
     * What is kept of one value: everything, nothing, a slice of an array, or what the members say. The nodes make a
     * tree that is only changed while a projection is parsed.
     */
    private static final class Node
    {
        private static final Node KEPT = new Node(null, null);
        private static final Node LEFT_OUT = new Node(null, null);

        /** {@code null} for a leaf. */
        @Nullable
        private final Map<String, Node> members;
        @Nullable
        private final Slice slice;

        private Node(@Nullable Map<String, Node> members, @Nullable Slice slice)
        {
            this.members = members;
            this.slice = slice;
        }

        private static Node branch()
        {
            return new Node(new HashMap<>(), null);
        }

        private boolean isLeaf()
        {
            return members == null;
        }

        /**
         * @return what is kept of the member of an object of which this node keeps a part
         */
        private Node member(String name, Node others)
        {
            return isLeaf() ? KEPT : members.getOrDefault(name, others);
        }
    }

    /**
     * The elements of an array from a position on, or the last ones when it is negative, and at most a number of them.
     */
    private static final class Slice
    {
        private static final BigDecimal MAX_INT = BigDecimal.valueOf(Integer.MAX_VALUE);
        private static final BigDecimal MIN_INT = BigDecimal.valueOf(Integer.MIN_VALUE);

        private final int skip;
        private final int count;

        private Slice(int skip, int count)
        {
            this.skip = skip;
            this.count = count;
        }

        private static Slice parse(JsonValue value, ValuePath position) throws InvalidJsonException
        {
            if (value.kind() != Kind.ARRAY)
            {
                int count = integer(value, position);
                return count < 0 ? new Slice(count, Integer.MAX_VALUE) : new Slice(0, count);
            }
            ArrayValue array = (ArrayValue) value;
            if (array.size() != 2)
                throw invalid(position);
            int count = integer(array.element(1), position);
            if (count < 0)
                throw InvalidJsonException.at(position.escaped(), "The number of elements to return is negative");
            return new Slice(integer(array.element(0), position), count);
        }

        private static int integer(JsonValue value, ValuePath position) throws InvalidJsonException
        {
            if (value.kind() != Kind.NUMBER)
                throw invalid(position);
            String text = ((NumberValue) value).text();
            if (text.length() > MAX_SLICE_NUMBER_LENGTH)
                throw InvalidJsonException.at(position.escaped(), "A number of the slice has more than " +
                                                                  MAX_SLICE_NUMBER_LENGTH + " characters");
            BigDecimal number;
            try
            {
                number = new BigDecimal(text);
            }
            catch (NumberFormatException e)
            {
                throw InvalidJsonException.at(position.escaped(), "A number of the slice has a too large exponent");
            }
            if (number.stripTrailingZeros().scale() > 0)
                throw invalid(position);
            return number.min(MAX_INT).max(MIN_INT).intValue();
        }

        private static InvalidJsonException invalid(ValuePath position)
        {
            return InvalidJsonException.at(position.escaped(), "A slice is an integer or an array of two integers");
        }

        private int from(int size)
        {
            return skip < 0 ? Math.max(0, size + skip) : Math.min(skip, size);
        }

        private int to(int size)
        {
            return (int) Math.min((long) from(size) + count, size);
        }
    }

    /**
     * Makes the tree of a projection. Time and memory are proportional to its text, and nothing is recursive: the text
     * can have too many levels for the stack of a thread of the node.
     */
    private static final class Builder
    {
        private final Node root = Node.branch();
        private final Deque<Definition> definitions = new ArrayDeque<>();
        /** Which of the top-level fields that do not decide for the others are included and left out by name. */
        private final Map<String, Boolean> specialFields = new HashMap<>();
        /** What the paths say of what they name, {@code null} as long as there is none. */
        @Nullable
        private Node leaf;

        private DocumentProjection build(ObjectValue definition) throws InvalidJsonException
        {
            definitions.add(new Definition(definition, null, List.of(), ValuePath.ROOT, root));
            while (!definitions.isEmpty())
                collect(definitions.remove());

            if (leaf == null)
                leaf = Node.LEFT_OUT;
            addSpecialField(SpecialNames.ID, true);
            for (String reserved : SpecialNames.reservedFields())
                addSpecialField(reserved, false);
            return new DocumentProjection(root, leaf == Node.KEPT ? Node.LEFT_OUT : Node.KEPT);
        }

        private void addSpecialField(String name, boolean isIncludedByDefault) throws InvalidJsonException
        {
            boolean isIncluded = specialFields.getOrDefault(name, isIncludedByDefault);
            if (isIncluded == (leaf == Node.KEPT))
                addLeaf(root, List.of(name), leaf, ValuePath.ROOT.member(name));
        }

        private void collect(Definition definition) throws InvalidJsonException
        {
            for (int i = 0; i < definition.object.size(); i++)
            {
                String name = definition.object.name(i);
                JsonValue value = definition.object.value(i);
                boolean isTopLevel = definition.parent == null;
                // the operator of the parent, which has read it
                if (!isTopLevel && name.equals(SLICE))
                    continue;
                List<String> segments = segments(name, definition.position, isTopLevel);
                ValuePath position = definition.position;
                for (String segment : segments)
                    position = position.member(segment);
                boolean isSpecial = isTopLevel && isSpecial(segments.get(0));
                if (value.kind() == Kind.OBJECT)
                {
                    ObjectValue object = (ObjectValue) value;
                    JsonValue slice = object.get(SLICE);
                    if (slice != null)
                    {
                        Node sliced = new Node(null, Slice.parse(slice, position));
                        addLeaf(nodeOf(definition), segments, sliced, position);
                    }
                    if (isSpecial && object.size() > (slice == null ? 0 : 1))
                        throw InvalidJsonException.at(position.escaped(), "Path below " + name);
                    definitions.add(new Definition(object, definition, segments, position, null));
                    continue;
                }

                boolean isIncluded = isIncluded(value, position);
                if (isSpecial)
                {
                    specialFields.put(name, isIncluded);
                    continue;
                }
                Node wanted = isIncluded ? Node.KEPT : Node.LEFT_OUT;
                if (leaf != null && leaf != wanted)
                    throw InvalidJsonException.at(position.escaped(),
                                                  "A projection cannot both include paths and leave out others");
                leaf = wanted;
                addLeaf(nodeOf(definition), segments, leaf, position);
            }
        }

        private static boolean isSpecial(String field)
        {
            return field.equals(SpecialNames.ID) || SpecialNames.isReservedField(field);
        }

        private static List<String> segments(String name, ValuePath parent, boolean isTopLevel)
        throws InvalidJsonException
        {
            if (name.isEmpty())
                throw InvalidJsonException.at(parent.escaped(), "Empty path");
            if (name.equals(EVERYTHING))
                throw invalidPath(name, parent, "The path * is allowed only alone");

            List<String> segments;
            try
            {
                segments = EscapedPaths.split(name);
            }
            catch (IllegalArgumentException e)
            {
                throw invalidPath(name, parent, "An ampersand must be followed by a dot or an ampersand");
            }

            String first = segments.get(0);
            for (int i = isTopLevel && SpecialNames.isReservedField(first) ? 1 : 0; i < segments.size(); i++)
            {
                if (segments.get(i).startsWith("$"))
                    throw invalidPath(name, parent, "Unknown operator, or path segment that starts with $");
            }
            if (isTopLevel && segments.size() > 1 && isSpecial(first))
                throw invalidPath(name, parent, "Path below " + first);
            return segments;
        }

        /**
         * @param name the path as the projection has it, below the parent
         */
        private static InvalidJsonException invalidPath(String name, ValuePath parent, String message)
        {
            return InvalidJsonException.at(parent.isRoot() ? name : parent.escaped() + '.' + name, message);
        }

        /**
         * The nodes are made only when a path needs them, since an object without paths says nothing.
         */
        private static Node nodeOf(Definition definition) throws InvalidJsonException
        {
            Deque<Definition> missing = new ArrayDeque<>();
            for (; definition.node == null; definition = definition.parent)
                missing.push(definition);
            Node node = definition.node;
            for (Definition below : missing)
            {
                node = branch(node, below.segments, below.segments.size(), below.position);
                below.node = node;
            }
            return node;
        }

        /**
         * @return the node at the first segments below the given one
         */
        private static Node branch(Node node, List<String> segments, int count, ValuePath position)
        throws InvalidJsonException
        {
            for (int i = 0; i < count; i++)
            {
                node = node.members.computeIfAbsent(segments.get(i), name -> Node.branch());
                if (node.isLeaf())
                    throw conflict(position);
            }
            return node;
        }

        private static void addLeaf(Node node, List<String> segments, Node leaf, ValuePath position)
        throws InvalidJsonException
        {
            int last = segments.size() - 1;
            if (branch(node, segments, last, position).members.putIfAbsent(segments.get(last), leaf) != null)
                throw conflict(position);
        }

        private static InvalidJsonException conflict(ValuePath position)
        {
            return InvalidJsonException.at(position.escaped(),
                                           "The path is there twice, or with another one above or below it");
        }
    }

    /**
     * An object of the projection.
     */
    private static final class Definition
    {
        private final ObjectValue object;
        @Nullable
        private final Definition parent;
        /** From the parent. */
        private final List<String> segments;
        private final ValuePath position;
        @Nullable
        private Node node;

        private Definition(ObjectValue object,
                           @Nullable Definition parent,
                           List<String> segments,
                           ValuePath position,
                           @Nullable Node node)
        {
            this.object = object;
            this.parent = parent;
            this.segments = segments;
            this.position = position;
            this.node = node;
        }
    }

    /**
     * One copy of the wanted part of a document, as the parser reads it.
     */
    private static final class Copy
    {
        private final JsonParser parser;
        private final char[] text;
        private final Node others;
        private final StringBuilder copy = new StringBuilder();

        private Copy(JsonParser parser, char[] text, Node others)
        {
            this.parser = parser;
            this.text = text;
            this.others = others;
        }

        /**
         * Called when the parser is at the start of the root.
         */
        private String copyRoot(Node root) throws IOException
        {
            copy.append('{');
            OpenContainer open = new OpenContainer(null, true, root);
            while (open != null)
            {
                JsonToken token = parser.nextToken();
                if (token == JsonToken.FIELD_NAME)
                {
                    open.member = open.node.member(parser.currentName(), others);
                    if (open.member == Node.LEFT_OUT)
                    {
                        parser.nextToken();
                        parser.skipChildren();
                        continue;
                    }
                    separate();
                    copyString();
                    copy.append(':');
                    continue;
                }
                if (token.isStructEnd())
                {
                    if (open.elementStarts != null)
                        cut(open.elementStarts, open.node.slice);
                    copy.append(token.asCharArray());
                    open = open.parent;
                    continue;
                }

                if (!open.isObject)
                {
                    if (open.isBeyondSlice())
                    {
                        parser.skipChildren();
                        continue;
                    }
                    separate();
                    if (open.elementStarts != null)
                        open.elementStarts.addInt(copy.length());
                }
                if (token.isStructStart())
                {
                    copy.append(token.asCharArray());
                    open = new OpenContainer(open, token == JsonToken.START_OBJECT, open.nodeOfNext());
                }
                else if (token == JsonToken.VALUE_STRING)
                {
                    parser.finishToken();
                    copyString();
                }
                else if (token.isNumeric())
                {
                    copy.append(parser.getTextCharacters(), parser.getTextOffset(), parser.getTextLength());
                }
                else
                {
                    copy.append(token.asCharArray());
                }
            }
            return copy.toString();
        }

        /**
         * Only the start of an object or an array ends with one of these characters: a string ends with its quote.
         */
        private void separate()
        {
            char last = copy.charAt(copy.length() - 1);
            if (last != '{' && last != '[')
                copy.append(',');
        }

        /**
         * Copies the member name or the string that the parser has read, with its quotes and its escapes.
         */
        private void copyString()
        {
            int start = Ints.checkedCast(parser.currentTokenLocation().getCharOffset());
            int end = start + 1;
            while (text[end] != '"')
                end += text[end] == '\\' ? 2 : 1;
            copy.append(text, start, end + 1 - start);
        }

        /**
         * Removes the elements of the array at the end of the copy that are not in the slice.
         */
        private void cut(IntArrayList starts, Slice slice)
        {
            int size = starts.size();
            int from = slice.from(size);
            int to = slice.to(size);
            if (from == to)
            {
                if (size > 0)
                    copy.setLength(starts.getInt(0));
                return;
            }
            if (to < size)
                copy.setLength(starts.getInt(to) - 1);
            copy.delete(starts.getInt(0), starts.getInt(from));
        }
    }

    /**
     * An array or an object that is copied and whose end is not read yet.
     */
    private static final class OpenContainer
    {
        @Nullable
        private final OpenContainer parent;
        private final boolean isObject;
        private final Node node;
        /** Where the elements are in the copy, for an array with a slice whose size decides which are kept. */
        @Nullable
        private final IntArrayList elementStarts;
        /** The elements read, of an array with another slice. */
        private int elements;
        /** What is kept of the member that is read. */
        private Node member;

        private OpenContainer(@Nullable OpenContainer parent, boolean isObject, Node node)
        {
            this.parent = parent;
            this.isObject = isObject;
            this.node = node;
            boolean isCut = !isObject && node.slice != null && node.slice.skip < 0;
            elementStarts = isCut ? new IntArrayList() : null;
        }

        /**
         * @return whether the next element is known to be outside of the slice before the end of the array
         */
        private boolean isBeyondSlice()
        {
            Slice slice = node.slice;
            if (slice == null || elementStarts != null)
                return false;
            int element = elements++;
            return element < slice.skip || element - slice.skip >= slice.count;
        }

        private Node nodeOfNext()
        {
            if (isObject)
                return member;
            return node.slice == null ? node : Node.KEPT;
        }
    }
}
