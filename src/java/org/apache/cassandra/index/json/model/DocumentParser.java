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
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.core.json.JsonReadFeature;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NullValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;

/**
 * The only parser of the index, for documents and for query expressions: RFC 8259 and nothing more, with an object as
 * the root.
 * <p>
 * Of two members with the same name in one object the last one wins, and a lone surrogate in a string is replaced by
 * U+FFFD. The {@link ParsedDocument} tells where that happened, so that the caller can reject it.
 */
public final class DocumentParser
{
    /** The nested levels that a text can have, whatever the limits of the index are. */
    public static final int MAX_NESTING = 1_000;

    /** The limit on the number of values that is never reached. */
    public static final int UNLIMITED_VALUES = Integer.MAX_VALUE;

    static final JsonFactory FACTORY = createFactory();

    private static final char REPLACEMENT = '\uFFFD';
    private static final int[] UUID_GROUPS = { 8, 4, 4, 4, 12 };
    private static final int OBJECT_ID_LENGTH = 24;

    private final JsonParser parser;
    private final int maxNumberLength;
    private final int maxParsedValues;
    private final IndexedPaths indexedPaths;
    private final boolean keepsId;
    /** The numbers of one digit: the text of an array of them is much smaller than one object for each. */
    private final NumberValue[] digits = new NumberValue[10];
    private int parsedValues;
    private String duplicateMember;
    private String loneSurrogate;

    private DocumentParser(JsonParser parser,
                           int maxNumberLength,
                           int maxParsedValues,
                           IndexedPaths indexedPaths,
                           boolean keepsId)
    {
        this.parser = parser;
        this.maxNumberLength = maxNumberLength;
        this.maxParsedValues = maxParsedValues;
        this.indexedPaths = indexedPaths;
        this.keepsId = keepsId;
    }

    private static JsonFactory createFactory()
    {
        JsonFactoryBuilder builder = new JsonFactoryBuilder();
        // member names are user data: a table shared by all the documents could fail on what was parsed before
        builder.disable(JsonFactory.Feature.INTERN_FIELD_NAMES)
               .disable(JsonFactory.Feature.CANONICALIZE_FIELD_NAMES)
               .disable(JsonFactory.Feature.FAIL_ON_SYMBOL_HASH_OVERFLOW)
               .disable(JsonFactory.Feature.CHARSET_DETECTION)
               .enable(JsonFactory.Feature.USE_THREAD_LOCAL_FOR_BUFFER_RECYCLING);
        builder.enable(StreamReadFeature.AUTO_CLOSE_SOURCE)
               .disable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
               .disable(StreamReadFeature.IGNORE_UNDEFINED)
               .disable(StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION)
               .disable(StreamReadFeature.CLEAR_CURRENT_TOKEN_ON_CLOSE)
               .disable(StreamReadFeature.USE_FAST_DOUBLE_PARSER)
               .disable(StreamReadFeature.USE_FAST_BIG_NUMBER_PARSER);
        for (JsonReadFeature extension : JsonReadFeature.values())
            builder.disable(extension);
        // the index has its own limits
        builder.streamReadConstraints(StreamReadConstraints.builder()
                                                           .maxNestingDepth(MAX_NESTING)
                                                           .maxDocumentLength(Long.MAX_VALUE)
                                                           .maxTokenCount(Long.MAX_VALUE)
                                                           .maxNameLength(Integer.MAX_VALUE)
                                                           .maxStringLength(Integer.MAX_VALUE)
                                                           .maxNumberLength(Integer.MAX_VALUE)
                                                           .build());
        return builder.build();
    }

    /**
     * Parses a stored document. A top-level {@code _id} is checked like the rest of the text, but it is not in the
     * tree: nothing below it is ever indexed or compared. Neither is a value that the index does not have; at
     * a path that only leads to indexed ones a scalar is such a value, and so is an array with no indexed position.
     * <p>
     * The size of the text is not tested here: see {@link DocumentValidator#validate} and {@link DocumentWalk#walk}.
     *
     * @param utf8 the stored text; its position is not changed
     * @param maxNumberLength the characters above which a number is unrepresentable
     * @param maxParsedValues the number of values above which the parser stops, or {@link #UNLIMITED_VALUES}; those
     * that are not in the tree count too
     * @throws TooManyValuesException if the parser stopped at that number
     */
    public static ParsedDocument parse(ByteBuffer utf8,
                                       int maxNumberLength,
                                       int maxParsedValues,
                                       IndexedPaths indexedPaths) throws InvalidJsonException
    {
        return parse(decode(utf8), maxNumberLength, maxParsedValues, indexedPaths, false);
    }

    /**
     * @param utf8 its position is not changed
     * @return the whole text, backed by an array
     */
    static CharBuffer decode(ByteBuffer utf8) throws InvalidJsonException
    {
        try
        {
            return StandardCharsets.UTF_8.newDecoder().decode(utf8.duplicate());
        }
        catch (CharacterCodingException e)
        {
            throw notUtf8();
        }
    }

    private static InvalidJsonException notUtf8()
    {
        return new InvalidJsonException("The text is not valid UTF-8");
    }

    /**
     * Accepts and rejects a stored document as {@link #parse(ByteBuffer, int, int, IndexedPaths)} does, without
     * building its tree or decoding the whole text at once: it takes no memory proportional to the text but for one
     * member name or one number. When the text has several faults the exception can be another one, but it is a
     * {@link TooManyValuesException} only if the parser would throw that one too, or find the text not valid UTF-8.
     *
     * @param utf8 the stored text; its position is not changed
     * @param maxParsedValues the number of values above which the check stops, or {@link #UNLIMITED_VALUES}
     */
    public static void check(ByteBuffer utf8, int maxParsedValues) throws InvalidJsonException
    {
        try (JsonParser parser = FACTORY.createParser(new Utf8Reader(utf8.duplicate())))
        {
            new DocumentParser(parser, 0, maxParsedValues, IndexedPaths.EVERYTHING, false).check();
        }
        catch (CharacterCodingException e)
        {
            throw notUtf8();
        }
        catch (IOException e)
        {
            throw invalid(e);
        }
    }

    /**
     * Parses a query expression or a projection, whose size the caller limits.
     *
     * @param utf8 its position is not changed
     * @param maxNumberLength the characters above which a number is unrepresentable
     */
    public static ParsedDocument parseExpression(ByteBuffer utf8, int maxNumberLength) throws InvalidJsonException
    {
        return parse(decode(utf8), maxNumberLength, UNLIMITED_VALUES, IndexedPaths.EVERYTHING, true);
    }

    /**
     * @param text backed by an array
     */
    static ParsedDocument parse(CharBuffer text,
                                int maxNumberLength,
                                int maxParsedValues,
                                IndexedPaths indexedPaths,
                                boolean keepsId) throws InvalidJsonException
    {
        try (JsonParser parser = FACTORY.createParser(text.array(), text.arrayOffset(), text.length()))
        {
            return new DocumentParser(parser, maxNumberLength, maxParsedValues, indexedPaths, keepsId).parse();
        }
        catch (IOException e)
        {
            throw invalid(e);
        }
    }

    /**
     * The messages of Jackson quote the text, so only the position is kept.
     */
    static InvalidJsonException invalid(IOException e)
    {
        if (e instanceof StreamConstraintsException)
            return new InvalidJsonException("The JSON has more than " + MAX_NESTING + " nested levels");
        if (!(e instanceof JsonProcessingException))
            throw new UncheckedIOException(e);

        JsonLocation location = ((JsonProcessingException) e).getLocation();
        return new InvalidJsonException("The text is not valid JSON, at line " + location.getLineNr() +
                                        ", column " + location.getColumnNr());
    }

    private ParsedDocument parse() throws IOException, InvalidJsonException
    {
        startRoot(parser);
        ObjectValue root = parseRoot();
        endRoot(parser);
        return new ParsedDocument(root, duplicateMember, loneSurrogate);
    }

    /**
     * Makes the checks of {@link #parse()} and nothing else.
     */
    private void check() throws IOException, InvalidJsonException
    {
        startRoot(parser);
        for (int depth = 1; depth > 0; )
        {
            JsonToken token = parser.nextToken();
            if (token.isScalarValue() || token.isStructStart())
                countValue();
            if (token == JsonToken.FIELD_NAME)
                memberName(parser.currentName());
            else if (token.isStructStart())
                depth++;
            else if (token.isStructEnd())
                depth--;
        }
        endRoot(parser);
    }

    static void startRoot(JsonParser parser) throws IOException, InvalidJsonException
    {
        JsonToken first = parser.nextToken();
        if (first == null)
            throw new InvalidJsonException("The text is empty");
        if (first != JsonToken.START_OBJECT)
            throw new InvalidJsonException("The root of the JSON is not an object");
    }

    static void endRoot(JsonParser parser) throws IOException, InvalidJsonException
    {
        if (parser.nextToken() != null)
            throw new InvalidJsonException("The JSON is followed by more text");
    }

    /**
     * Not recursive: the nesting allowed is too deep for the stack of a thread of the node.
     */
    private ObjectValue parseRoot() throws IOException, InvalidJsonException
    {
        OpenContainer open = new OpenContainer(null, true, indexedPaths);
        while (true)
        {
            JsonToken token = parser.nextToken();
            if (token.isScalarValue() || token.isStructStart())
                countValue();
            boolean isIndexed = token.isScalarValue() && pathsOfNext(open).isIndexed();
            // null when it does not go into the tree
            JsonValue value;
            switch (token)
            {
                case FIELD_NAME:
                    open.name = memberName(parser.currentName());
                    continue;
                case START_OBJECT:
                    open = new OpenContainer(open, true, pathsOfNext(open));
                    continue;
                case START_ARRAY:
                    open = new OpenContainer(open, false, pathsOfNext(open).ofArray());
                    continue;
                case END_OBJECT:
                    // the root is never an extended value
                    if (open.parent == null)
                        return object(open.members);
                    value = open.isKept() ? objectOrExtended(open.members) : null;
                    open = open.parent;
                    break;
                case END_ARRAY:
                    value = open.isKept() ? ArrayValue.of(open.elements) : null;
                    open = open.parent;
                    break;
                case VALUE_STRING:
                    value = new TextValue(Kind.STRING, string(parser.getText(), open));
                    break;
                case VALUE_NUMBER_INT:
                case VALUE_NUMBER_FLOAT:
                    value = isIndexed ? number(parser.getText()) : null;
                    break;
                case VALUE_TRUE:
                    value = BooleanValue.TRUE;
                    break;
                case VALUE_FALSE:
                    value = BooleanValue.FALSE;
                    break;
                case VALUE_NULL:
                    value = NullValue.INSTANCE;
                    break;
                default:
                    throw new IllegalStateException("Unexpected token " + token);
            }
            if (token.isScalarValue() && !isIndexed)
                value = null;
            if (open.add(value) && duplicateMember == null)
                duplicateMember = open.pathOfCurrent();
        }
    }

    private void countValue() throws TooManyValuesException
    {
        parsedValues++;
        if (parsedValues > maxParsedValues)
            throw new TooManyValuesException(maxParsedValues);
    }

    /**
     * @return what goes into the tree of the next value of the container
     */
    private IndexedPaths pathsOfNext(OpenContainer container)
    {
        if (container.elements != null)
            return container.paths;
        if (!keepsId && container.parent == null && container.name.equals(SpecialNames.ID))
            return IndexedPaths.NOTHING;
        return container.paths.member(container.name);
    }

    private static ObjectValue object(Map<String, JsonValue> members)
    {
        members.values().removeIf(Objects::isNull);
        return ObjectValue.of(members);
    }

    private NumberValue number(String text)
    {
        if (text.length() > 1)
            return newNumber(text);
        int digit = text.charAt(0) - '0';
        if (digits[digit] == null)
            digits[digit] = newNumber(text);
        return digits[digit];
    }

    private NumberValue newNumber(String text)
    {
        return new NumberValue(text, Numbers.canonical(text, maxNumberLength));
    }

    /**
     * Jackson rejects a lone surrogate in a name only when it is written as an escape.
     */
    private String memberName(String name) throws InvalidJsonException
    {
        if (loneSurrogateFrom(name, 0) >= 0)
        {
            JsonLocation location = parser.currentTokenLocation();
            throw new InvalidJsonException("A member name has a lone surrogate, at line " + location.getLineNr() +
                                           ", column " + location.getColumnNr());
        }
        return name;
    }

    private String string(String text, OpenContainer container)
    {
        int lone = loneSurrogateFrom(text, 0);
        if (lone < 0)
            return text;

        if (loneSurrogate == null)
            loneSurrogate = container.pathOfCurrent();
        StringBuilder wellFormed = new StringBuilder(text);
        for (; lone >= 0; lone = loneSurrogateFrom(text, lone + 1))
            wellFormed.setCharAt(lone, REPLACEMENT);
        return wellFormed.toString();
    }

    /**
     * @param from not the second character of a surrogate pair
     * @return the index of the first lone surrogate from there, or -1
     */
    private static int loneSurrogateFrom(String text, int from)
    {
        for (int i = from; i < text.length(); i++)
        {
            char c = text.charAt(i);
            if (!Character.isSurrogate(c))
                continue;
            if (Character.isLowSurrogate(c) || i + 1 == text.length() || !Character.isLowSurrogate(text.charAt(i + 1)))
                return i;
            i++;
        }
        return -1;
    }

    /**
     * @param members those of the text, a null for one that does not go into the tree
     */
    private static JsonValue objectOrExtended(Map<String, JsonValue> members)
    {
        if (members.size() == 1)
        {
            Map.Entry<String, JsonValue> member = members.entrySet().iterator().next();
            JsonValue extended = member.getValue() == null ? null : extended(member.getKey(), member.getValue());
            if (extended != null)
                return extended;
        }
        return object(members);
    }

    /**
     * @return the extended value, or {@code null} when the member does not make one
     */
    @Nullable
    private static JsonValue extended(String name, JsonValue value)
    {
        if (value.kind() == Kind.NUMBER)
        {
            Number canonical = ((NumberValue) value).canonical();
            return name.equals(SpecialNames.DATE) && canonical instanceof Long ? new DateValue((Long) canonical) : null;
        }
        if (value.kind() != Kind.STRING)
            return null;

        String text = ((TextValue) value).text();
        switch (name)
        {
            case SpecialNames.UUID:
                return isUuid(text) ? new TextValue(Kind.UUID, text.toLowerCase(Locale.ROOT)) : null;
            case SpecialNames.OBJECT_ID:
                return text.length() == OBJECT_ID_LENGTH && isHexadecimal(text, 0, OBJECT_ID_LENGTH)
                       ? new TextValue(Kind.OBJECT_ID, text.toLowerCase(Locale.ROOT))
                       : null;
            case SpecialNames.BINARY:
                return isBase64(text) ? new TextValue(Kind.BINARY, text) : null;
            default:
                return null;
        }
    }

    private static boolean isUuid(String text)
    {
        int position = 0;
        for (int digits : UUID_GROUPS)
        {
            if (position > 0 && (position >= text.length() || text.charAt(position++) != '-'))
                return false;
            if (!isHexadecimal(text, position, digits))
                return false;
            position += digits;
        }
        return position == text.length();
    }

    private static boolean isHexadecimal(String text, int from, int length)
    {
        if (from + length > text.length())
            return false;
        for (int i = from; i < from + length; i++)
        {
            char c = text.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')))
                return false;
        }
        return true;
    }

    /**
     * What {@link java.util.Base64#getDecoder} accepts, without decoding it.
     */
    private static boolean isBase64(String text)
    {
        int digits = 0;
        while (digits < text.length() && isBase64Digit(text.charAt(digits)))
            digits++;
        int padding = text.length() - digits;
        for (int i = digits; i < text.length(); i++)
        {
            if (text.charAt(i) != '=')
                return false;
        }
        int lastDigits = digits % 4;
        return lastDigits != 1 && (padding == 0 || (lastDigits != 0 && lastDigits + padding == 4));
    }

    private static boolean isBase64Digit(char c)
    {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '+' || c == '/';
    }

    /**
     * An array or an object whose end is not read yet. One that is not kept has the names of its members, to find the
     * duplicates, and the number of its elements. A member that does not go into the tree has a null value.
     */
    private static final class OpenContainer
    {
        @Nullable
        private final OpenContainer parent;
        private final Map<String, JsonValue> members;
        private final List<JsonValue> elements;
        private final IndexedPaths paths;
        private int size;
        private String name;

        private OpenContainer(@Nullable OpenContainer parent, boolean isObject, IndexedPaths paths)
        {
            this.parent = parent;
            this.paths = paths;
            members = isObject ? new LinkedHashMap<>() : null;
            elements = isObject ? null : new ArrayList<>();
        }

        private boolean isKept()
        {
            return paths != IndexedPaths.NOTHING;
        }

        /**
         * @return whether the value replaces a member with the same name
         */
        private boolean add(@Nullable JsonValue value)
        {
            if (elements != null)
            {
                size++;
                if (isKept())
                    elements.add(value);
                return false;
            }
            // removed first, so that the last member has its own position and not that of the first one
            boolean isDuplicate = members.containsKey(name);
            if (isDuplicate)
                members.remove(name);
            members.put(name, value);
            return isDuplicate;
        }

        /**
         * @return the escaped path of the element or member being read
         */
        private String pathOfCurrent()
        {
            List<String> segments = new ArrayList<>();
            for (OpenContainer container = this; container != null; container = container.parent)
                segments.add(container.elements != null ? Integer.toString(container.size) : container.name);
            Collections.reverse(segments);
            return EscapedPaths.join(segments);
        }
    }

    /**
     * Decodes UTF-8 as it is read, into the buffer of the parser, and throws a {@link CharacterCodingException} where
     * the bytes are not well-formed.
     */
    static final class Utf8Reader extends Reader
    {
        private final ByteBuffer bytes;
        private final CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder();
        private boolean isDecoded;
        /** The second char of a character that did not fit a read of one char, or -1. */
        private int pending = -1;

        Utf8Reader(ByteBuffer bytes)
        {
            this.bytes = bytes;
        }

        @Override
        public int read(char[] chars, int offset, int length) throws IOException
        {
            if (length == 0)
                return 0;
            if (pending >= 0)
            {
                chars[offset] = (char) pending;
                pending = -1;
                return 1;
            }
            if (isDecoded)
                return -1;

            int count = decode(CharBuffer.wrap(chars, offset, length));
            if (count > 0 || isDecoded)
                return count > 0 ? count : -1;
            // the next character has two chars
            CharBuffer pair = CharBuffer.allocate(2);
            decode(pair);
            chars[offset] = pair.get(0);
            pending = pair.get(1);
            return 1;
        }

        /**
         * @return the chars written
         */
        private int decode(CharBuffer decoded) throws CharacterCodingException
        {
            int start = decoded.position();
            CoderResult result = decoder.decode(bytes, decoded, true);
            if (result.isError())
                result.throwException();
            // otherwise the buffer is full, or the text is decoded to its end
            isDecoded = result.isUnderflow();
            return decoded.position() - start;
        }

        @Override
        public void close()
        {
        }
    }
}
