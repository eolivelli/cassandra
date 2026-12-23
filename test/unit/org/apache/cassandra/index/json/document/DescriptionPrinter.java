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
import java.util.List;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldType;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.TextToken;
import org.apache.cassandra.utils.Hex;

/**
 * The lines of a document: its key term, its key and its token, then a line for every value: the name, with its
 * backslashes and control characters escaped, and the type of the field, and the bytes in hexadecimal. A {@code long}
 * has its 8 bytes in two's complement, a {@code double} its IEEE 754 bits, a token its position increment after its
 * bytes. {@link Reader} reads them back.
 */
final class DescriptionPrinter
{
    private DescriptionPrinter()
    {
    }

    static List<String> print(DocumentDescription document)
    {
        List<String> lines = new ArrayList<>();
        lines.add("term " + document.key().term() + (document.key().isTermHashed() ? " hashed" : ""));
        lines.add("key " + document.key().key());
        lines.add("token " + hex(document.key().token()));
        if (document.isTombstone())
            lines.add("tombstone");
        for (FieldValue value : document.values())
            lines.add(name(value.field()) + ' ' + value.field().type() + ' ' + bytes(value));
        return lines;
    }

    /**
     * @return the name with each backslash doubled and each control character as a backslash, a {@code u} and four
     * hexadecimal digits, so that the file stays text and two names never print the same
     */
    private static String name(FieldDescription field)
    {
        StringBuilder name = new StringBuilder();
        for (char c : field.name().toCharArray())
        {
            if (c == '\\')
                name.append("\\\\");
            else if (Character.isISOControl(c))
                name.append(String.format("\\u%04x", (int) c));
            else
                name.append(c);
        }
        return name.toString();
    }

    private static String unescape(String printed)
    {
        StringBuilder name = new StringBuilder();
        for (int i = 0; i < printed.length(); i++)
        {
            char c = printed.charAt(i);
            if (c != '\\')
            {
                name.append(c);
            }
            else if (printed.charAt(i + 1) == '\\')
            {
                name.append('\\');
                i++;
            }
            else
            {
                name.append((char) Integer.parseInt(printed.substring(i + 2, i + 6), 16));
                i += 5;
            }
        }
        return name.toString();
    }

    /**
     * @return what is before the first colon of the name, or the whole name
     */
    static String tag(FieldDescription field)
    {
        int colon = field.name().indexOf(':');
        return colon < 0 ? field.name() : field.name().substring(0, colon);
    }

    static String bytes(FieldValue value)
    {
        switch (value.field().type())
        {
            case LONG:
            case INT:
            case INDEXED_LONG_VALUE:
            case LONG_VALUE:
            case LONG_VALUES:
                return hex(value.longValue());
            case DOUBLE:
            case DOUBLE_VALUES:
                return hex(Double.doubleToLongBits(value.doubleValue()));
            case TEXT:
            case TEXT_WITHOUT_NORMS:
                List<String> tokens = new ArrayList<>();
                for (TextToken token : value.tokens())
                    tokens.add(token.toString());
                return String.join(",", tokens);
            default:
                return value.bytesValue().toString();
        }
    }

    private static String hex(long value)
    {
        return String.format("%016x", value);
    }

    /**
     * Reads the lines of one document; those of the settings and of the JSON are skipped.
     */
    static final class Reader
    {
        private Bytes term;
        private boolean isHashed;
        private Bytes key;
        private long token;
        private boolean isTombstone;
        private final List<FieldValue> values = new ArrayList<>();

        void add(String line)
        {
            if (line.startsWith("settings ") || line.startsWith("json "))
                return;
            if (line.startsWith("term "))
            {
                isHashed = line.endsWith(" hashed");
                term = bytes(line.substring("term ".length(), isHashed ? line.length() - " hashed".length()
                                                                       : line.length()));
            }
            else if (line.startsWith("key "))
            {
                key = bytes(line.substring("key ".length()));
            }
            else if (line.startsWith("token "))
            {
                token = Long.parseUnsignedLong(line.substring("token ".length()), 16);
            }
            else if (line.equals("tombstone"))
            {
                isTombstone = true;
            }
            else
            {
                // a name may hold spaces, a type and a value never do
                int beforeValue = line.lastIndexOf(' ');
                int beforeType = line.lastIndexOf(' ', beforeValue - 1);
                FieldDescription field = FieldDescription.of(unescape(line.substring(0, beforeType)),
                                                             FieldType.valueOf(line.substring(beforeType + 1,
                                                                                              beforeValue)));
                values.add(value(field, line.substring(beforeValue + 1)));
            }
        }

        DocumentDescription document()
        {
            DocumentKey documentKey = isHashed ? DocumentKey.withHashedTerm(term, key, token)
                                               : DocumentKey.of(term, key, token);
            return isTombstone ? DocumentDescription.tombstone(documentKey, values)
                               : DocumentDescription.document(documentKey, values);
        }

        private static FieldValue value(FieldDescription field, String value)
        {
            switch (field.type())
            {
                case MARK:
                    return FieldValue.mark(field);
                case BOOLEAN:
                    return FieldValue.ofBoolean(field, bytes(value).equals(FieldValue.ONE));
                case LONG:
                case INT:
                case INDEXED_LONG_VALUE:
                case LONG_VALUE:
                case LONG_VALUES:
                    return FieldValue.ofLong(field, Long.parseUnsignedLong(value, 16));
                case DOUBLE:
                case DOUBLE_VALUES:
                    return FieldValue.ofDouble(field, Double.longBitsToDouble(Long.parseUnsignedLong(value, 16)));
                case TEXT:
                case TEXT_WITHOUT_NORMS:
                    List<TextToken> tokens = new ArrayList<>();
                    for (String token : value.split(","))
                    {
                        int plus = token.indexOf('+');
                        tokens.add(new TextToken(bytes(token.substring(0, plus)),
                                                 Integer.parseInt(token.substring(plus + 1))));
                    }
                    return FieldValue.ofTokens(field, tokens);
                default:
                    return FieldValue.ofBytes(field, bytes(value));
            }
        }

        private static Bytes bytes(String hex)
        {
            return Bytes.wrap(Hex.hexToBytes(hex));
        }
    }
}
