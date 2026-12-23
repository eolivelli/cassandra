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

import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.TextToken;

/**
 * A line for every value of a document: the name and the type of the field, and the bytes in hexadecimal. A
 * {@code long} has its 8 bytes in two's complement, a {@code double} its IEEE 754 bits, a token its position increment
 * after its bytes.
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
        lines.add("token " + hex(document.key().token()));
        if (document.isTombstone())
            lines.add("tombstone");
        for (FieldValue value : document.values())
            lines.add(value.field().name() + ' ' + value.field().type() + ' ' + bytes(value));
        return lines;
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
}
