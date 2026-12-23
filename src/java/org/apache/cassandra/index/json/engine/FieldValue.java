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

package org.apache.cassandra.index.json.engine;

import java.util.List;

import com.google.common.base.Preconditions;

/**
 * One value of a field of a document. A field with several values has one {@code FieldValue} for each.
 */
public final class FieldValue
{
    /** The term of {@link FieldType#MARK}, and that of true in {@link FieldType#BOOLEAN}. */
    public static final Bytes ONE = Bytes.wrap((byte) 1);

    /** The term of false in {@link FieldType#BOOLEAN}. */
    public static final Bytes ZERO = Bytes.wrap((byte) 0);

    private final FieldDescription field;
    private final Object value;

    private FieldValue(FieldDescription field, Object value)
    {
        this.field = field;
        this.value = value;
    }

    public static FieldValue mark(FieldDescription field)
    {
        checkType(field, field.type().values == FieldType.Values.MARK);
        return new FieldValue(field, ONE);
    }

    public static FieldValue ofBoolean(FieldDescription field, boolean value)
    {
        checkType(field, field.type().values == FieldType.Values.BOOLEAN);
        return new FieldValue(field, value ? ONE : ZERO);
    }

    public static FieldValue ofBytes(FieldDescription field, Bytes value)
    {
        FieldType.Values values = field.type().values;
        checkType(field, values == FieldType.Values.BYTES || values == FieldType.Values.POINT);
        Preconditions.checkArgument(field.type() != FieldType.BYTES_POINT || value.length() == FieldType.POINT_LENGTH,
                                    "A point of %s has %s bytes", field, value.length());
        return new FieldValue(field, value);
    }

    public static FieldValue ofLong(FieldDescription field, long value)
    {
        checkType(field, field.type().values == FieldType.Values.LONG || field.type().values == FieldType.Values.INT);
        checkIntRange(field, value);
        return new FieldValue(field, value);
    }

    public static FieldValue ofDouble(FieldDescription field, double value)
    {
        checkType(field, field.type().values == FieldType.Values.DOUBLE);
        Preconditions.checkArgument(!Double.isNaN(value), "NaN as a value of %s", field);
        return new FieldValue(field, value);
    }

    /**
     * @param tokens all the tokens of the field in the document, in order. The gap between two texts is in the position
     * increment of the first token of the second.
     */
    public static FieldValue ofTokens(FieldDescription field, List<TextToken> tokens)
    {
        checkType(field, field.type().values == FieldType.Values.TOKENS);
        Preconditions.checkArgument(tokens.isEmpty() || tokens.get(0).positionIncrement() > 0,
                                    "The first token of %s has no position", field);
        return new FieldValue(field, List.copyOf(tokens));
    }

    static void checkIntRange(FieldDescription field, long value)
    {
        Preconditions.checkArgument(field.type() != FieldType.INT || value == (int) value,
                                    "%s is not an int value of %s", value, field);
    }

    static void checkType(FieldDescription field, boolean accepted)
    {
        Preconditions.checkArgument(accepted, "Not possible on field %s of type %s", field, field.type());
    }

    public FieldDescription field()
    {
        return field;
    }

    /**
     * @return the value of a field of terms, points or values of bytes, marks and booleans included
     */
    public Bytes bytesValue()
    {
        return (Bytes) value;
    }

    public long longValue()
    {
        return (Long) value;
    }

    public double doubleValue()
    {
        return (Double) value;
    }

    @SuppressWarnings("unchecked")
    public List<TextToken> tokens()
    {
        return (List<TextToken>) value;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof FieldValue
               && field.equals(((FieldValue) other).field)
               && value.equals(((FieldValue) other).value);
    }

    @Override
    public int hashCode()
    {
        return 31 * field.hashCode() + value.hashCode();
    }

    @Override
    public String toString()
    {
        return field + "=" + value;
    }
}
