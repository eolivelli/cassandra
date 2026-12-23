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

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.common.base.Preconditions;

/**
 * The content of a document: its key and the values of its fields. The fields of the key, the token and the tombstone
 * mark are written by the engine and are not among the values.
 * <p>
 * A field has one type in a document, and one value when its type is {@link FieldType#isSingleValued single-valued}.
 * Documents are made on the write path, so this is tested only when assertions are enabled.
 */
public final class DocumentDescription
{
    private final DocumentKey key;
    private final boolean tombstone;
    private final List<FieldValue> values;

    private DocumentDescription(DocumentKey key, boolean tombstone, List<FieldValue> values)
    {
        assert checkFields(values);
        this.key = Preconditions.checkNotNull(key);
        this.tombstone = tombstone;
        this.values = List.copyOf(values);
    }

    private static boolean checkFields(List<FieldValue> values)
    {
        Map<String, FieldDescription> fields = new HashMap<>();
        for (FieldValue value : values)
        {
            FieldDescription field = value.field();
            FieldDescription previous = fields.put(field.name(), field);
            Preconditions.checkArgument(previous == null || previous.type() == field.type(),
                                        "Field %s has two types", field);
            Preconditions.checkArgument(previous == null || !field.type().isSingleValued(),
                                        "Field %s has two values", field);
        }
        return true;
    }

    public static DocumentDescription document(DocumentKey key, List<FieldValue> values)
    {
        return new DocumentDescription(key, false, values);
    }

    /**
     * The document of a deleted key. Searches and counts skip it unless they ask for tombstones; a lookup finds it.
     */
    public static DocumentDescription tombstone(DocumentKey key, List<FieldValue> values)
    {
        return new DocumentDescription(key, true, values);
    }

    public DocumentKey key()
    {
        return key;
    }

    public boolean isTombstone()
    {
        return tombstone;
    }

    public List<FieldValue> values()
    {
        return values;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof DocumentDescription
               && tombstone == ((DocumentDescription) other).tombstone
               && key.equals(((DocumentDescription) other).key)
               && values.equals(((DocumentDescription) other).values);
    }

    @Override
    public int hashCode()
    {
        return 31 * key.hashCode() + values.hashCode();
    }

    @Override
    public String toString()
    {
        return (tombstone ? "tombstone " : "document ") + key + " with " + values.size() + " values";
    }
}
