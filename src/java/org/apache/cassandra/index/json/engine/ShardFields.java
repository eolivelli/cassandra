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

import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;

/**
 * How each field of a shard is stored, to find the documents that Lucene would refuse before they reach it. Lucene
 * finds out in the middle of a document, keeps it as a removed one, and cannot open a segment that has no other.
 */
final class ShardFields
{
    /**
     * Tells a document that was refused here from one that Lucene has rejected.
     */
    static final class RefusedException extends IllegalArgumentException
    {
        private RefusedException(String message)
        {
            super(message);
        }
    }

    /**
     * What Lucene wants to be the same in all the documents that have the field.
     */
    private static final class Schema
    {
        private IndexOptions indexOptions = IndexOptions.NONE;
        private boolean omitsNorms;
        private DocValuesType docValues = DocValuesType.NONE;
        private int pointDimensions;
        private int pointBytes;

        private static Schema of(FieldInfo field)
        {
            Schema schema = new Schema();
            schema.indexOptions = field.getIndexOptions();
            schema.omitsNorms = field.omitsNorms();
            schema.docValues = field.getDocValuesType();
            schema.pointDimensions = field.getPointDimensionCount();
            schema.pointBytes = field.getPointNumBytes();
            return schema;
        }

        /**
         * @param fields one value of a field, as it is given to Lucene
         */
        private static Schema of(List<IndexableField> fields)
        {
            Schema schema = new Schema();
            for (IndexableField field : fields)
            {
                IndexableFieldType type = field.fieldType();
                if (type.indexOptions() != IndexOptions.NONE)
                {
                    schema.indexOptions = type.indexOptions();
                    schema.omitsNorms = type.omitNorms();
                }
                if (type.docValuesType() != DocValuesType.NONE)
                    schema.docValues = type.docValuesType();
                if (type.pointDimensionCount() != 0)
                {
                    schema.pointDimensions = type.pointDimensionCount();
                    schema.pointBytes = type.pointNumBytes();
                }
            }
            return schema;
        }

        private boolean isSameAs(Schema other)
        {
            return this == other
                   || indexOptions == other.indexOptions
                      && omitsNorms == other.omitsNorms
                      && docValues == other.docValues
                      && pointDimensions == other.pointDimensions
                      && pointBytes == other.pointBytes;
        }
    }

    private static final Map<FieldType, Schema> SCHEMAS = new EnumMap<>(FieldType.class);

    static
    {
        for (FieldType type : FieldType.values())
        {
            // the engine writes the key itself
            if (type != FieldType.KEY)
                SCHEMAS.put(type, Schema.of(LuceneDocuments.translate(anyValue(type))));
        }
    }

    private static FieldValue anyValue(FieldType type)
    {
        FieldDescription field = FieldDescription.of("any", type);
        switch (type.values)
        {
            case MARK:
                return FieldValue.mark(field);
            case BOOLEAN:
                return FieldValue.ofBoolean(field, true);
            case BYTES:
            case POINT:
                return FieldValue.ofBytes(field, Bytes.wrap(new byte[FieldType.POINT_LENGTH]));
            case LONG:
            case INT:
                return FieldValue.ofLong(field, 0);
            case DOUBLE:
                return FieldValue.ofDouble(field, 0);
            case TOKENS:
                return FieldValue.ofTokens(field, List.of());
            default:
                throw new AssertionError(type);
        }
    }

    private final Map<String, Schema> known = new ConcurrentHashMap<>();

    /**
     * @param segment the fields of a segment of the shard
     */
    synchronized void add(FieldInfos segment)
    {
        for (FieldInfo field : segment)
            known.putIfAbsent(field.name, Schema.of(field));
    }

    synchronized void clear()
    {
        known.clear();
    }

    /**
     * @return true when the field is known, and stored as those of type {@link FieldType#VERSION}
     */
    boolean isVersion(String name)
    {
        Schema schema = known.get(name);
        return schema != null && schema.isSameAs(SCHEMAS.get(FieldType.VERSION));
    }

    /**
     * Learns the fields that are new, unless it refuses the document.
     *
     * @throws RefusedException when Lucene would refuse the document
     */
    void check(DocumentKey key, Collection<FieldValue> values)
    {
        checkLength(FieldDescription.KEY, key.term());
        Set<String> singleValued = new HashSet<>();
        boolean hasNewFields = false;
        for (FieldValue value : values)
        {
            FieldDescription field = value.field();
            if (field.name().equals(FieldDescription.KEY.name()) || field.name().equals(FieldDescription.TOKEN.name()))
                throw new RefusedException("Field " + field + " is written by the engine");
            checkContent(value);
            if (field.type().isSingleValued() && !singleValued.add(field.name()))
                throw new RefusedException("Field " + field + " has two values");
            Schema schema = known.get(field.name());
            if (schema == null)
                hasNewFields = true;
            else
                checkSchema(field, schema);
        }
        if (hasNewFields)
            learn(values);
    }

    /**
     * Two documents may bring the same new field at the same time, so it is looked up again.
     */
    private synchronized void learn(Collection<FieldValue> values)
    {
        Map<String, Schema> learned = new HashMap<>();
        for (FieldValue value : values)
        {
            FieldDescription field = value.field();
            Schema schema = known.get(field.name());
            if (schema == null)
                schema = learned.putIfAbsent(field.name(), SCHEMAS.get(field.type()));
            if (schema != null)
                checkSchema(field, schema);
        }
        known.putAll(learned);
    }

    private static void checkSchema(FieldDescription field, Schema schema)
    {
        if (!SCHEMAS.get(field.type()).isSameAs(schema))
            throw new RefusedException("Field " + field + " has another type than " + field.type()
                                               + " in this shard");
    }

    private static void checkContent(FieldValue value)
    {
        FieldDescription field = value.field();
        switch (field.type())
        {
            case TEXT:
            case TEXT_WITHOUT_NORMS:
                long position = -1;
                for (TextToken token : value.tokens())
                {
                    checkLength(field, token.term());
                    position += token.positionIncrement();
                }
                if (position > IndexWriter.MAX_POSITION)
                    throw new RefusedException("Field " + field + " has the last position " + position);
                break;
            case TERMS:
            case KEYWORD:
            case SORT_KEY:
            case BYTES_VALUES:
                checkLength(field, value.bytesValue());
                break;
            default:
                // of a fixed length, or without a limit that matters
        }
    }

    private static void checkLength(FieldDescription field, Bytes term)
    {
        if (term.length() > IndexWriter.MAX_TERM_LENGTH)
            throw new RefusedException("Field " + field + " has a value of " + term.length()
                                               + " bytes, more than " + IndexWriter.MAX_TERM_LENGTH);
    }
}
