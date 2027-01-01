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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.model.Cut;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.DocumentWalk;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.index.json.query.IdValue;

/**
 * Makes the documents of a shard. Every key of the shard has one, whatever its row holds.
 * <p>
 * It has no state of its own, and several threads can use it: they share the set of dedicated paths.
 */
public final class DocumentBuilder
{
    /** Of a document that never expires and is never purged. */
    private static final long NEVER = Long.MAX_VALUE;
    /** Of a version that no memtable has to confirm. */
    private static final long NO_EPOCH = 0;

    private final DocumentSettings settings;
    private final DedicatedPaths dedicatedPaths;
    private final TypedValueEncoder encoder;

    public DocumentBuilder(DocumentSettings settings, DedicatedPaths dedicatedPaths)
    {
        this.settings = settings;
        this.dedicatedPaths = dedicatedPaths;
        this.encoder = new TypedValueEncoder(settings.maxExactBytes);
    }

    /** @return what it makes the documents with */
    public DocumentSettings settings()
    {
        return settings;
    }

    /**
     * @param key the serialized key, which is copied; its position is not changed
     */
    public static DocumentKey key(ByteBuffer key, long token)
    {
        byte[] bytes = new byte[key.remaining()];
        key.duplicate().get(bytes);
        Bytes term = Bytes.wrap(Encodings.keyTerm(key));
        return Encodings.isKeyHashed(key) ? DocumentKey.withHashedTerm(term, Bytes.wrap(bytes), token)
                                          : DocumentKey.of(term, Bytes.wrap(bytes), token);
    }

    /**
     * As {@link #document(DocumentKey, DocumentStamp, ByteBuffer, boolean, PathIndexer)}, with what the path indexes of
     * the settings add.
     */
    public DocumentDescription document(DocumentKey key, DocumentStamp stamp, ByteBuffer json, boolean mustRecheck)
    {
        return document(key, stamp, json, mustRecheck, settings.pathIndexer);
    }

    /**
     * As {@link #document(DocumentKey, DocumentStamp, ByteBuffer, boolean)}, with the vectors too.
     *
     * @param vectors called as the path indexer of the settings
     */
    public DocumentDescription documentWithVectors(DocumentKey key,
                                                   DocumentStamp stamp,
                                                   ByteBuffer json,
                                                   boolean mustRecheck,
                                                   PathIndexer vectors)
    {
        return document(key, stamp, json, mustRecheck,
                        (k, parsed) -> settings.pathIndexer.valuesOf(k, parsed).with(vectors.valuesOf(k, parsed)));
    }

    /**
     * The document of a row with a value. A text that is not valid JSON has a document that matches no filter; of one
     * that is too large to be parsed it is not known whether it is valid.
     *
     * @param json the stored text
     * @param mustRecheck whether the expiration of the row is not certain, so that every query has to look at the row
     * @param pathIndexer called once when the text is parsed to the end and valid, else not called; a vector index that
     * is missing in its answer has no vector
     */
    public DocumentDescription document(DocumentKey key,
                                        DocumentStamp stamp,
                                        ByteBuffer json,
                                        boolean mustRecheck,
                                        PathIndexer pathIndexer)
    {
        List<FieldValue> values = new ArrayList<>();
        addStamp(stamp, values);
        Collector collector = new Collector(values);
        Set<Cut> cuts;
        try
        {
            cuts = DocumentWalk.walk(json, settings.limits, settings.vectorPaths, settings.indexedPaths,
                                     settings.valuePaths, dedicatedPaths.declaredPaths(), collector);
        }
        catch (InvalidJsonException e)
        {
            // thrown before the first value is visited
            values.addAll(settings.noVectors);
            return DocumentDescription.document(key, values);
        }

        values.add(FieldValue.mark(Fields.DOCUMENT));
        if (mustRecheck)
            values.add(FieldValue.mark(Fields.RECHECK));
        addIdFields(key, values);
        values.addAll(settings.analyzedMarks);
        if (collector.document == null)
        {
            for (SortPath path : settings.sortPaths)
                path.addMissing(values);
            addCuts(cuts, List.of(), values);
            values.addAll(settings.noVectors);
            return DocumentDescription.document(key, values);
        }

        cuts = addSortValues(collector.document, cuts, values);
        PathIndexValues pathIndexValues = pathIndexer.valuesOf(key, collector.document);
        values.addAll(pathIndexValues.textFields);
        addCuts(cuts, pathIndexValues.analysisCuts, values);
        values.addAll(pathIndexValues.vectorFields);
        for (int i = 0; i < settings.vectorIndexes.size(); i++)
        {
            if (!pathIndexValues.vectorIndexes.contains(settings.vectorIndexes.get(i)))
                values.add(settings.noVectors.get(i));
        }
        return DocumentDescription.document(key, values);
    }

    /**
     * The document of a deleted row.
     */
    public DocumentDescription tombstone(DocumentKey key, DocumentStamp stamp)
    {
        List<FieldValue> values = new ArrayList<>();
        addStamp(stamp, values);
        values.addAll(settings.noVectors);
        return DocumentDescription.tombstone(key, values);
    }

    /**
     * In the place of a document that the engine rejected. Every query looks at the row.
     */
    public DocumentDescription rejected(DocumentKey key, DocumentStamp stamp)
    {
        List<FieldValue> values = new ArrayList<>();
        addStamp(stamp, values);
        values.add(FieldValue.mark(Fields.RECHECK));
        values.addAll(settings.noVectors);
        return DocumentDescription.document(key, values);
    }

    /**
     * In the place of a document that may not be that of the row. Every query looks at the row, and the document is to
     * be made again.
     *
     * @param version of the document it replaces, or {@code null} to keep none
     * @param isLate whether the document it replaces is late; false when it keeps no version
     * @param pathIndexValues the vectors of the document it replaces; a vector index that is missing has no field.
     * The text is not used
     */
    public DocumentDescription placeholder(DocumentKey key,
                                           @Nullable DocumentVersion version,
                                           boolean isLate,
                                           PathIndexValues pathIndexValues)
    {
        Preconditions.checkArgument(version != null || !isLate, "A late placeholder without a version");
        List<FieldValue> values = new ArrayList<>();
        if (version != null)
            addVersion(version, values);
        addTimes(NEVER, NEVER, NO_EPOCH, values);
        values.add(FieldValue.mark(Fields.RECHECK));
        values.add(FieldValue.mark(Fields.REINDEX));
        if (isLate)
            values.add(FieldValue.mark(Fields.LATE));
        values.addAll(pathIndexValues.vectorFields);
        return DocumentDescription.document(key, values);
    }

    /**
     * @return the vector fields of a document without a vector: -1 for each vector index
     */
    public PathIndexValues withoutVectors()
    {
        PathIndexValues.Builder vectors = PathIndexValues.builder();
        for (String nonce : settings.vectorIndexes)
            vectors.noVector(nonce);
        return vectors.build();
    }

    private static void addStamp(DocumentStamp stamp, List<FieldValue> values)
    {
        addVersion(stamp.version, values);
        addTimes(stamp.version.localDeletionTime(), stamp.version.purgeBase(), stamp.epoch, values);
        if (stamp.isLate)
            values.add(FieldValue.mark(Fields.LATE));
    }

    private static void addVersion(DocumentVersion version, List<FieldValue> values)
    {
        addBytes(Fields.VERSION, version.encode(), values);
    }

    private static void addTimes(long localDeletionTime, long purgeBase, long epoch, List<FieldValue> values)
    {
        values.add(FieldValue.ofLong(Fields.LOCAL_DELETION_TIME, localDeletionTime));
        values.add(FieldValue.ofLong(Fields.PURGE_BASE, purgeBase));
        values.add(FieldValue.ofLong(Fields.EPOCH, epoch));
    }

    /**
     * None when the partition key has several columns, or a type without an order.
     */
    private void addIdFields(DocumentKey key, List<FieldValue> values)
    {
        IdValue id = settings.idType == null ? null : settings.idType.value(ByteBuffer.wrap(key.key().array()));
        if (id == null)
            return;

        if (id.kind() != null)
            addIdValue(id, values);
        addBytes(Fields.ID_SORT_KEY, id.sortKey(settings.sortKeyBytes), values);
    }

    private void addIdValue(IdValue id, List<FieldValue> values)
    {
        switch (id.kind())
        {
            case NULL:
                break;
            case STRING:
                addBytes(Fields.ID_STRING, Encodings.stringTerm(id.utf8(), settings.maxExactBytes), values);
                break;
            case NUMBER:
                Number number = id.number();
                if (number != null)
                    addNumber(Fields.ID_NUMBER, Fields.ID_LARGE_LONG, number, values);
                break;
            case BOOLEAN:
                values.add(FieldValue.ofBoolean(Fields.ID_BOOLEAN, id.bool()));
                break;
            case DATE:
                values.add(FieldValue.ofLong(Fields.ID_DATE, id.millis()));
                break;
            default:
                throw new IllegalArgumentException("No field for a partition key of the kind " + id.kind());
        }
    }

    private static void addNumber(FieldDescription numbers,
                                  FieldDescription largeLongs,
                                  Number number,
                                  List<FieldValue> values)
    {
        values.add(FieldValue.ofDouble(numbers, number.doubleValue()));
        if (Numbers.isLargeLong(number))
            values.add(FieldValue.ofLong(largeLongs, number.longValue()));
    }

    /**
     * @return the cuts, with those of the values left out of the aggregations
     */
    private Set<Cut> addSortValues(ParsedDocument document, Set<Cut> cuts, List<FieldValue> values)
    {
        Set<Cut> allCuts = cuts;
        for (SortPath path : settings.sortPaths)
        {
            boolean isCut = path.addValues(document.root(), settings.sortKeyBytes, settings.limits.maxIndexedValues,
                                           encoder, values);
            if (!isCut || cuts.contains(Cut.AT_ROOT))
                continue;
            if (allCuts == cuts)
                allCuts = new LinkedHashSet<>(cuts);
            allCuts.add(Cut.below(path.path()));
        }
        return allCuts;
    }

    private static void addCuts(Set<Cut> cuts, List<Bytes> analysisCuts, List<FieldValue> values)
    {
        for (Cut cut : cuts)
            addBytes(Fields.CUTS, Encodings.cutTerm(cut), values);
        for (Bytes cut : analysisCuts)
            values.add(FieldValue.ofBytes(Fields.CUTS, cut));
    }

    private static void addBytes(FieldDescription field, byte[] bytes, List<FieldValue> values)
    {
        values.add(FieldValue.ofBytes(field, Bytes.wrap(bytes)));
    }

    /**
     * Adds the fields of the values of one document.
     */
    private final class Collector implements DocumentWalk.Visitor
    {
        private final List<FieldValue> values;
        /** {@code null} until the text is parsed to the end. */
        @Nullable
        private ParsedDocument document;

        private Collector(List<FieldValue> values)
        {
            this.values = values;
        }

        @Override
        public void onDocument(ParsedDocument document)
        {
            this.document = document;
        }

        @Override
        public void onExistence(ValuePath path)
        {
            addBytes(Fields.EXISTS, Encodings.pathTerm(path), values);
        }

        @Override
        public void onValue(ValuePath path, JsonValue value)
        {
            // no query can name it
            if (value.kind() == Kind.OBJECT && settings.indexedPaths.isOnTheWay(path))
                return;
            Bytes pathTerm = Bytes.wrap(Encodings.pathTerm(path));
            values.add(FieldValue.ofBytes(Fields.EXISTS, pathTerm));
            // it has no field of its own, so its path takes no place among the dedicated ones
            if (value.kind() == Kind.NULL)
            {
                values.add(FieldValue.ofBytes(Fields.NULLS, pathTerm));
                return;
            }

            DedicatedPath dedicated = dedicated(path);
            if (dedicated != null)
                addDedicated(dedicated, value);
            else
                addCatchAll(path.hash(), value);
        }

        @Override
        public void onElement(ValuePath arrayPath, JsonValue element)
        {
            // the answer is the one that the array had: it never changes
            DedicatedPath dedicated = dedicated(arrayPath);
            if (dedicated != null)
                addBytes(dedicated.elements, encoder.typedValue(element), values);
            else
                addBytes(Fields.CATCH_ALL, encoder.catchAllElement(arrayPath.hash(), element), values);
        }

        @Override
        public void onMemberValue(ValuePath objectPath, JsonValue value)
        {
            addBytes(Fields.CATCH_ALL, encoder.memberValue(objectPath.hash(), value), values);
        }

        @Nullable
        private DedicatedPath dedicated(ValuePath path)
        {
            return path.hasAllDigitSegment() ? null : dedicatedPaths.findOrAdd(path.escaped());
        }

        private void addDedicated(DedicatedPath path, JsonValue value)
        {
            switch (value.kind())
            {
                case BOOLEAN:
                    values.add(FieldValue.ofBoolean(path.booleans, ((BooleanValue) value).value()));
                    break;
                case NUMBER:
                    addNumber(path.numbers, path.largeLongs, ((NumberValue) value).canonical(), values);
                    break;
                case DATE:
                    values.add(FieldValue.ofLong(path.dates, ((DateValue) value).millis()));
                    break;
                case STRING:
                case UUID:
                case OBJECT_ID:
                    addBytes(path.strings,
                             Encodings.stringTerm(((TextValue) value).text(), settings.maxExactBytes),
                             values);
                    break;
                case ARRAY:
                    addBytes(path.containers, encoder.typedValue(value), values);
                    values.add(FieldValue.ofLong(path.lengths, ((ArrayValue) value).size()));
                    break;
                case OBJECT:
                    addBytes(path.containers, encoder.typedValue(value), values);
                    break;
                default:
                    throw new IllegalArgumentException("No field for the kind " + value.kind());
            }
        }

        private void addCatchAll(byte[] pathHash, JsonValue value)
        {
            addBytes(Fields.CATCH_ALL, encoder.catchAllValue(pathHash, value), values);
            if (value.kind() == Kind.NUMBER)
            {
                double number = ((NumberValue) value).canonical().doubleValue();
                addBytes(Fields.CATCH_ALL_POINTS, Encodings.numberPoint(pathHash, number), values);
            }
            else if (value.kind() == Kind.DATE)
            {
                long millis = ((DateValue) value).millis();
                addBytes(Fields.CATCH_ALL_POINTS, Encodings.datePoint(pathHash, millis), values);
            }
            else if (value.kind() == Kind.ARRAY)
            {
                addBytes(Fields.CATCH_ALL, TypedValueEncoder.catchAllLength(pathHash, value.size()), values);
            }
        }
    }
}
