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

import java.util.ArrayList;
import java.util.List;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.BytesTermAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.BinaryPoint;
import org.apache.lucene.document.DoubleField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.IntField;
import org.apache.lucene.document.KeywordField;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;

/**
 * Translates {@link DocumentDescription}s into the documents of Lucene. Nothing is stored.
 */
final class LuceneDocuments
{
    static final String KEY = FieldDescription.KEY.name();
    static final String TOKEN = FieldDescription.TOKEN.name();

    /** The field that the writer knows as the one of the soft deletes. */
    static final String TOMBSTONE = FieldDescription.TOMBSTONE_NAME;

    private static final org.apache.lucene.document.FieldType TERMS = type(IndexOptions.DOCS, false, true);
    private static final org.apache.lucene.document.FieldType TEXT =
        type(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, true, false);
    private static final org.apache.lucene.document.FieldType TEXT_WITHOUT_NORMS =
        type(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS, true, true);

    private LuceneDocuments()
    {
    }

    private static org.apache.lucene.document.FieldType type(IndexOptions options, boolean tokenized, boolean omitNorms)
    {
        org.apache.lucene.document.FieldType type = new org.apache.lucene.document.FieldType();
        type.setIndexOptions(options);
        type.setTokenized(tokenized);
        type.setOmitNorms(omitNorms);
        type.freeze();
        return type;
    }

    static List<IndexableField> translate(DocumentDescription document)
    {
        DocumentKey key = document.key();
        List<IndexableField> fields = new ArrayList<>(2 * document.values().size() + 5);
        // Lucene keeps the fields before the one for which it rejects a document, and cannot open a segment that has a
        // field with points and no point: the token cannot be rejected
        addIndexedValue(fields, TOKEN, key.token());
        fields.add(terms(KEY, key.term()));
        fields.add(new BinaryDocValuesField(KEY, ref(key.key())));
        if (document.isTombstone())
            fields.add(new NumericDocValuesField(TOMBSTONE, 1));
        for (FieldValue value : document.values())
            add(fields, value);
        return fields;
    }

    static List<IndexableField> translate(FieldValue value)
    {
        List<IndexableField> fields = new ArrayList<>(2);
        add(fields, value);
        return fields;
    }

    static BytesRef ref(Bytes bytes)
    {
        return new BytesRef(bytes.array());
    }

    private static Field terms(String name, Bytes term)
    {
        return new Field(name, ref(term), TERMS);
    }

    private static void addIndexedValue(List<IndexableField> fields, String name, long value)
    {
        fields.add(new LongPoint(name, value));
        fields.add(new NumericDocValuesField(name, value));
    }

    private static void add(List<IndexableField> fields, FieldValue value)
    {
        String name = value.field().name();
        switch (value.field().type())
        {
            case MARK:
            case TERMS:
                fields.add(terms(name, value.bytesValue()));
                break;
            case KEYWORD:
                fields.add(new KeywordField(name, ref(value.bytesValue()), Field.Store.NO));
                break;
            case BOOLEAN:
                fields.add(terms(name, value.bytesValue()));
                fields.add(new NumericDocValuesField(name, value.bytesValue().equals(FieldValue.ONE) ? 1 : 0));
                break;
            case SORT_KEY:
                fields.add(terms(name, value.bytesValue()));
                fields.add(new SortedDocValuesField(name, ref(value.bytesValue())));
                break;
            case TEXT:
                fields.add(new TextField(name, value.tokens(), TEXT));
                break;
            case TEXT_WITHOUT_NORMS:
                fields.add(new TextField(name, value.tokens(), TEXT_WITHOUT_NORMS));
                break;
            case LONG:
                fields.add(new LongField(name, value.longValue(), Field.Store.NO));
                break;
            case DOUBLE:
                fields.add(new DoubleField(name, value.doubleValue(), Field.Store.NO));
                break;
            case INT:
                fields.add(new IntField(name, (int) value.longValue(), Field.Store.NO));
                break;
            case INDEXED_LONG_VALUE:
                addIndexedValue(fields, name, value.longValue());
                break;
            case BYTES_POINT:
                fields.add(new BinaryPoint(name, value.bytesValue().array()));
                break;
            case LONG_VALUE:
                fields.add(new NumericDocValuesField(name, value.longValue()));
                break;
            case LONG_VALUES:
                fields.add(new SortedNumericDocValuesField(name, value.longValue()));
                break;
            case DOUBLE_VALUES:
                fields.add(new SortedNumericDocValuesField(name,
                                                           NumericUtils.doubleToSortableLong(value.doubleValue())));
                break;
            case BYTES_VALUES:
                fields.add(new SortedSetDocValuesField(name, ref(value.bytesValue())));
                break;
            case VERSION:
                fields.add(new BinaryDocValuesField(name, ref(value.bytesValue())));
                break;
            default:
                throw new IllegalArgumentException("Field " + name + " of type " + value.field().type());
        }
    }

    /**
     * A field whose text has been analyzed before.
     */
    private static final class TextField extends Field
    {
        private TextField(String name, List<TextToken> tokens, org.apache.lucene.document.FieldType type)
        {
            super(name, new Tokens(tokens), type);
        }
    }

    private static final class Tokens extends TokenStream
    {
        private final List<TextToken> tokens;
        private final BytesTermAttribute term = addAttribute(BytesTermAttribute.class);
        private final PositionIncrementAttribute increment = addAttribute(PositionIncrementAttribute.class);
        private int next;

        private Tokens(List<TextToken> tokens)
        {
            this.tokens = tokens;
        }

        @Override
        public boolean incrementToken()
        {
            if (next == tokens.size())
                return false;
            clearAttributes();
            TextToken token = tokens.get(next++);
            term.setBytesRef(ref(token.term()));
            increment.setPositionIncrement(token.positionIncrement());
            return true;
        }

        @Override
        public void reset()
        {
            next = 0;
        }
    }
}
