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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.util.BytesRef;

import static org.assertj.core.api.Assertions.assertThat;

public class LuceneDocumentsTest
{
    private static final Bytes VALUE = Bytes.wrap((byte) 0x0a, (byte) 0xff);
    private static final String TERM = "DOCS NONE 0 without norms [a ff]";

    private static List<String> translate(FieldValue... values)
    {
        DocumentKey key = DocumentKey.of(Bytes.wrap((byte) 1), Bytes.wrap((byte) 2), 3);
        return describe(DocumentDescription.document(key, Arrays.asList(values)));
    }

    private static List<String> describe(DocumentDescription document)
    {
        List<String> fields = new ArrayList<>();
        for (IndexableField field : LuceneDocuments.translate(document))
        {
            IndexableFieldType type = field.fieldType();
            assertThat(type.stored()).isFalse();
            assertThat(type.storeTermVectors()).isFalse();
            BytesRef bytes = field.binaryValue();
            Object value = bytes == null ? field.numericValue() : bytes;
            fields.add(field.name() + ' ' + type.indexOptions() + ' ' + type.docValuesType() + ' '
                       + type.pointDimensionCount() * type.pointNumBytes()
                       + (type.omitNorms() ? " without norms " : " ") + value);
        }
        return fields;
    }

    private static void assertField(FieldType type, FieldValue value, String... expected)
    {
        List<String> fields = translate(value);
        List<String> own = new ArrayList<>();
        for (String field : fields.subList(4, fields.size()))
            own.add(field.substring(field.indexOf(' ') + 1));
        assertThat(own).as(type.toString()).containsExactly(expected);
    }

    private static FieldDescription field(FieldType type)
    {
        return FieldDescription.of("f", type);
    }

    @Test
    public void testFieldsOfEveryDocument()
    {
        String[] expected = { "_token NONE NONE 8 [80 0 0 0 0 0 0 3]", "_token NONE NUMERIC 0 3",
                              "_pk DOCS NONE 0 without norms [1]", "_pk NONE BINARY 0 [2]" };
        assertThat(translate()).containsExactly(expected);

        DocumentKey key = DocumentKey.of(Bytes.wrap((byte) 1), Bytes.wrap((byte) 2), 3);
        List<String> withTombstone = new ArrayList<>(Arrays.asList(expected));
        withTombstone.add("_dead NONE NUMERIC 0 1");
        assertThat(describe(DocumentDescription.tombstone(key, List.of()))).isEqualTo(withTombstone);
    }

    @Test
    public void testFieldTypes()
    {
        assertField(FieldType.MARK, FieldValue.mark(field(FieldType.MARK)), "DOCS NONE 0 without norms [1]");
        assertField(FieldType.TERMS, FieldValue.ofBytes(field(FieldType.TERMS), VALUE), TERM);
        assertField(FieldType.KEYWORD, FieldValue.ofBytes(field(FieldType.KEYWORD), VALUE),
                    "DOCS SORTED_SET 0 without norms [a ff]");
        assertField(FieldType.BOOLEAN, FieldValue.ofBoolean(field(FieldType.BOOLEAN), true),
                    "DOCS NONE 0 without norms [1]", "NONE NUMERIC 0 1");
        assertField(FieldType.BOOLEAN, FieldValue.ofBoolean(field(FieldType.BOOLEAN), false),
                    "DOCS NONE 0 without norms [0]", "NONE NUMERIC 0 0");
        assertField(FieldType.SORT_KEY, FieldValue.ofBytes(field(FieldType.SORT_KEY), VALUE),
                    TERM, "NONE SORTED 0 [a ff]");
        assertField(FieldType.LONG, FieldValue.ofLong(field(FieldType.LONG), 7),
                    "NONE SORTED_NUMERIC 8 [80 0 0 0 0 0 0 7]");
        assertField(FieldType.DOUBLE, FieldValue.ofDouble(field(FieldType.DOUBLE), 1),
                    "NONE SORTED_NUMERIC 8 [bf f0 0 0 0 0 0 0]");
        assertField(FieldType.INT, FieldValue.ofLong(field(FieldType.INT), 7), "NONE SORTED_NUMERIC 4 [80 0 0 7]");
        assertField(FieldType.INDEXED_LONG_VALUE, FieldValue.ofLong(field(FieldType.INDEXED_LONG_VALUE), -1),
                    "NONE NONE 8 [7f ff ff ff ff ff ff ff]", "NONE NUMERIC 0 -1");
        assertField(FieldType.BYTES_POINT,
                    FieldValue.ofBytes(field(FieldType.BYTES_POINT), Bytes.wrap(new byte[FieldType.POINT_LENGTH])),
                    "NONE NONE 16 [0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0]");
        assertField(FieldType.LONG_VALUE, FieldValue.ofLong(field(FieldType.LONG_VALUE), 7), "NONE NUMERIC 0 7");
        assertField(FieldType.LONG_VALUES, FieldValue.ofLong(field(FieldType.LONG_VALUES), 7),
                    "NONE SORTED_NUMERIC 0 7");
        assertField(FieldType.DOUBLE_VALUES, FieldValue.ofDouble(field(FieldType.DOUBLE_VALUES), 1),
                    "NONE SORTED_NUMERIC 0 " + Double.doubleToLongBits(1));
        assertField(FieldType.BYTES_VALUES, FieldValue.ofBytes(field(FieldType.BYTES_VALUES), VALUE),
                    "NONE SORTED_SET 0 [a ff]");
        assertField(FieldType.VERSION, FieldValue.ofBytes(field(FieldType.VERSION), VALUE), "NONE BINARY 0 [a ff]");
    }

    @Test
    public void testAnalyzedText() throws IOException
    {
        List<TextToken> tokens = List.of(new TextToken(VALUE, 1), new TextToken(Bytes.wrap((byte) 5), 0),
                                         new TextToken(Bytes.wrap((byte) 6), 101));
        assertField(FieldType.TEXT, FieldValue.ofTokens(field(FieldType.TEXT), tokens),
                    "DOCS_AND_FREQS_AND_POSITIONS NONE 0 null");
        assertField(FieldType.TEXT_WITHOUT_NORMS, FieldValue.ofTokens(field(FieldType.TEXT_WITHOUT_NORMS), tokens),
                    "DOCS_AND_FREQS_AND_POSITIONS NONE 0 without norms null");

        DocumentKey key = DocumentKey.of(VALUE, VALUE, 3);
        FieldValue text = FieldValue.ofTokens(field(FieldType.TEXT), tokens);
        IndexableField field = LuceneDocuments.translate(DocumentDescription.document(key, List.of(text))).get(4);
        assertThat(field.fieldType().tokenized()).isTrue();
        List<String> found = new ArrayList<>();
        try (TokenStream stream = field.tokenStream(null, null))
        {
            TermToBytesRefAttribute term = stream.getAttribute(TermToBytesRefAttribute.class);
            PositionIncrementAttribute increment = stream.getAttribute(PositionIncrementAttribute.class);
            stream.reset();
            while (stream.incrementToken())
                found.add(term.getBytesRef() + " +" + increment.getPositionIncrement());
            stream.end();
        }
        assertThat(found).containsExactly("[a ff] +1", "[5] +0", "[6] +101");
    }
}
