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
import java.util.function.Function;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.store.ByteBuffersDirectory;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ShardFieldsTest
{
    private static final DocumentKey KEY = DocumentKey.of(Bytes.wrap((byte) 1), Bytes.wrap((byte) 2), 3);
    private static final Bytes LONGEST = Bytes.wrap(new byte[InMemoryShardEngine.MAX_TERM_LENGTH]);
    private static final Bytes TOO_LONG = Bytes.wrap(new byte[InMemoryShardEngine.MAX_TERM_LENGTH + 1]);

    private final ShardFields fields = new ShardFields();

    private static FieldValue value(FieldType type)
    {
        FieldDescription field = FieldDescription.of("f", type);
        switch (type.values)
        {
            case MARK:
                return FieldValue.mark(field);
            case BOOLEAN:
                return FieldValue.ofBoolean(field, false);
            case BYTES:
            case POINT:
                return FieldValue.ofBytes(field, Bytes.wrap(new byte[FieldType.POINT_LENGTH]));
            case DOUBLE:
                return FieldValue.ofDouble(field, 1);
            case TOKENS:
                return FieldValue.ofTokens(field, List.of(new TextToken(Bytes.wrap((byte) 1), 1)));
            default:
                return FieldValue.ofLong(field, 1);
        }
    }

    private void assertRejected(FieldValue... values)
    {
        assertThatThrownBy(() -> fields.check(KEY, List.of(values))).isInstanceOf(IllegalArgumentException.class)
                                                                    .hasMessageContaining("Field f");
    }

    /**
     * Every pair of types is accepted or refused as by the writer of Lucene, whether the first one is known from a
     * document or from a segment.
     */
    @Test
    public void testTypesAreComparedAsLuceneDoes() throws Exception
    {
        for (FieldType known : FieldType.values())
        {
            for (FieldType other : FieldType.values())
            {
                if (known == FieldType.KEY || other == FieldType.KEY)
                    continue;
                try (ByteBuffersDirectory directory = new ByteBuffersDirectory();
                     IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig((Analyzer) null)))
                {
                    writer.addDocument(LuceneDocuments.translate(value(known)));
                    ShardFields ofSegment = new ShardFields();
                    try (DirectoryReader reader = DirectoryReader.open(writer))
                    {
                        for (LeafReaderContext context : reader.leaves())
                            ofSegment.add(context.reader().getFieldInfos());
                    }
                    ShardFields ofDocument = new ShardFields();
                    ofDocument.check(KEY, List.of(value(known)));

                    boolean accepted = accepts(type -> writer.addDocument(LuceneDocuments.translate(value(type))),
                                               other);
                    assertThat(accepts(type -> ofSegment.check(KEY, List.of(value(type))), other))
                    .as("%s after %s", other, known).isEqualTo(accepted);
                    assertThat(accepts(type -> ofDocument.check(KEY, List.of(value(type))), other))
                    .as("%s after %s", other, known).isEqualTo(accepted);
                    if (known == other)
                        assertThat(accepted).isTrue();
                }
            }
        }
    }

    private interface Taker
    {
        void take(FieldType type) throws Exception;
    }

    private static boolean accepts(Taker taker, FieldType type) throws Exception
    {
        try
        {
            taker.take(type);
            return true;
        }
        catch (IllegalArgumentException e)
        {
            return false;
        }
    }

    @Test
    public void testLengths()
    {
        assertThatThrownBy(() -> fields.check(DocumentKey.of(TOO_LONG, Bytes.wrap((byte) 2), 3), List.of()))
        .isInstanceOf(IllegalArgumentException.class);
        fields.check(DocumentKey.of(LONGEST, TOO_LONG, 3), List.of());

        List<Function<Bytes, FieldValue>> limited = new ArrayList<>();
        for (FieldType type : List.of(FieldType.TERMS, FieldType.KEYWORD, FieldType.SORT_KEY, FieldType.BYTES_VALUES))
            limited.add(bytes -> FieldValue.ofBytes(FieldDescription.of("f", type), bytes));
        for (FieldType type : List.of(FieldType.TEXT, FieldType.TEXT_WITHOUT_NORMS))
            limited.add(bytes -> FieldValue.ofTokens(FieldDescription.of("f", type), List.of(new TextToken(bytes, 1))));
        for (Function<Bytes, FieldValue> field : limited)
        {
            fields.clear();
            assertRejected(field.apply(TOO_LONG));
            fields.check(KEY, List.of(field.apply(LONGEST)));
        }
        fields.clear();
        fields.check(KEY, List.of(FieldValue.ofBytes(FieldDescription.of("f", FieldType.VERSION), TOO_LONG)));
    }

    @Test
    public void testPositions()
    {
        FieldDescription text = FieldDescription.of("f", FieldType.TEXT);
        TextToken first = new TextToken(Bytes.wrap((byte) 1), 1);
        fields.check(KEY, List.of(FieldValue.ofTokens(text, List.of())));
        fields.check(KEY, List.of(FieldValue.ofTokens(text, List.of(first, new TextToken(first.term(),
                                                                                         IndexWriter.MAX_POSITION)))));
        assertRejected(FieldValue.ofTokens(text, List.of(first, first, new TextToken(first.term(),
                                                                                     IndexWriter.MAX_POSITION))));
    }

    @Test
    public void testFieldsOfTheEngine()
    {
        for (FieldValue value : List.of(FieldValue.ofBytes(FieldDescription.KEY, LONGEST),
                                        FieldValue.ofLong(FieldDescription.TOKEN, 1)))
            assertThatThrownBy(() -> fields.check(KEY, List.of(value))).isInstanceOf(IllegalArgumentException.class)
                                                                       .hasMessageContaining("written by the engine");
    }

    @Test
    public void testFieldsOfOneDocument()
    {
        assertRejected(value(FieldType.LONG_VALUE), value(FieldType.LONG_VALUE));
        fields.check(KEY, List.of(value(FieldType.LONG), value(FieldType.LONG)));
        fields.clear();
        assertRejected(value(FieldType.LONG), value(FieldType.KEYWORD));
        // it has decided on nothing
        fields.check(KEY, List.of(value(FieldType.KEYWORD)));
    }
}
