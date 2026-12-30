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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import com.google.common.base.Strings;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.engine.TextToken;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.query.FailingAnalyzer;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextIndexes;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ObjectSizes;

import static org.assertj.core.api.Assertions.assertThat;

public class TextIndexerTest
{
    private static final Logger logger = LoggerFactory.getLogger(TextIndexerTest.class);
    private static final String NONCE = "00".repeat(16);
    private static final DocumentKey KEY = DocumentBuilder.key(ByteBufferUtil.bytes("key"), 5);
    private static final String OTHER = "11".repeat(16);

    private static TextIndex index(String nonce, String analyzer, String... paths)
    {
        List<PathPattern> patterns = new ArrayList<>();
        for (String path : paths)
            patterns.add(PathPattern.parse(path));
        // what the queries use changes no document
        return new TextIndex("ks.t.i", nonce, patterns, LuceneTextAnalyzer.forIndex(analyzer),
                             LuceneTextAnalyzer.forQueries("lowercase"));
    }

    private static DocumentSettings settings(int maxTokens, TextIndex... indexes)
    {
        return DocumentSettings.builder().idType(UTF8Type.instance).textIndexes(new TextIndexes(List.of(indexes)))
                               .maxAnalyzedTokens(maxTokens).build();
    }

    private static PathIndexValues values(DocumentSettings settings, String json) throws Exception
    {
        ByteBuffer text = ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8));
        return settings.pathIndexer.valuesOf(KEY, DocumentParser.parse(text, 100, DocumentParser.UNLIMITED_VALUES,
                                                                       IndexedPaths.EVERYTHING));
    }

    private static List<TextToken> tokens(Object... termsAndIncrements)
    {
        List<TextToken> tokens = new ArrayList<>();
        for (int i = 0; i < termsAndIncrements.length; i += 2)
            tokens.add(new TextToken((Bytes) termsAndIncrements[i], (Integer) termsAndIncrements[i + 1]));
        return tokens;
    }

    private static Bytes term(String word)
    {
        return Bytes.wrap(word.getBytes(StandardCharsets.UTF_8));
    }

    private static Bytes term(int path, String word)
    {
        return Bytes.wrap(Encodings.pathTokenTerm(path, word.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    public void testTokensOfAnIndexWithSeveralPaths() throws Exception
    {
        DocumentSettings settings = settings(100, index(NONCE, "standard", "b.*", "a"));
        PathIndexValues values = values(settings, "{\"a\":\"Red, fox\"," +
                                                  "\"b\":{\"x\":\"?!\",\"y\":[\"dog\",5,\"fox\"]}}");
        // in the order of the entries, with a gap after each value, also one without a token
        assertThat(values.textFields)
        .containsExactly(FieldValue.ofTokens(Fields.text(NONCE), tokens(term("dog"), 101, term("fox"), 101,
                                                                        term("red"), 101, term("fox"), 1)),
                         FieldValue.ofTokens(Fields.textByPath(NONCE), tokens(term(0, "dog"), 101,
                                                                              term(0, "fox"), 101,
                                                                              term(1, "red"), 101,
                                                                              term(1, "fox"), 1)));
        assertThat(values.analysisCuts).isEmpty();
    }

    @Test
    public void testDocumentsWithoutAToken() throws Exception
    {
        DocumentSettings settings = settings(100, index(NONCE, "standard", "a"), index(OTHER, "standard", "b", "c"));
        for (String json : List.of("{}", "{\"a\":5}", "{\"a\":\"--\",\"b\":{\"c\":\"x\"}}"))
        {
            PathIndexValues values = values(settings, json);
            assertThat(values.textFields).as(json).isEmpty();
            assertThat(values.analysisCuts).as(json).isEmpty();
        }
    }

    @Test
    public void testMaxTokens() throws Exception
    {
        DocumentSettings settings = settings(3, index(NONCE, "standard", "a", "b"), index(OTHER, "standard", "c"));
        PathIndexValues values = values(settings, "{\"a\":\"1 2\",\"b\":\"3\",\"c\":\"1 2 3 4\"}");
        assertThat(values.textFields)
        .containsExactly(FieldValue.ofTokens(Fields.text(NONCE), tokens(term("1"), 1, term("2"), 1, term("3"), 101)),
                         FieldValue.ofTokens(Fields.textByPath(NONCE), tokens(term(0, "1"), 1, term(0, "2"), 1,
                                                                              term(1, "3"), 101)),
                         FieldValue.ofTokens(Fields.text(OTHER), tokens(term("1"), 1, term("2"), 1, term("3"), 1)));
        // that of the first index is whole: the limit is of each
        assertThat(values.analysisCuts).containsExactly(DocumentSettings.analysisCut(OTHER));
    }

    /**
     * The heap of the tokens is below its bound, and not far below it for the shortest ones.
     */
    @Test
    public void testBoundOfTheHeap() throws Exception
    {
        int limit = 10_000;
        double worst = 0;
        String grams = "{\"tokenizer\":{\"name\":\"ngram\",\"args\":{\"minGramSize\":\"1\",\"maxGramSize\":\"20\"}}}";
        String shingles = "{\"tokenizer\":{\"name\":\"whitespace\"},\"filters\":[{\"name\":\"shingle\"," +
                          "\"args\":{\"maxShingleSize\":\"4\"}}]}";
        String keyword = "{\"tokenizer\":{\"name\":\"keyword\"}}";
        for (String analyzer : List.of("whitespace", "standard", keyword, grams, shingles))
        {
            for (String[] paths : new String[][]{ { "a" }, { "a", "b" } })
            {
                TextIndex index = index(NONCE, analyzer, paths);
                DocumentSettings settings = settings(limit, index);
                for (int length : new int[]{ 1, 2, 6, 7, 14, 15, 100, 8_192, 100_000 })
                {
                    for (int words : new int[]{ 1, 10, 1_000, 20_000 })
                    {
                        if ((long) length * words > 1_000_000)
                            continue;
                        String json = "{\"a\":\"" + Strings.repeat(Strings.repeat("x", length) + ' ', words) + "\"}";
                        PathIndexValues values = values(settings, json);
                        long heap = ObjectSizes.measureDeep(values);
                        long bound = settings.analysisBound(json.length());
                        String shape = String.format("%s on %d words of %d bytes, %d paths", analyzer, words, length,
                                                     paths.length);
                        // what each document has, with or without tokens, is in the bound of the description
                        assertThat(heap).as(shape).isLessThan(bound + 1_000);
                        // not of what the analysis itself takes
                        double share = (double) heap / (bound - index.bufferBytes(json.length()));
                        if (words >= 1_000 && share > worst)
                        {
                            worst = share;
                            logger.info("{}: {} bytes of heap, {}% of the bound", shape, heap, Math.round(share * 100));
                        }
                    }
                }
            }
        }
        assertThat(worst).isGreaterThan(0.6);
        assertThat(settings(limit).analysisBound(1_000)).isZero();
        assertThat(settings(limit, index(NONCE, grams, "a", "b")).analysisBound(Integer.MAX_VALUE)).isPositive();
        // one analysis follows the other: the largest buffers, and the tokens of both
        TextIndex first = index(NONCE, "whitespace", "a");
        TextIndex second = index(OTHER, shingles, "b");
        long buffers = second.bufferBytes(1_000);
        assertThat(buffers).isGreaterThan(first.bufferBytes(1_000));
        assertThat(settings(limit, first, second).analysisBound(1_000))
        .isEqualTo(settings(limit, first).analysisBound(1_000) - first.bufferBytes(1_000)
                   + settings(limit, second).analysisBound(1_000));
    }

    /** Whatever a document has at the paths, it tells which indexes looked, so that no build reads its row for them. */
    @Test
    public void testMarksOfTheIndexes() throws Exception
    {
        DocumentSettings settings = settings(10, index(NONCE, "standard", "a"), index(OTHER, "standard", "b"));
        DocumentBuilder builder = new DocumentBuilder(settings, DedicatedPaths.create(10, List.of()));
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, 2, 0, 4, null), 6, false);
        for (String json : List.of("{\"a\":\"x\"}", "{\"a\":\"?\",\"b\":5}", "{}"))
        {
            assertThat(marks(builder.document(KEY, stamp, ByteBufferUtil.bytes(json), false, settings.pathIndexer)))
            .as(json)
            .containsExactly(Bytes.wrap(Encodings.nonceTerm(NONCE)), Bytes.wrap(Encodings.nonceTerm(OTHER)));
        }
        assertThat(marks(builder.document(KEY, stamp, ByteBufferUtil.bytes("{"), false, settings.pathIndexer)))
        .isEmpty();
        // one of which no text is analyzed, as it is not parsed to the end
        DocumentSettings limited = DocumentSettings.builder().idType(UTF8Type.instance)
                                                   .textIndexes(new TextIndexes(List.of(index(NONCE, "standard", "a"))))
                                                   .limits(DocumentLimits.builder().maxArrayLength(3)
                                                                         .maxIndexedValues(3).maxParsedValues(3)
                                                                         .build()).build();
        DocumentDescription cut = new DocumentBuilder(limited, DedicatedPaths.create(10, List.of()))
                                  .document(KEY, stamp, ByteBufferUtil.bytes("{\"a\":\"x\",\"b\":[1,2,3]}"), false);
        assertThat(marks(cut)).containsExactly(Bytes.wrap(Encodings.nonceTerm(NONCE)));
        assertThat(cut.values()).noneMatch(value -> value.field().equals(Fields.text(NONCE)));
    }

    private static List<Bytes> marks(DocumentDescription document)
    {
        List<Bytes> marks = new ArrayList<>();
        for (FieldValue value : document.values())
        {
            if (value.field().equals(Fields.ANALYZED))
                marks.add(value.bytesValue());
        }
        return marks;
    }

    /** An analysis that gives no token ends too. */
    @Test
    public void testTextWithoutTokens() throws Exception
    {
        DocumentSettings settings = settings(10, index(NONCE, "standard", "a"), index(OTHER, "standard", "b"));
        PathIndexValues values = values(settings, "{\"a\":\"" + "? ".repeat(20_000) + "x\",\"b\":\"" +
                                                  "? ".repeat(1_000) + "x\"}");
        assertThat(values.analysisCuts).containsExactly(DocumentSettings.analysisCut(NONCE));
        assertThat(values.textFields).containsExactly(FieldValue.ofTokens(Fields.text(OTHER), tokens(term("x"), 1)));
    }

    /** The other indexes have their part of a document on which an analyzer fails. */
    @Test
    public void testAnalyzerThatFails() throws Exception
    {
        TextIndex failing = new TextIndex("ks.t.i", NONCE, List.of(PathPattern.parse("a")), new FailingAnalyzer(),
                                          new FailingAnalyzer());
        DocumentSettings settings = settings(100, failing, index(OTHER, "standard", "a"));
        PathIndexValues values = values(settings, "{\"a\":[\"x\",\"" + FailingAnalyzer.BAD + "\"]}");
        assertThat(values.analysisCuts).containsExactly(DocumentSettings.analysisCut(NONCE));
        assertThat(values.textFields)
        .containsExactly(FieldValue.ofTokens(Fields.text(NONCE), tokens(term("x"), 1)),
                         FieldValue.ofTokens(Fields.text(OTHER), tokens(term("x"), 1,
                                                                        term(FailingAnalyzer.BAD), 101)));
    }
}
