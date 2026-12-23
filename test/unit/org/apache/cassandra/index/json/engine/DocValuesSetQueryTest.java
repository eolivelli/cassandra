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
import java.util.List;
import java.util.TreeSet;

import org.junit.Test;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;

import static org.assertj.core.api.Assertions.assertThat;

public class DocValuesSetQueryTest
{
    private static final String FIELD = "s:p";
    private static final int DOCUMENTS = 100;

    /**
     * Document {@code i} has the values {@code v<i>} and {@code w<i % 3>}, but for each tenth document, which has none.
     */
    private static Directory index() throws IOException
    {
        Directory directory = new ByteBuffersDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig()))
        {
            for (int i = 0; i < DOCUMENTS; i++)
            {
                Document document = new Document();
                document.add(new StringField("id", Integer.toString(i), Field.Store.NO));
                if (i % 10 != 9)
                {
                    document.add(new SortedSetDocValuesField(FIELD, new BytesRef("v" + i)));
                    document.add(new SortedSetDocValuesField(FIELD, new BytesRef("w" + i % 3)));
                }
                writer.addDocument(document);
            }
            writer.forceMerge(1);
        }
        return directory;
    }

    private static DocValuesSetQuery query(String field, String... values)
    {
        TreeSet<BytesRef> sorted = new TreeSet<>();
        for (String value : values)
            sorted.add(new BytesRef(value));
        return new DocValuesSetQuery(field, new ArrayList<>(sorted));
    }

    /**
     * @return the documents of the query in the only segment, read through its two-phase iterator
     */
    private static List<Integer> matches(DirectoryReader reader, DocValuesSetQuery query, long bytes) throws IOException
    {
        IndexSearcher searcher = new IndexSearcher(reader);
        Weight weight = searcher.createWeight(query, ScoreMode.COMPLETE_NO_SCORES, 1);
        LeafReaderContext segment = reader.leaves().get(0);
        ScorerSupplier supplier = weight.scorerSupplier(segment);
        assertThat(supplier.cost()).isPositive();
        Scorer scorer = supplier.get(Long.MAX_VALUE);
        assertThat(scorer).isInstanceOf(DocValuesSetQuery.SetScorer.class);
        assertThat(((DocValuesSetQuery.SetScorer) scorer).bytes()).isEqualTo(bytes);
        List<Integer> found = new ArrayList<>();
        DocIdSetIterator iterator = scorer.iterator();
        int document = iterator.nextDoc();
        while (document != DocIdSetIterator.NO_MORE_DOCS)
        {
            found.add(document);
            document = iterator.nextDoc();
        }
        return found;
    }

    /**
     * The matches before and after the documents checked by their terms, once the ordinals of the set are found, are
     * those of the values; terms absent from the segment match nothing, and documents without values are skipped.
     */
    @Test
    public void testMatchesBeforeAndAfterTheOrdinalsAreFound() throws IOException
    {
        try (Directory directory = index(); DirectoryReader reader = DirectoryReader.open(directory))
        {
            assertThat(reader.leaves()).hasSize(1);
            // 1, 5 and 8 among the first documents checked, 30, 72 and 98 after; 19 and 99 have no values
            DocValuesSetQuery query = query(FIELD, "v1", "v5", "v8", "v19", "v30", "v72", "v98", "v99", "absent");
            assertThat(matches(reader, query, 16 + 8 * 9)).containsExactly(1, 5, 8, 30, 72, 98);

            assertThat(matches(reader, query(FIELD, "absent", "other"), 16 + 8 * 2)).isEmpty();

            List<Integer> second = new ArrayList<>();
            for (int i = 0; i < DOCUMENTS; i++)
            {
                if (i % 3 == 2 && i % 10 != 9)
                    second.add(i);
            }
            assertThat(second.size()).isGreaterThan(DocValuesSetQuery.LOOKED_UP_DOCUMENTS);
            assertThat(matches(reader, query(FIELD, "w2"), 16 + 8)).isEqualTo(second);
        }
    }

    /**
     * A segment without the field has no scorer.
     */
    @Test
    public void testSegmentWithoutTheField() throws IOException
    {
        try (Directory directory = index(); DirectoryReader reader = DirectoryReader.open(directory))
        {
            IndexSearcher searcher = new IndexSearcher(reader);
            Weight weight = searcher.createWeight(query("other", "v1"), ScoreMode.COMPLETE_NO_SCORES, 1);
            assertThat(weight.scorerSupplier(reader.leaves().get(0))).isNull();
            assertThat(weight.scorer(reader.leaves().get(0))).isNull();
        }
    }

    @Test
    public void testEquality()
    {
        assertThat(query(FIELD, "a", "b")).isEqualTo(query(FIELD, "b", "a"))
                                          .hasSameHashCodeAs(query(FIELD, "a", "b"))
                                          .isNotEqualTo(query(FIELD, "a"))
                                          .isNotEqualTo(query("other", "a", "b"));
    }
}
