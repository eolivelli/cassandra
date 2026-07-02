/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.disk.v1;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.v1.postings.PostingsReader;
import org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter;
import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.store.IndexInput;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end tests of the per-index {@code POSITIONS} component ({@code 'index_positions': 'true'}): create an
 * analyzed SAI index at {@link Version#PHRASE_EARLIEST} (GA), insert multi-token texts (repeated tokens, more
 * than 255 repeats, unicode), flush and compact (forcing multiple segments), then open the component off the
 * sstable index segments and verify that the stored positions of every (term, rowId) posting match the positions
 * obtained by re-analyzing the source text. Also verifies the flush-path decision (flush segments carry an empty
 * position-less region marked {@code HAS_POSITIONS=false}) and the absence of the component when the option is
 * off, the version is pre-GA, or the index is not analyzed.
 */
public class PositionsComponentTest extends SAITester
{
    private static final String ANALYZER_OPTIONS = "'index_analyzer': '{\"tokenizer\" : {\"name\" : \"standard\"}}'";

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    private String createAnalyzedIndex(String extraOptions)
    {
        return createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                           "WITH OPTIONS = {" + ANALYZER_OPTIONS + (extraOptions.isEmpty() ? "" : ", " + extraOptions) + '}');
    }

    @Test
    public void testOptionValidation()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text)");

        // accepted on analyzed indexes, both values
        String indexName = createAnalyzedIndex("'index_positions': 'true'");
        dropIndex("DROP INDEX %s." + indexName);
        indexName = createAnalyzedIndex("'index_positions': 'false'");
        dropIndex("DROP INDEX %s." + indexName);

        // rejected on non-analyzed indexes
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' " +
                                             "WITH OPTIONS = {'index_positions': 'true'}"))
        .hasMessageContaining("only valid on analyzed indexes");

        // invalid values rejected
        assertThatThrownBy(() -> createAnalyzedIndex("'index_positions': 'maybe'"))
        .hasMessageContaining("must be 'true' or 'false'");

        // positions may be combined with disabled term frequencies (match_only_text analog): the position
        // lists carry their own counts
        indexName = createAnalyzedIndex("'index_positions': 'true', 'enable_term_frequencies': 'false'");
        dropIndex("DROP INDEX %s." + indexName);
    }

    @Test
    public void testOptionRejectedOnCollections()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val list<text>)");
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' " +
                                             "WITH OPTIONS = {" + ANALYZER_OPTIONS + ", 'index_positions': 'true'}"))
        .hasMessageContaining("not supported on collection");
    }

    @Test
    public void testFlushedAndCompactedSSTablesAtPhraseVersion() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text)");
        String indexName = createAnalyzedIndex("'index_positions': 'true'");
        waitForTableIndexesQueryable();

        Map<Integer, String> texts = insertRows(0, 120);
        flush();

        IndexContext context = getIndexContext(indexName);
        assertNotNull(context);
        assertEquals(Version.PHRASE_EARLIEST, context.version());

        // Flush-path decision (REDUCED SCOPE): the memtable index does not retain positions and values are not
        // re-analyzed at flush, so flush segments have the POSITIONS component (so validation/discovery see a
        // complete build) but it is an empty region marked HAS_POSITIONS=false; a positions consumer must treat
        // these segments as needing a rebuild (compaction).
        for (SSTableIndex sstableIndex : context.getView().getIndexes())
        {
            assertTrue("positions-enabled GA index must track a POSITIONS component",
                       sstableIndex.usedPerIndexComponents().has(IndexComponentType.POSITIONS));
            for (Segment segment : sstableIndex.getSegments())
            {
                SegmentMetadata.ComponentMetadata positionsMetadata =
                        segment.metadata.componentMetadatas.getOptional(IndexComponentType.POSITIONS);
                assertNotNull("flush segment must record POSITIONS metadata", positionsMetadata);
                assertEquals("false", positionsMetadata.attributes.get(PositionsWriter.HAS_POSITIONS));
                assertFalse(PositionsReader.hasPositions(segment.metadata));
                assertNull(PositionsReader.open(segment.indexFiles, segment.metadata));
            }
        }
        assertTrue(verifyChecksum(context));

        // compaction path (SSTableIndexWriter/SegmentBuilder.RAMStringSegmentBuilder), forcing multiple
        // segments per sstable index
        long previous = SegmentBuilder.updateLastValidSegmentRowId(41);
        try
        {
            compact();
            waitForCompactionsFinished();
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(previous);
        }

        verifyPositions(context, texts);
        assertTrue(verifyChecksum(context));

        // the index is still queryable with the extra component present
        assertTrue(execute("SELECT pk FROM %s WHERE val : 'quick'").size() > 0);
    }

    @Test
    public void testOptionOffDoesNotWriteComponent() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text)");
        String indexName = createAnalyzedIndex("");
        waitForTableIndexesQueryable();

        insertRows(0, 50);
        flush();
        compact();
        waitForCompactionsFinished();

        IndexContext context = getIndexContext(indexName);
        assertNotNull(context);
        assertComponentAbsent(context);
        assertTrue(verifyChecksum(context));
        assertTrue(execute("SELECT pk FROM %s WHERE val : 'quick'").size() > 0);
    }

    @Test
    public void testPrePhraseVersionDoesNotWriteComponent() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.LATEST); // FA, the latest pre-GA version

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text)");
        String indexName = createAnalyzedIndex("'index_positions': 'true'");
        waitForTableIndexesQueryable();

        insertRows(0, 50);
        flush();
        compact();
        waitForCompactionsFinished();

        IndexContext context = getIndexContext(indexName);
        assertNotNull(context);
        assertEquals(Version.LATEST, context.version());
        assertComponentAbsent(context);
        assertTrue(verifyChecksum(context));
        assertTrue(execute("SELECT pk FROM %s WHERE val : 'quick'").size() > 0);
    }

    @Test
    public void testNonAnalyzedIndexDoesNotWriteComponent() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.PHRASE_EARLIEST);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();

        for (int pk = 0; pk < 20; pk++)
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", pk, "value" + pk);
        flush();
        compact();
        waitForCompactionsFinished();

        IndexContext context = getIndexContext(indexName);
        assertNotNull(context);
        assertComponentAbsent(context);
        assertTrue(verifyChecksum(context));
        assertEquals(1, execute("SELECT pk FROM %s WHERE val = 'value4'").size());
    }

    private void assertComponentAbsent(IndexContext context)
    {
        boolean sawIndex = false;
        for (SSTableIndex sstableIndex : context.getView().getIndexes())
        {
            sawIndex = true;
            assertFalse("index must not have a POSITIONS component",
                        sstableIndex.usedPerIndexComponents().has(IndexComponentType.POSITIONS));
            for (Segment segment : sstableIndex.getSegments())
            {
                assertNull(segment.metadata.componentMetadatas.getOptional(IndexComponentType.POSITIONS));
                assertFalse(PositionsReader.hasPositions(segment.metadata));
                assertNull(PositionsReader.open(segment.indexFiles, segment.metadata));
            }
        }
        assertTrue("expected at least one sstable index", sawIndex);
    }

    /**
     * @return pk -> inserted text, exercising repeated tokens, a token repeated more than 255 times in a single
     * row (to check that positions record the true count while the posting frequency is capped), unicode tokens
     * and single-token rows.
     */
    private Map<Integer, String> insertRows(int fromKey, int toKey) throws Throwable
    {
        Map<Integer, String> texts = new LinkedHashMap<>();
        for (int pk = fromKey; pk < toKey; pk++)
        {
            String text;
            switch (pk % 4)
            {
                case 0:
                    text = "the quick brown fox jumps over the lazy dog and the quick fox naps p" + pk;
                    break;
                case 1:
                    // unicode tokens, with repeats
                    text = "héllo wörld héllo ça va ça こんにちは p" + pk;
                    break;
                case 2:
                    // more than 255 occurrences of the same token within one row, with occasional gaps
                    StringBuilder sb = new StringBuilder();
                    for (int i = 0; i < 280; i++)
                    {
                        sb.append("spam ");
                        if (i % 7 == 0)
                            sb.append("ham ");
                    }
                    text = sb + "p" + pk;
                    break;
                default:
                    text = "solo p" + pk;
                    break;
            }
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", pk, text);
            texts.put(pk, text);
        }
        return texts;
    }

    /**
     * Re-analyzes every inserted text with the actual index analyzer and verifies, for every (term, rowId)
     * posting of every segment, that the stored positions equal the expected ones. Every expected (term, pk)
     * pair must be seen exactly once across all segments.
     */
    private void verifyPositions(IndexContext context, Map<Integer, String> texts) throws Exception
    {
        // term -> pk -> expected ordered positions
        Map<String, Map<Integer, int[]>> expected = expectedPositions(context, texts);
        long expectedPairs = expected.values().stream().mapToLong(Map::size).sum();
        long seenPairs = 0;

        for (SSTableIndex sstableIndex : context.getView().getIndexes())
        {
            assertTrue(sstableIndex.usedPerIndexComponents().has(IndexComponentType.POSITIONS));
            Version version = sstableIndex.usedPerIndexComponents().version();

            for (Segment segment : sstableIndex.getSegments())
            {
                SegmentMetadata metadata = segment.metadata;
                assertTrue("compacted GA segment must store positions", PositionsReader.hasPositions(metadata));

                long termsRoot = metadata.getIndexRoot(IndexComponentType.TERMS_DATA);
                boolean hasFrequencies = Boolean.parseBoolean(metadata.componentMetadatas
                                                              .get(IndexComponentType.POSTING_LISTS)
                                                              .attributes.get(InvertedIndexWriter.HAS_TERM_FREQUENCIES));

                try (PrimaryKeyMap primaryKeyMap = segment.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                     PositionsReader positionsReader = PositionsReader.open(segment.indexFiles, metadata);
                     FileHandle termsData = segment.indexFiles.termsData();
                     FileHandle postingLists = segment.indexFiles.postingLists())
                {
                    assertNotNull(positionsReader);

                    for (Map.Entry<String, Map<Integer, int[]>> termEntry : expected.entrySet())
                    {
                        ByteComparable encodedTerm = version.onDiskFormat()
                                                            .encodeForTrie(UTF8Type.instance.decompose(termEntry.getKey()),
                                                                           UTF8Type.instance);
                        long postingsOffset;
                        try (TrieTermsDictionaryReader trie =
                                     new TrieTermsDictionaryReader(termsData.instantiateRebufferer(null, ReadPattern.SEQUENTIAL),
                                                                   termsRoot,
                                                                   sstableIndex.usedPerIndexComponents().byteComparableVersionFor(IndexComponentType.TERMS_DATA)))
                        {
                            postingsOffset = trie.exactMatch(encodedTerm);
                        }
                        if (postingsOffset == TrieTermsDictionaryReader.NOT_FOUND)
                            continue; // term not present in this segment

                        PositionsReader.TermPositions termPositions = positionsReader.positionsForTerm(postingsOffset);
                        var postingsInput = IndexFileUtils.instance().openInput(postingLists);
                        var summaryInput = IndexFileUtils.instance().openInput(postingLists);
                        try (PostingsReader postings = new PostingsReader(postingsInput,
                                                                          new PostingsReader.BlocksSummary(summaryInput, postingsOffset),
                                                                          hasFrequencies,
                                                                          org.apache.cassandra.index.sai.metrics.QueryEventListeners.NO_OP_POSTINGS_LISTENER))
                        {
                            int segmentRowId;
                            while ((segmentRowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
                            {
                                long sstableRowId = metadata.segmentRowIdOffset + segmentRowId;
                                PrimaryKey primaryKey = primaryKeyMap.primaryKeyFromRowId(sstableRowId);
                                int pk = Int32Type.instance.compose(primaryKey.partitionKey().getKey());

                                int[] expectedForRow = termEntry.getValue().get(pk);
                                assertNotNull("unexpected posting for term '" + termEntry.getKey() + "' pk " + pk, expectedForRow);

                                int[] actual = termPositions.nextPositions();
                                assertArrayEquals("term '" + termEntry.getKey() + "' pk " + pk, expectedForRow, actual);
                                // frequency independence: the stored frequency is capped at 255, positions are not
                                assertEquals(Math.min(expectedForRow.length, 255), postings.frequency());
                                seenPairs++;
                            }
                        }
                    }
                }
            }
        }

        assertEquals("every expected (term, row) pair must be verified exactly once", expectedPairs, seenPairs);

        // sanity check that the dataset actually exercises the frequency cap
        assertTrue("test data must include a term with more than 255 occurrences in one row",
                   expected.entrySet().stream()
                           .flatMap(e -> e.getValue().values().stream())
                           .anyMatch(positions -> positions.length > 255));
    }

    /**
     * Computes the expected positions by re-analyzing every source text with the index's own analyzer, exactly
     * as the write path does.
     */
    private Map<String, Map<Integer, int[]>> expectedPositions(IndexContext context, Map<Integer, String> texts)
    {
        Map<String, Map<Integer, int[]>> expected = new HashMap<>();
        for (Map.Entry<Integer, String> entry : texts.entrySet())
        {
            AbstractAnalyzer analyzer = context.getAnalyzerFactory().create();
            ByteLimitedMaterializer.TokensWithPositions tokens =
                    ByteLimitedMaterializer.materializeTokensWithPositions(analyzer,
                                                                           UTF8Type.instance.decompose(entry.getValue()),
                                                                           context,
                                                                           null);
            assertTrue("test texts must not exceed the analyzed size cap", tokens.tokens.size() > 0);

            Map<String, List<Integer>> byTerm = new HashMap<>();
            for (int i = 0; i < tokens.tokens.size(); i++)
            {
                ByteBuffer token = tokens.tokens.get(i);
                String term = UTF8Type.instance.compose(token.duplicate());
                byTerm.computeIfAbsent(term, t -> new java.util.ArrayList<>()).add(tokens.positions[i]);
            }
            for (Map.Entry<String, List<Integer>> termEntry : byTerm.entrySet())
            {
                int[] positions = termEntry.getValue().stream().mapToInt(Integer::intValue).toArray();
                expected.computeIfAbsent(termEntry.getKey(), t -> new HashMap<>()).put(entry.getKey(), positions);
            }
        }
        return expected;
    }
}
