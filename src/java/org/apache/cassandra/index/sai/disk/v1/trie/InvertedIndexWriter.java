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
package org.apache.cassandra.index.sai.disk.v1.trie;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.commons.lang3.mutable.MutableLong;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.PositionsWriter;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Builds an on-disk inverted index structure: terms dictionary and postings lists.
 */
@NotThreadSafe
public class InvertedIndexWriter implements Closeable
{
    /**
     * Per-segment metadata attribute (attached to the {@link IndexComponentType#POSTING_LISTS} component metadata)
     * recording whether the posting lists of this segment interleave a term frequency with each row id. Readers must
     * derive frequency presence from this attribute (falling back to the historical version/analyzer-based rule for
     * segments written before the attribute existed) rather than from the format version alone, because the
     * 'enable_term_frequencies' index option makes frequency presence a per-segment property.
     */
    public static final String HAS_TERM_FREQUENCIES = "HAS_TERM_FREQUENCIES";

    /**
     * Per-segment metadata attribute (attached to the {@link IndexComponentType#POSTING_LISTS} component metadata)
     * recording whether the posting lists of this segment interleave an element ordinal with each row id
     * (nested-data stage N3.2, opensearch-catchup W2-N3b; see
     * {@link org.apache.cassandra.index.sai.disk.PostingListWithOrdinals}). Only {@code values(col).field}
     * indexes over non-frozen collections of frozen UDT elements written at {@link Version#NESTED_EARLIEST} or
     * later carry ordinals; readers must derive ordinal presence from this attribute — segments written before
     * the attribute existed never have ordinals, which is what makes the per-sstable fallback of
     * {@code CONTAINS ELEMENT} per-element intersection work without rebuilding old indexes.
     */
    public static final String HAS_ORDINALS = "HAS_ORDINALS";

    private final TrieTermsDictionaryWriter termsDictionaryWriter;
    private final PostingsWriter postingsWriter;
    private final DocLengthsWriter docLengthsWriter;
    private final PositionsWriter positionsWriter;
    private final boolean writeFrequencies;
    private final boolean writeOrdinals;
    private long postingsAdded;

    public InvertedIndexWriter(IndexComponents.ForWrite components) throws IOException
    {
        this(components, false);
    }

    public InvertedIndexWriter(IndexComponents.ForWrite components, boolean writeFrequencies) throws IOException
    {
        this(components, writeFrequencies, true);
    }

    public InvertedIndexWriter(IndexComponents.ForWrite components, boolean writeFrequencies, boolean writeDocLengths) throws IOException
    {
        this(components, writeFrequencies, writeDocLengths, false);
    }

    public InvertedIndexWriter(IndexComponents.ForWrite components, boolean writeFrequencies, boolean writeDocLengths, boolean writePositions) throws IOException
    {
        this(components, writeFrequencies, writeDocLengths, writePositions, false);
    }

    /**
     * @param writePositions whether the posting lists given to {@link #writeAll} carry per-posting token
     *        positions (they must implement {@link org.apache.cassandra.index.sai.disk.PostingListWithPositions})
     *        to be persisted in the {@code POSITIONS} component. This is the case for the compaction/full-build
     *        path of a positions-enabled index ({@code 'index_positions': 'true'} at Version GA+). When the
     *        {@code POSITIONS} component is part of the expected build but positions are not available (the
     *        memtable flush path), an empty {@code POSITIONS} region is appended and the segment is marked
     *        {@code HAS_POSITIONS=false}, so discovery/validation still see a complete build.
     * @param writeOrdinals whether the posting lists given to {@link #writeAll} carry per-posting element
     *        ordinals (they must implement {@link org.apache.cassandra.index.sai.disk.PostingListWithOrdinals})
     *        to be interleaved into the {@code POSTING_LISTS} component, allowing repeated row ids (one per
     *        matching element). This is the case for {@code values(col).field} indexes over non-frozen
     *        collections of frozen UDT elements at {@link Version#NESTED_EARLIEST}+ (nested-data stage N3.2);
     *        the segment is marked with the {@code HAS_ORDINALS} attribute accordingly.
     */
    public InvertedIndexWriter(IndexComponents.ForWrite components, boolean writeFrequencies, boolean writeDocLengths, boolean writePositions, boolean writeOrdinals) throws IOException
    {
        this(components, writeFrequencies, writeDocLengths, writePositions, writeOrdinals, null);
    }

    /**
     * @param limiter segment build memory limiter the {@link PositionsWriter} term index is charged to
     *        ({@code null} on paths without one, e.g. memtable flush, which writes no positions)
     */
    public InvertedIndexWriter(IndexComponents.ForWrite components, boolean writeFrequencies, boolean writeDocLengths, boolean writePositions, boolean writeOrdinals,
                               @Nullable NamedMemoryLimiter limiter) throws IOException
    {
        // Four throwing resource acquisitions: a failure part-way (out of disk, fd exhaustion) must close the
        // writers already opened — the caller's try-with-resources never binds on constructor failure, and the
        // outputs are not registered anywhere else for cleanup.
        TrieTermsDictionaryWriter termsDictionaryWriter = null;
        PostingsWriter postingsWriter = null;
        DocLengthsWriter docLengthsWriter = null;
        PositionsWriter positionsWriter = null;
        try
        {
            termsDictionaryWriter = new TrieTermsDictionaryWriter(components);
            postingsWriter = new PostingsWriter(components, writeFrequencies, writeOrdinals);
            docLengthsWriter = writeDocLengths && components.version().onOrAfter(Version.BM25_EARLIEST)
                               ? new DocLengthsWriter(components)
                               : null;
            positionsWriter = writePositions || components.expectedComponentsForVersion().contains(IndexComponentType.POSITIONS)
                              ? new PositionsWriter(components, writePositions, limiter)
                              : null;
        }
        catch (Throwable t)
        {
            org.apache.cassandra.io.util.FileUtils.closeQuietly(java.util.Arrays.asList(termsDictionaryWriter, postingsWriter, docLengthsWriter, positionsWriter));
            throw t;
        }
        this.termsDictionaryWriter = termsDictionaryWriter;
        this.writeFrequencies = writeFrequencies;
        this.writeOrdinals = writeOrdinals;
        this.postingsWriter = postingsWriter;
        this.docLengthsWriter = docLengthsWriter;
        this.positionsWriter = positionsWriter;
    }

    /**
     * Appends a set of terms and associated postings to their respective overall SSTable component files.
     *
     * @param terms an iterator of terms with their associated postings
     *
     * @return metadata describing the location of this inverted index in the overall SSTable
     *         terms and postings component files
     */
    public SegmentMetadata.ComponentMetadataMap writeAll(TermsIterator terms, Int2IntHashMap docLengths) throws IOException
    {
        // Terms and postings writers are opened in append mode with pointers at the end of their respective files.
        long termsOffset = termsDictionaryWriter.getStartOffset();
        long postingsOffset = postingsWriter.getStartOffset();

        boolean interceptPositions = positionsWriter != null && positionsWriter.writesPositions();
        while (terms.hasNext())
        {
            ByteComparable term = terms.next();
            try (PostingList postings = terms.postings())
            {
                PostingList toWrite = postings;
                if (interceptPositions)
                {
                    // Positions are written to the POSITIONS file while the postings are consumed; the
                    // POSTING_LISTS layout is unchanged.
                    positionsWriter.startTerm();
                    toWrite = positionsWriter.intercept(postings);
                }
                final long offset = postingsWriter.write(toWrite);
                if (offset >= 0)
                {
                    termsDictionaryWriter.add(term, offset);
                    if (interceptPositions)
                        positionsWriter.finishTerm(offset);
                }
            }
        }
        postingsAdded = postingsWriter.getTotalPostings();
        MutableLong footerPointer = new MutableLong();
        long termsRoot = termsDictionaryWriter.complete(footerPointer);
        postingsWriter.complete();

        long termsLength = termsDictionaryWriter.getFilePointer() - termsOffset;
        long postingsLength = postingsWriter.getFilePointer() - postingsOffset;

        SegmentMetadata.ComponentMetadataMap components = new SegmentMetadata.ComponentMetadataMap();

        Map<String,String> map = new HashMap<>(2);
        map.put(SAICodecUtils.FOOTER_POINTER, "" + footerPointer.getValue());

        // Postings list file pointers are stored directly in TERMS_DATA, so a root is not needed.
        // Record whether this segment's postings interleave term frequencies and/or element ordinals so readers
        // don't have to guess from the format version (see HAS_TERM_FREQUENCIES / HAS_ORDINALS).
        components.put(IndexComponentType.POSTING_LISTS, -1, postingsOffset, postingsLength,
                       Map.of(HAS_TERM_FREQUENCIES, Boolean.toString(writeFrequencies),
                              HAS_ORDINALS, Boolean.toString(writeOrdinals)));
        components.put(IndexComponentType.TERMS_DATA, termsRoot, termsOffset, termsLength, map);

        // Write doc lengths
        if (docLengthsWriter != null)
        {
            long docLengthsOffset = docLengthsWriter.getStartOffset();
            docLengthsWriter.writeDocLengths(docLengths);
            long docLengthsLength = docLengthsWriter.getFilePointer() - docLengthsOffset;
            components.put(IndexComponentType.DOC_LENGTHS, -1, docLengthsOffset, docLengthsLength);
        }

        // Write the positions term index (or an empty region with HAS_POSITIONS=false on the flush path, where
        // positions are not available; see PositionsWriter).
        if (positionsWriter != null)
            positionsWriter.complete(components);

        return components;
    }

    @Override
    public void close() throws IOException
    {
        postingsWriter.close();
        termsDictionaryWriter.close();
        if (docLengthsWriter != null)
            docLengthsWriter.close();
        if (positionsWriter != null)
            positionsWriter.close();
    }

    /**
     * @return total number of row IDs added to posting lists
     */
    public long getPostingsCount()
    {
        return postingsAdded;
    }
}
