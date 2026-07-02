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
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.commons.lang3.mutable.MutableLong;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter;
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

    private final TrieTermsDictionaryWriter termsDictionaryWriter;
    private final PostingsWriter postingsWriter;
    private final DocLengthsWriter docLengthsWriter;
    private final boolean writeFrequencies;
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
        this.termsDictionaryWriter = new TrieTermsDictionaryWriter(components);
        this.writeFrequencies = writeFrequencies;
        this.postingsWriter = new PostingsWriter(components, writeFrequencies);
        this.docLengthsWriter = writeDocLengths && components.version().onOrAfter(Version.BM25_EARLIEST)
                                ? new DocLengthsWriter(components)
                                : null;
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

        while (terms.hasNext())
        {
            ByteComparable term = terms.next();
            try (PostingList postings = terms.postings())
            {
                final long offset = postingsWriter.write(postings);
                if (offset >= 0)
                    termsDictionaryWriter.add(term, offset);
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
        // Record whether this segment's postings interleave term frequencies so readers don't have to guess from
        // the format version (see HAS_TERM_FREQUENCIES).
        components.put(IndexComponentType.POSTING_LISTS, -1, postingsOffset, postingsLength,
                       Map.of(HAS_TERM_FREQUENCIES, Boolean.toString(writeFrequencies)));
        components.put(IndexComponentType.TERMS_DATA, termsRoot, termsOffset, termsLength, map);

        // Write doc lengths
        if (docLengthsWriter != null)
        {
            long docLengthsOffset = docLengthsWriter.getStartOffset();
            docLengthsWriter.writeDocLengths(docLengths);
            long docLengthsLength = docLengthsWriter.getFilePointer() - docLengthsOffset;
            components.put(IndexComponentType.DOC_LENGTHS, -1, docLengthsOffset, docLengthsLength);
        }

        return components;
    }

    @Override
    public void close() throws IOException
    {
        postingsWriter.close();
        termsDictionaryWriter.close();
        if (docLengthsWriter != null)
            docLengthsWriter.close();
    }

    /**
     * @return total number of row IDs added to posting lists
     */
    public long getPostingsCount()
    {
        return postingsAdded;
    }
}
