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
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.FieldsConsumer;
import org.apache.lucene.codecs.FieldsProducer;
import org.apache.lucene.codecs.NormsProducer;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene90.Lucene90PostingsFormat;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.Fields;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.TermState;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.AttributeSource;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.automaton.CompiledAutomaton;

/**
 * The postings of the keys: those of Lucene 9.0, and a bloom filter per field and segment, so that a key is looked up
 * only in the segments that may have it. A merge builds the filter again from the terms of the merged segment.
 * <p>
 * The file of the filters, with the extension {@value #EXTENSION}: the index header of Lucene; the number of fields;
 * for each field its number and its filter ({@link KeyBloomFilter}), whose blocks start at a multiple of 64 bytes in
 * the file; the footer of Lucene. Its whole checksum is verified when the segment is opened: a bit that a damage clears
 * would hide a key.
 * <p>
 * The threads share the filters of a segment, read in place from a memory-mapped file: the filters of an input that is
 * not memory-mapped are copied to the heap when the segment is opened. The filters of a segment being written are in
 * native memory until it is written or given up.
 */
public final class ShardKeyPostingsFormat extends PostingsFormat
{
    static final String NAME = "JsonIndexKey1";
    static final String EXTENSION = "pkb";
    private static final String CODEC = "JsonIndexKeyBloom";
    private static final Logger logger = LoggerFactory.getLogger(ShardKeyPostingsFormat.class);
    static final int VERSION_START = 0;
    static final int VERSION_CURRENT = VERSION_START;

    private final PostingsFormat delegate = new Lucene90PostingsFormat();
    private final int writtenVersion;
    private final int bitsPerKey;
    private final int hashCount;

    /** For the lookup by name. */
    public ShardKeyPostingsFormat()
    {
        this(VERSION_CURRENT);
    }

    /**
     * For the tests: writes another version.
     */
    @VisibleForTesting
    ShardKeyPostingsFormat(int writtenVersion)
    {
        this(writtenVersion, KeyBloomFilter.BITS_PER_KEY, KeyBloomFilter.HASH_COUNT);
    }

    /**
     * For the tests: writes another version, and filters with other bits per key and number of hashes.
     */
    @VisibleForTesting
    ShardKeyPostingsFormat(int writtenVersion, int bitsPerKey, int hashCount)
    {
        super(NAME);
        this.writtenVersion = writtenVersion;
        this.bitsPerKey = bitsPerKey;
        this.hashCount = hashCount;
    }

    private static String fileName(String segment, String suffix)
    {
        return IndexFileNames.segmentFileName(segment, suffix, EXTENSION);
    }

    /**
     * Reads the header of the filters of a segment after their checksum, as the opening of the segment does.
     *
     * @param suffix the suffix of the files of the format in the segment
     */
    static void checkHeader(Directory directory, SegmentInfo segment, String suffix) throws IOException
    {
        try (IndexInput input = directory.openInput(fileName(segment.name, suffix), IOContext.READONCE))
        {
            // a damaged version is not a version that this release does not read
            CodecUtil.checksumEntireFile(input);
            input.seek(0);
            CodecUtil.checkIndexHeader(input, CODEC, VERSION_START, VERSION_CURRENT, segment.getId(), suffix);
        }
    }

    @Override
    public FieldsConsumer fieldsConsumer(SegmentWriteState state) throws IOException
    {
        return new Consumer(delegate.fieldsConsumer(state), state, writtenVersion, bitsPerKey, hashCount);
    }

    @Override
    public FieldsProducer fieldsProducer(SegmentReadState state) throws IOException
    {
        FieldsProducer postings = delegate.fieldsProducer(state);
        IndexInput input = null;
        try
        {
            input = state.directory.openInput(fileName(state.segmentInfo.name, state.segmentSuffix), state.context);
            CodecUtil.checksumEntireFile(input);
            input.seek(0);
            CodecUtil.checkIndexHeader(input, CODEC, VERSION_START, VERSION_CURRENT, state.segmentInfo.getId(),
                                       state.segmentSuffix);
            Map<String, KeyBloomFilter.Reader> filters = readFilters(input, state);
            return new Producer(postings, input, filters);
        }
        catch (Throwable t)
        {
            IOUtils.closeWhileHandlingException(postings, input);
            throw t;
        }
    }

    private static Map<String, KeyBloomFilter.Reader> readFilters(IndexInput input, SegmentReadState state)
    throws IOException
    {
        int count = input.readVInt();
        Map<String, KeyBloomFilter.Reader> filters = new HashMap<>();
        long end = input.length() - CodecUtil.footerLength();
        for (int i = 0; i < count; i++)
        {
            int number = input.readVInt();
            FieldInfo field = state.fieldInfos.fieldInfo(number);
            int hashCount = input.readByte();
            long blocks = input.readVLong();
            long start = IndexOutput.alignOffset(input.getFilePointer(), KeyBloomFilter.BLOCK_BYTES);
            while (input.getFilePointer() < Math.min(start, end))
            {
                if (input.readByte() != 0)
                    throw new CorruptIndexException("Padding of the bloom filter of field " + number + " is not zero",
                                                    input);
            }
            if (field == null || hashCount <= 0 || hashCount > KeyBloomFilter.MAX_HASH_COUNT || blocks <= 0
                || blocks > KeyBloomFilter.MAX_BLOCKS || blocks * KeyBloomFilter.BLOCK_BYTES > end - start
                || filters.containsKey(field.name))
                throw new CorruptIndexException("Bloom filter of field " + number + " with " + hashCount +
                                                " hashes and " + blocks + " blocks", input);
            long length = blocks * KeyBloomFilter.BLOCK_BYTES;
            RandomAccessInput bits = input.randomAccessSlice(start, length);
            if (!KeyBloomFilter.isMapped(bits))
            {
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                                 "Bloom filters of the keys copied to the heap: the input {} is not memory-mapped",
                                 bits.getClass().getName());
                ByteBuffersDataOutput copy = new ByteBuffersDataOutput();
                copy.copyBytes(input.slice("bloom filter of field " + number, start, length), length);
                bits = copy.toDataInput();
            }
            filters.put(field.name, new KeyBloomFilter.Reader(bits, hashCount, blocks));
            input.seek(start + length);
        }
        if (input.getFilePointer() != end)
            throw new CorruptIndexException("Bloom filters end at " + input.getFilePointer() + " instead of " + end,
                                            input);
        return filters;
    }

    private static final class Consumer extends FieldsConsumer
    {
        private final FieldsConsumer postings;
        private final SegmentWriteState state;
        private final int version;
        private final int bitsPerKey;
        private final int hashCount;
        private final List<Integer> numbers = new ArrayList<>();
        private final List<KeyBloomFilter.Writer> filters = new ArrayList<>();
        /** False after a failed write: the segment is given up, and no file of filters is written. */
        private boolean written = true;
        private boolean closed;

        private Consumer(FieldsConsumer postings, SegmentWriteState state, int version, int bitsPerKey, int hashCount)
        {
            this.postings = postings;
            this.state = state;
            this.version = version;
            this.bitsPerKey = bitsPerKey;
            this.hashCount = hashCount;
        }

        @Override
        public void write(Fields fields, NormsProducer norms) throws IOException
        {
            written = false;
            postings.write(fields, norms);
            PostingsEnum documents = null;
            for (String field : fields)
            {
                Terms terms = fields.terms(field);
                if (terms == null)
                    continue;
                // a key has one document: there are no more keys than documents
                KeyBloomFilter.Writer filter =
                    new KeyBloomFilter.Writer(state.segmentInfo.maxDoc(), bitsPerKey, hashCount);
                filters.add(filter);
                numbers.add(state.fieldInfos.fieldInfo(field).number);
                TermsEnum iterator = terms.iterator();
                BytesRef term;
                while ((term = iterator.next()) != null)
                {
                    // a merge gives the terms of the removed documents too
                    documents = iterator.postings(documents, PostingsEnum.NONE);
                    if (documents.nextDoc() != DocIdSetIterator.NO_MORE_DOCS)
                        filter.add(term);
                }
            }
            written = true;
        }

        @Override
        public void close() throws IOException
        {
            if (closed)
                return;
            closed = true;
            try
            {
                if (written)
                    writeFilters();
            }
            finally
            {
                try
                {
                    postings.close();
                }
                finally
                {
                    for (KeyBloomFilter.Writer filter : filters)
                        filter.close();
                    filters.clear();
                }
            }
        }

        private void writeFilters() throws IOException
        {
            try (IndexOutput output = state.directory.createOutput(fileName(state.segmentInfo.name,
                                                                            state.segmentSuffix), state.context))
            {
                CodecUtil.writeIndexHeader(output, CODEC, version, state.segmentInfo.getId(), state.segmentSuffix);
                output.writeVInt(filters.size());
                for (int i = 0; i < filters.size(); i++)
                {
                    output.writeVInt(numbers.get(i));
                    filters.get(i).write(output);
                }
                CodecUtil.writeFooter(output);
            }
        }
    }

    private static final class Producer extends FieldsProducer
    {
        private final FieldsProducer postings;
        private final IndexInput input;
        private final Map<String, KeyBloomFilter.Reader> filters;

        private Producer(FieldsProducer postings, IndexInput input, Map<String, KeyBloomFilter.Reader> filters)
        {
            this.postings = postings;
            this.input = input;
            this.filters = filters;
        }

        @Override
        public Iterator<String> iterator()
        {
            return postings.iterator();
        }

        @Override
        public Terms terms(String field) throws IOException
        {
            Terms terms = postings.terms(field);
            if (terms == null)
                return null;
            KeyBloomFilter.Reader filter = filters.get(field);
            if (filter == null)
                throw new CorruptIndexException("No bloom filter for field " + field, input);
            return new FilteredTerms(terms, filter);
        }

        @Override
        public int size()
        {
            return postings.size();
        }

        @Override
        public void checkIntegrity() throws IOException
        {
            postings.checkIntegrity();
            CodecUtil.checksumEntireFile(input.clone());
        }

        @Override
        public void close() throws IOException
        {
            IOUtils.close(postings, input);
        }
    }

    private static final class FilteredTerms extends Terms
    {
        private final Terms terms;
        private final KeyBloomFilter.Reader filter;

        private FilteredTerms(Terms terms, KeyBloomFilter.Reader filter)
        {
            this.terms = terms;
            this.filter = filter;
        }

        @Override
        public TermsEnum iterator() throws IOException
        {
            return new FilteredTermsEnum(terms, filter);
        }

        @Override
        public TermsEnum intersect(CompiledAutomaton compiled, BytesRef startTerm) throws IOException
        {
            return terms.intersect(compiled, startTerm);
        }

        @Override
        public long size() throws IOException
        {
            return terms.size();
        }

        @Override
        public long getSumTotalTermFreq() throws IOException
        {
            return terms.getSumTotalTermFreq();
        }

        @Override
        public long getSumDocFreq() throws IOException
        {
            return terms.getSumDocFreq();
        }

        @Override
        public int getDocCount() throws IOException
        {
            return terms.getDocCount();
        }

        @Override
        public boolean hasFreqs()
        {
            return terms.hasFreqs();
        }

        @Override
        public boolean hasOffsets()
        {
            return terms.hasOffsets();
        }

        @Override
        public boolean hasPositions()
        {
            return terms.hasPositions();
        }

        @Override
        public boolean hasPayloads()
        {
            return terms.hasPayloads();
        }

        @Override
        public BytesRef getMin() throws IOException
        {
            return terms.getMin();
        }

        @Override
        public BytesRef getMax() throws IOException
        {
            return terms.getMax();
        }

        @Override
        public Object getStats() throws IOException
        {
            return terms.getStats();
        }
    }

    /**
     * Opens the terms of the segment only when the filter does not exclude the term that is looked up. Only
     * {@link #seekExact(BytesRef)} asks the filter: {@code seekCeil}, {@code next}, the seeks by ord and by
     * {@link TermState}, and {@link Terms#intersect} go to the terms, as the sorted resolution of the term deletes of
     * Lucene does.
     */
    private static final class FilteredTermsEnum extends TermsEnum
    {
        private final Terms terms;
        private final KeyBloomFilter.Reader filter;
        private final long[] hash = new long[2];
        private TermsEnum in;

        private FilteredTermsEnum(Terms terms, KeyBloomFilter.Reader filter)
        {
            this.terms = terms;
            this.filter = filter;
        }

        private TermsEnum in() throws IOException
        {
            if (in == null)
                in = terms.iterator();
            return in;
        }

        @Override
        public boolean seekExact(BytesRef text) throws IOException
        {
            return filter.mayContain(text, hash) && in().seekExact(text);
        }

        @Override
        public AttributeSource attributes()
        {
            try
            {
                return in().attributes();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public SeekStatus seekCeil(BytesRef text) throws IOException
        {
            return in().seekCeil(text);
        }

        @Override
        public void seekExact(long ord) throws IOException
        {
            in().seekExact(ord);
        }

        @Override
        public void seekExact(BytesRef term, TermState state) throws IOException
        {
            in().seekExact(term, state);
        }

        @Override
        public BytesRef next() throws IOException
        {
            return in().next();
        }

        @Override
        public BytesRef term() throws IOException
        {
            return in().term();
        }

        @Override
        public long ord() throws IOException
        {
            return in().ord();
        }

        @Override
        public int docFreq() throws IOException
        {
            return in().docFreq();
        }

        @Override
        public long totalTermFreq() throws IOException
        {
            return in().totalTermFreq();
        }

        @Override
        public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException
        {
            return in().postings(reuse, flags);
        }

        @Override
        public ImpactsEnum impacts(int flags) throws IOException
        {
            return in().impacts(flags);
        }

        @Override
        public TermState termState() throws IOException
        {
            return in().termState();
        }
    }
}
