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
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.slf4j.Logger;

import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.utils.MurmurHash;
import org.apache.cassandra.utils.memory.MemoryUtil;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.DocValuesConsumer;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.FieldsConsumer;
import org.apache.lucene.codecs.FieldsProducer;
import org.apache.lucene.codecs.FieldInfosFormat;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.codecs.perfield.PerFieldPostingsFormat;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexFormatTooNewException;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexFormatTooOldException;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.lucene.util.BytesRef;

import static org.apache.cassandra.index.json.engine.ShardEngineTester.VERSION;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.apply;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.bytes;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.data;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.documentWithEveryFieldType;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.key;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.replace;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.tombstone;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.version;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The formats of the files of a shard: the names that are written, the formats of the keys and of the versions, and
 * what a commit in a format that this release does not have, or damaged files of these formats, do to the opening.
 */
public class ShardCodecTest
{
    private static final String KEYS = ShardKeyPostingsFormat.NAME;
    private static final String DOC_VALUES = "Lucene90";
    /** A field of type version under another name. */
    private static final FieldDescription OTHER_VERSION = FieldDescription.of("other", FieldType.VERSION);

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final List<ShardEngine> opened = new ArrayList<>();
    private InMemoryMergeExecutor merges;
    private LuceneShards shards;

    @Before
    public void createShards()
    {
        merges = new InMemoryMergeExecutor(new ShardEngineTester.Guard());
        shards = shards(null);
    }

    @After
    public void closeAll() throws Exception
    {
        for (ShardEngine engine : opened)
            engine.close();
        assertThat(merges.shutdown(1, TimeUnit.MINUTES)).isTrue();
    }

    /**
     * @param codec the codec of the writers, null for that of the release
     */
    private LuceneShards shards(Codec codec)
    {
        return new LuceneShards(new Settings(), path -> {}, merges)
        {
            @Override
            Codec codec(Predicate<String> isVersion)
            {
                return codec == null ? super.codec(isVersion) : codec;
            }
        };
    }

    private static class Settings implements EngineSettings
    {
        @Override
        public String tableName()
        {
            return "keyspace.table";
        }

        @Override
        public long maxSegmentBytes()
        {
            return 1 << 30;
        }

        @Override
        public int deletesPercentAllowed()
        {
            return 20;
        }

        @Override
        public int purgeMergeThresholdPercent()
        {
            return 10;
        }

        @Override
        public long maxBufferedBytes()
        {
            return 16 << 20;
        }

        @Override
        public long maxReadBytes()
        {
            return 64L << 20;
        }

        @Override
        public void readInReducedMode()
        {
        }

        @Override
        public long maxPatternTerms()
        {
            return 10_000_000;
        }

        @Override
        public void patternTermsRead(long terms)
        {
        }
    }

    /** The clones of the terms of the keys: a term enum takes one when it seeks in the terms dictionary. */
    private final AtomicInteger termSeeks = new AtomicInteger();
    /** The seeks in the terms of the keys, each one at a block of terms. */
    private final AtomicInteger blockSeeks = new AtomicInteger();

    /**
     * @param chunkSize of the mapping of the files
     */
    private LuceneShards countingShards(long chunkSize)
    {
        return new LuceneShards(new Settings(), path -> {}, merges)
        {
            @Override
            Directory openLuceneDirectory(Path path) throws IOException
            {
                return new FilterDirectory(new MMapDirectory(path, chunkSize))
                {
                    @Override
                    public IndexInput openInput(String name, IOContext context) throws IOException
                    {
                        IndexInput input = super.openInput(name, context);
                        if (!name.contains("_" + KEYS + "_") || !name.endsWith(".tim"))
                            return input;
                        return new FilterIndexInput(input.toString(), input)
                        {
                            @Override
                            public IndexInput clone()
                            {
                                termSeeks.incrementAndGet();
                                return seeking(in.clone());
                            }
                        };
                    }
                };
            }
        };
    }

    /**
     * @return the input, which counts its seeks and those of its clones in {@link #blockSeeks}
     */
    private IndexInput seeking(IndexInput input)
    {
        return new FilterIndexInput(input.toString(), input)
        {
            @Override
            public void seek(long position) throws IOException
            {
                blockSeeks.incrementAndGet();
                super.seek(position);
            }

            @Override
            public IndexInput clone()
            {
                return seeking(in.clone());
            }
        };
    }

    private Path directory(String name)
    {
        return folder.getRoot().toPath().resolve(name);
    }

    private ShardEngine create(LuceneShards shards, String name) throws IOException
    {
        ShardEngine engine = shards.create(directory(name), data("created"), ShardRole.SERVING);
        opened.add(engine);
        return engine;
    }

    private ShardEngine open(String name) throws IOException
    {
        ShardEngine engine = shards.open(directory(name), ShardRole.SERVING);
        opened.add(engine);
        return engine;
    }

    private SegmentInfos lastCommit(String name) throws IOException
    {
        try (Directory directory = FSDirectory.open(directory(name)))
        {
            return SegmentInfos.readLatestCommit(directory);
        }
    }

    private Map<String, FieldInfo> fields(String name, SegmentCommitInfo segment) throws IOException
    {
        Map<String, FieldInfo> fields = new HashMap<>();
        try (Directory directory = FSDirectory.open(directory(name)))
        {
            for (FieldInfo field : ShardCodec.fieldInfos(directory, segment))
                fields.put(field.name, field);
        }
        return fields;
    }

    /** Segments written by the engine and by a merge, with fields of every type. */
    private void writeSegments(ShardEngine engine) throws IOException
    {
        apply(engine, documentWithEveryFieldType(1), replace(2, version("2"), FieldValue.ofBytes(OTHER_VERSION,
                                                                                                  bytes("o"))));
        engine.refresh();
        apply(engine, documentWithEveryFieldType(3), tombstone(4, version("4")), DocumentUpdate.remove(key(2)));
        engine.refresh();
        engine.commit(() -> data("written"));
        apply(engine, documentWithEveryFieldType(5), DocumentUpdate.remove(key(3)));
        engine.expungeDeletes(() -> false);
        engine.commit(() -> data("merged"));
    }

    @Test
    public void testSegmentsHaveThePinnedFormats() throws Exception
    {
        ShardEngine engine = create(shards, "shard");
        writeSegments(engine);
        // the types of the fields are those that the opening reads
        engine.close();
        engine = open("shard");
        apply(engine, replace(7, version("7"), FieldValue.ofBytes(OTHER_VERSION, bytes("p"))),
              DocumentUpdate.remove(key(5)));
        engine.expungeDeletes(() -> false);
        engine.commit(() -> data("opened again"));
        SegmentInfos commit = lastCommit("shard");
        assertThat(commit.size()).isGreaterThan(0);
        Set<String> sources = new TreeSet<>();
        for (SegmentCommitInfo segment : commit)
        {
            sources.add(segment.info.getDiagnostics().get("source"));
            assertThat(segment.info.getCodec().getName()).isEqualTo("Lucene95");
            Map<String, FieldInfo> fields = fields("shard", segment);
            String lookedUp = fields.get(FieldDescription.KEY.name())
                                    .getAttribute(PerFieldDocValuesFormat.PER_FIELD_SUFFIX_KEY);
            for (FieldInfo field : fields.values())
            {
                String postings = field.getAttribute(PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY);
                String docValues = field.getAttribute(PerFieldDocValuesFormat.PER_FIELD_FORMAT_KEY);
                boolean isKey = field.name.equals(FieldDescription.KEY.name());
                boolean isVersion = field.name.equals(VERSION.name()) || field.name.equals(OTHER_VERSION.name());
                if (field.getIndexOptions() != IndexOptions.NONE)
                    assertThat(postings).as(field.name).isEqualTo(isKey ? KEYS : "Lucene90");
                else
                    assertThat(postings).as(field.name).isNull();
                if (field.getDocValuesType() != DocValuesType.NONE)
                {
                    // the doc values that a lookup reads have files of their own
                    assertThat(docValues).as(field.name).isEqualTo(DOC_VALUES);
                    String suffix = field.getAttribute(PerFieldDocValuesFormat.PER_FIELD_SUFFIX_KEY);
                    if (isKey || isVersion)
                        assertThat(suffix).as(field.name).isEqualTo(lookedUp);
                    else
                        assertThat(suffix).as(field.name).isNotEqualTo(lookedUp);
                }
                else
                {
                    assertThat(docValues).as(field.name).isNull();
                }
            }
            String name = segment.info.name;
            Path filter = directory("shard").resolve(name + "_" + KEYS + "_0." + ShardKeyPostingsFormat.EXTENSION);
            assertThat(segment.files()).contains(filter.getFileName().toString(),
                                                 name + "_" + KEYS + "_0.tim",
                                                 name + "_" + DOC_VALUES + "_" + lookedUp + ".dvd",
                                                 name + "_" + DOC_VALUES + "_" + lookedUp + ".dvm");
            // one filter, whose blocks end at the footer: they start at a multiple of 64 bytes
            assertThat((Files.size(filter) - CodecUtil.footerLength()) % KeyBloomFilter.BLOCK_BYTES).isZero();
        }
        assertThat(sources).contains("flush", "merge");

        // Lucene reads the doc values by the stock names, the format of the keys by its own
        engine.close();
        try (Directory directory = FSDirectory.open(directory("shard"));
             DirectoryReader reader = DirectoryReader.open(directory))
        {
            Map<Long, String> versions = new HashMap<>();
            for (LeafReaderContext leaf : reader.leaves())
            {
                NumericDocValues tokens = leaf.reader().getNumericDocValues(FieldDescription.TOKEN.name());
                BinaryDocValues values = leaf.reader().getBinaryDocValues(VERSION.name());
                for (int document = 0; document < leaf.reader().maxDoc(); document++)
                {
                    if (leaf.reader().getLiveDocs() != null && !leaf.reader().getLiveDocs().get(document))
                        continue;
                    assertThat(tokens.advanceExact(document)).isTrue();
                    if (values.advanceExact(document))
                        versions.put(tokens.longValue(), values.binaryValue().utf8ToString());
                }
            }
            assertThat(versions).containsEntry(1L, "v").containsEntry(4L, "4").containsEntry(7L, "7");
        }
    }

    @Test
    public void testLookupsInEverySegment() throws Exception
    {
        ShardEngine engine = create(shards, "shard");
        Random random = new Random(1);
        Map<Long, String> versions = new HashMap<>();
        for (int segment = 0; segment < 5; segment++)
        {
            for (int i = 0; i < 200; i++)
            {
                long token = random.nextInt(600);
                String version = "v" + segment + "-" + i;
                apply(engine, replace(token, version(version)));
                versions.put(token, version);
            }
            engine.refresh();
        }
        assertLookups(engine, versions);
        engine.expungeDeletes(() -> false);
        engine.refresh();
        assertLookups(engine, versions);
        engine.commit(() -> data("written"));
        engine.close();
        assertLookups(open("shard"), versions);
    }

    private static void assertLookups(ShardEngine engine, Map<Long, String> versions) throws IOException
    {
        try (ShardReader reader = engine.acquireReader())
        {
            for (long token = 0; token < 700; token++)
            {
                StoredDocument document = reader.lookup(key(token));
                if (versions.containsKey(token))
                    assertThat(document.bytesValue(VERSION)).as("token " + token)
                                                            .isEqualTo(bytes(versions.get(token)));
                else
                    assertThat(document).as("token " + token).isNull();
            }
        }
    }

    @Test
    public void testBloomFilter() throws Exception
    {
        int keys = 50_000;
        try (Directory directory = new ByteBuffersDirectory())
        {
            KeyBloomFilter.Writer writer = new KeyBloomFilter.Writer(keys);
            for (int i = 0; i < keys; i++)
                writer.add(term(i));
            try (IndexOutput output = directory.createOutput("filter", IOContext.DEFAULT))
            {
                writer.write(output);
            }
            try (IndexInput input = directory.openInput("filter", IOContext.DEFAULT))
            {
                assertThat(input.readByte()).isEqualTo((byte) KeyBloomFilter.HASH_COUNT);
                long blocks = input.readVLong();
                assertThat(blocks).isEqualTo(KeyBloomFilter.blocks(keys));
                long start = IndexOutput.alignOffset(input.getFilePointer(), KeyBloomFilter.BLOCK_BYTES);
                assertThat(blocks * KeyBloomFilter.BLOCK_BYTES).isEqualTo(input.length() - start);
                KeyBloomFilter.Reader reader =
                    new KeyBloomFilter.Reader(input.randomAccessSlice(start, blocks * KeyBloomFilter.BLOCK_BYTES),
                                              KeyBloomFilter.HASH_COUNT, blocks);
                long[] hash = new long[2];
                for (int i = 0; i < keys; i++)
                    assertThat(reader.mayContain(term(i), hash)).isTrue();
                int falsePositives = 0;
                int absent = 1_000_000;
                for (int i = keys; i < keys + absent; i++)
                {
                    if (reader.mayContain(term(i), hash))
                        falsePositives++;
                }
                // about 0.08%
                assertThat(falsePositives).isLessThan(absent / 1000);
            }
        }
        assertThat(KeyBloomFilter.blocks(0)).isEqualTo(1);
        assertThat(KeyBloomFilter.blocks(32)).isEqualTo(1);
        assertThat(KeyBloomFilter.blocks(33)).isEqualTo(2);
    }

    /** A serialized key, offset in its array as a term of Lucene may be. */
    private static BytesRef term(int i)
    {
        byte[] bytes = new byte[20];
        ByteBuffer.wrap(bytes).put(3, (byte) 0).putLong(4, i).putLong(12, ~i);
        return new BytesRef(bytes, 3, 17);
    }

    @Test
    public void testFilterOfAMergedSegmentHasTheKeysOfTheMerge() throws Exception
    {
        ShardEngine engine = create(countingShards(MMapDirectory.DEFAULT_MAX_CHUNK_SIZE), "shard");
        for (long token = 0; token < 1000; token++)
            apply(engine, replace(token, version("v")));
        engine.refresh();
        for (long token = 1; token < 1000; token += 2)
            apply(engine, DocumentUpdate.remove(key(token)));
        engine.expungeDeletes(() -> false);
        engine.commit(() -> data("merged"));
        engine.refresh();
        SegmentInfos commit = lastCommit("shard");
        assertThat(commit.size()).isEqualTo(1);
        SegmentCommitInfo segment = commit.info(0);
        assertThat(segment.info.maxDoc()).isEqualTo(500);
        try (ShardReader reader = engine.acquireReader())
        {
            termSeeks.set(0);
            for (long token = 0; token < 1000; token += 2)
                assertThat(reader.lookup(key(token))).as("token " + token).isNotNull();
            assertThat(termSeeks.get()).isEqualTo(500);
            // the removed keys are not in the filter of the merge; all but the last are between its first and last
            // terms, where the terms dictionary alone would seek
            termSeeks.set(0);
            for (long token = 1; token < 1000; token += 2)
                assertThat(reader.lookup(key(token))).isNull();
            assertThat(termSeeks.get()).isLessThan(5);
        }
        Path filter = directory("shard").resolve(segment.info.name + "_" + KEYS + "_0." +
                                                 ShardKeyPostingsFormat.EXTENSION);
        // header, field count, field number, hash count, block count, blocks, footer
        assertThat(Files.size(filter)).isLessThan(100 + KeyBloomFilter.blocks(500) * KeyBloomFilter.BLOCK_BYTES);
    }

    /**
     * A lookup seeks in the terms of a segment only when its filter says that the key may be there.
     */
    @Test
    public void testLookupsAskTheFilter() throws Exception
    {
        ShardEngine engine = create(countingShards(MMapDirectory.DEFAULT_MAX_CHUNK_SIZE), "shard");
        for (int segment = 0; segment < 5; segment++)
        {
            for (long token = segment; token < 1000; token += 5)
                apply(engine, replace(token, version("v")));
            engine.refresh();
        }
        try (ShardReader reader = engine.acquireReader())
        {
            termSeeks.set(0);
            for (long token = 0; token < 1000; token++)
                assertThat(reader.lookup(key(token))).isNotNull();
            // one segment has the key, the others are false positives
            assertThat(termSeeks.get()).isBetween(1000, 1010);
            // absent keys between the terms of every segment: 5 seeks each without the filter
            termSeeks.set(0);
            for (long token = 1000; token < 2000; token++)
                assertThat(reader.lookup(key(token))).isNull();
            assertThat(termSeeks.get()).isLessThan(20);
        }
    }

    /**
     * The bits per key and the number of hashes of a filter are not part of the format: this release reads a filter
     * written with others, which the file holds.
     */
    @Test
    public void testFiltersWithOtherBitsPerKeyAndHashes() throws Exception
    {
        int keys = 500;
        int[][] parameters = { { 10, 7 }, { 24, 3 } };
        for (int[] parameter : parameters)
        {
            int bitsPerKey = parameter[0];
            int hashCount = parameter[1];
            String name = "filter-" + bitsPerKey + '-' + hashCount;
            PostingsFormat format = new ShardKeyPostingsFormat(ShardKeyPostingsFormat.VERSION_CURRENT, bitsPerKey,
                                                               hashCount);
            ShardEngine written = create(shards(codec(format)), name);
            for (long token = 0; token < keys; token++)
                apply(written, replace(token, version("v")));
            written.commit(() -> data("written"));
            written.close();

            SegmentCommitInfo segment = lastCommit(name).info(0);
            try (Directory directory = FSDirectory.open(directory(name)))
            {
                FieldInfos fields = ShardCodec.fieldInfos(directory, segment);
                String suffix = fields.fieldInfo(FieldDescription.KEY.name())
                                      .getAttribute(PerFieldPostingsFormat.PER_FIELD_SUFFIX_KEY);
                DesignFilter filter = DesignFilter.read(directory, segment.info, KEYS + "_" + suffix, fields,
                                                        hashCount);
                assertThat(filter.blocks).isEqualTo((keys * bitsPerKey + 511) / 512);
                assertThat(filter.blocks).isNotEqualTo(KeyBloomFilter.blocks(keys));
                for (long token = 0; token < keys; token++)
                    assertThat(filter.mayContain(new BytesRef(key(token).term().array()))).isTrue();
            }

            ShardEngine engine = open(name);
            try (ShardReader reader = engine.acquireReader())
            {
                for (long token = 0; token < keys; token++)
                    assertThat(reader.lookup(key(token))).as(name + " key " + token).isNotNull();
                for (long token = keys; token < 2 * keys; token++)
                    assertThat(reader.lookup(key(token))).as(name + " key " + token).isNull();
            }
        }
    }

    /**
     * A set of keys, as a filter on the ids gives it, looks each key up as a lookup does: the filter of a segment
     * rejects the keys that it does not have, so their blocks of terms are not read.
     */
    @Test
    public void testSetsOfKeysAskTheFilter() throws Exception
    {
        ShardEngine engine = create(countingShards(MMapDirectory.DEFAULT_MAX_CHUNK_SIZE), "shard");
        int segments = 3;
        int keys = 30_000;
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (long token = segment; token < keys; token += segments)
                updates.add(replace(token, version("v")));
            apply(engine, updates.toArray(new DocumentUpdate[0]));
            engine.refresh();
        }
        // 10 keys that are there, and 990 that are not, each one right after a key of the segments, so a walk of the
        // terms would read the blocks of terms of every segment
        List<Bytes> set = new ArrayList<>();
        for (long i = 0; i < 1000; i++)
            set.add(i < 10 ? key(1000 * i).term() : key(30 * i, "key" + 30 * i + "x").term());
        QueryDescription query = QueryDescription.terms(FieldDescription.KEY, set);
        List<Long> expected = new ArrayList<>();
        for (long token = 0; token < 10; token++)
            expected.add(1000 * token);
        try (ShardReader reader = engine.acquireReader())
        {
            blockSeeks.set(0);
            List<Long> tokens = new ArrayList<>();
            try (SearchCursor cursor = reader.search(SearchRequest.builder(query, TokenIntervals.ALL, 100).build()))
            {
                while (cursor.next())
                    tokens.add(cursor.token());
            }
            assertThat(tokens).isEqualTo(expected);
            // a walk of the terms by the set would read hundreds of blocks in each segment
            assertThat(blockSeeks.get()).isLessThan(100);
            blockSeeks.set(0);
            assertThat(reader.count(query, TokenIntervals.ALL, () -> false)).isEqualTo(10);
            assertThat(blockSeeks.get()).isLessThan(100);
        }
    }

    /**
     * The blocks start at a multiple of 64 bytes, so no read crosses a chunk of the mapping, which would make it depend
     * on the position of an input that the threads share.
     */
    @Test
    public void testConcurrentLookupsInAFilterOfManyChunks() throws Exception
    {
        ShardEngine engine = create(countingShards(1 << 10), "shard");
        int keys = 50_000;
        for (long token = 0; token < keys; token++)
            apply(engine, replace(token, version("v")));
        engine.refresh();
        engine.commit(() -> data("written"));
        SegmentCommitInfo segment = lastCommit("shard").info(0);
        Path filter = directory("shard").resolve(segment.info.name + "_" + KEYS + "_0." +
                                                 ShardKeyPostingsFormat.EXTENSION);
        assertThat(Files.size(filter)).isGreaterThan(16 << 10);
        ExecutorService threads = Executors.newFixedThreadPool(8);
        try
        {
            List<Future<Integer>> missed = new ArrayList<>();
            for (int thread = 0; thread < 8; thread++)
            {
                int first = thread;
                missed.add(threads.submit(() -> {
                    int count = 0;
                    try (ShardReader reader = engine.acquireReader())
                    {
                        for (int round = 0; round < 4; round++)
                        {
                            for (long token = first; token < keys; token += 3)
                            {
                                if (reader.lookup(key(token)) == null)
                                    count++;
                            }
                        }
                    }
                    return count;
                }));
            }
            for (Future<Integer> thread : missed)
                assertThat(thread.get(5, TimeUnit.MINUTES)).isZero();
        }
        finally
        {
            threads.shutdown();
        }
    }

    /**
     * A doc values update writes its fields in a later generation of the field infos of the segment, with their
     * formats: those are checked too.
     */
    @Test
    public void testUnknownFormatOfAnUpdatedField() throws Exception
    {
        ShardEngine engine = create(shards, "updated");
        apply(engine, replace(1), replace(2));
        engine.refresh();
        // the soft deletes field gets into the field numbers of the writer, not into the first segment
        apply(engine, tombstone(5));
        engine.commit(() -> data("written"));
        engine.close();
        IndexWriterConfig config = new IndexWriterConfig((Analyzer) null)
                                   .setOpenMode(IndexWriterConfig.OpenMode.APPEND)
                                   .setCodec(ShardCodec.create(name -> false))
                                   .setIndexSort(new Sort(new SortField(LuceneDocuments.TOKEN, SortField.Type.LONG)))
                                   .setSoftDeletesField(LuceneDocuments.TOMBSTONE)
                                   .setMergePolicy(NoMergePolicy.INSTANCE);
        try (Directory directory = FSDirectory.open(directory("updated"));
             IndexWriter writer = new IndexWriter(directory, config))
        {
            writer.updateNumericDocValue(new Term(LuceneDocuments.KEY, LuceneDocuments.ref(key(1).term())),
                                         LuceneDocuments.TOMBSTONE, 1);
            writer.commit();
        }
        SegmentCommitInfo first = lastCommit("updated").info(0);
        assertThat(first.hasFieldUpdates()).isTrue();
        try (Directory directory = FSDirectory.open(directory("updated")))
        {
            FieldInfosFormat format = first.info.getCodec().fieldInfosFormat();
            assertThat(format.read(directory, first.info, "", IOContext.READONCE)
                             .fieldInfo(LuceneDocuments.TOMBSTONE)).isNull();
            // Lucene writes an update with the formats of the codec of the segment, found by its name: the test
            // gives the field another format in the field infos of the update
            String generation = Long.toString(first.getFieldInfosGen(), Character.MAX_RADIX);
            List<FieldInfo> renamed = new ArrayList<>();
            for (FieldInfo field : format.read(directory, first.info, generation, IOContext.READONCE))
            {
                Map<String, String> attributes = new HashMap<>(field.attributes());
                if (field.name.equals(LuceneDocuments.TOMBSTONE))
                    attributes.put(PerFieldDocValuesFormat.PER_FIELD_FORMAT_KEY, "Unknown99");
                renamed.add(new FieldInfo(field.name, field.number, field.hasVectors(), field.omitsNorms(),
                                          field.hasPayloads(), field.getIndexOptions(), field.getDocValuesType(),
                                          field.getDocValuesGen(), attributes, field.getPointDimensionCount(),
                                          field.getPointIndexDimensionCount(), field.getPointNumBytes(),
                                          field.getVectorDimension(), field.getVectorEncoding(),
                                          field.getVectorSimilarityFunction(), field.isSoftDeletesField()));
            }
            directory.deleteFile(IndexFileNames.segmentFileName(first.info.name, generation, "fnm"));
            format.write(directory, first.info, generation, new FieldInfos(renamed.toArray(new FieldInfo[0])),
                         IOContext.DEFAULT);
        }

        assertRefused("updated", IllegalArgumentException.class);
    }

    /**
     * The filter file read as the design describes it, without the classes of the format, against the filters that
     * the format writes and reads.
     */
    @Test
    public void testFilterFileAsTheDesignDescribesIt() throws Exception
    {
        Random random = new Random(42);
        for (int keys : new int[]{ 1, 63, 64, 65, 2000, 20_000 })
        {
            String name = "design-" + keys;
            List<BytesRef> terms = new ArrayList<>();
            Set<BytesRef> present = new HashSet<>();
            while (terms.size() < keys)
            {
                // bytes of any value, and lengths that leave a tail of each size
                byte[] term = new byte[1 + random.nextInt(48)];
                random.nextBytes(term);
                if (present.add(new BytesRef(term)))
                    terms.add(new BytesRef(term));
            }
            ShardEngine engine = create(shards, name);
            for (int i = 0; i < keys; i++)
            {
                byte[] term = BytesRef.deepCopyOf(terms.get(i)).bytes;
                apply(engine, replace(DocumentKey.of(Bytes.wrap(term), Bytes.wrap(term), i)));
            }
            engine.commit(() -> data("written"));
            engine.close();
            Set<BytesRef> found = new HashSet<>();
            try (Directory directory = new MMapDirectory(directory(name)))
            {
                for (SegmentCommitInfo segment : lastCommit(name))
                {
                    FieldInfos fields = ShardCodec.fieldInfos(directory, segment);
                    String suffix = fields.fieldInfo(FieldDescription.KEY.name())
                                          .getAttribute(PerFieldPostingsFormat.PER_FIELD_SUFFIX_KEY);
                    DesignFilter design = DesignFilter.read(directory, segment.info, KEYS + "_" + suffix, fields);
                    assertThat(design.blocks).isEqualTo(Math.max(1, (segment.info.maxDoc() * 16L + 511) / 512));
                    String file = segment.info.name + "_" + KEYS + "_" + suffix + ".pkb";
                    try (IndexInput input = directory.openInput(file, IOContext.READONCE))
                    {
                        KeyBloomFilter.Reader written =
                            new KeyBloomFilter.Reader(input.randomAccessSlice(design.start, design.blocks * 64),
                                                      design.hashCount, design.blocks);
                        long[] hash = new long[2];
                        for (BytesRef term : terms)
                        {
                            boolean mayContain = design.mayContain(term);
                            assertThat(written.mayContain(term, hash)).isEqualTo(mayContain);
                            if (mayContain)
                                found.add(term);
                        }
                        int passing = 0;
                        for (int i = 0; i < 50_000; i++)
                        {
                            byte[] bytes = new byte[1 + random.nextInt(48)];
                            random.nextBytes(bytes);
                            BytesRef term = new BytesRef(bytes);
                            if (present.contains(term))
                                continue;
                            boolean mayContain = design.mayContain(term);
                            assertThat(written.mayContain(term, hash)).isEqualTo(mayContain);
                            if (mayContain)
                                passing++;
                        }
                        assertThat(passing).isLessThan(100);
                    }
                }
            }
            assertThat(found).isEqualTo(present);
        }
    }

    /**
     * A reader of the filter file written from the text of the design only.
     */
    private static final class DesignFilter
    {
        private final long start;
        private final int hashCount;
        private final long blocks;
        private final byte[] bits;

        private DesignFilter(long start, int hashCount, long blocks, byte[] bits)
        {
            this.start = start;
            this.hashCount = hashCount;
            this.blocks = blocks;
            this.bits = bits;
        }

        /**
         * @return the filter of {@code _pk}, the only field of the file
         */
        static DesignFilter read(Directory directory, SegmentInfo segment, String suffix, FieldInfos fields)
        throws IOException
        {
            return read(directory, segment, suffix, fields, 10);
        }

        /**
         * @param expectedHashCount the number of hashes that the file must hold
         */
        static DesignFilter read(Directory directory,
                                 SegmentInfo segment,
                                 String suffix,
                                 FieldInfos fields,
                                 int expectedHashCount)
        throws IOException
        {
            try (IndexInput input = directory.openInput(segment.name + "_" + suffix + ".pkb", IOContext.READONCE))
            {
                CodecUtil.checksumEntireFile(input);
                input.seek(0);
                CodecUtil.checkIndexHeader(input, "JsonIndexKeyBloom", 0, 0, segment.getId(), suffix);
                assertThat(input.readVInt()).isEqualTo(1);
                assertThat(fields.fieldInfo(input.readVInt()).name).isEqualTo(FieldDescription.KEY.name());
                int hashCount = input.readByte();
                assertThat(hashCount).isEqualTo(expectedHashCount);
                long blocks = input.readVLong();
                while (input.getFilePointer() % 64 != 0)
                    assertThat(input.readByte()).isZero();
                long start = input.getFilePointer();
                byte[] bits = new byte[Math.toIntExact(blocks * 64)];
                input.readBytes(bits, 0, bits.length);
                assertThat(input.getFilePointer()).isEqualTo(input.length() - CodecUtil.footerLength());
                return new DesignFilter(start, hashCount, blocks, bits);
            }
        }

        boolean mayContain(BytesRef term)
        {
            long[] hash = new long[2];
            MurmurHash.hash3_x64_128(ByteBuffer.wrap(term.bytes), term.offset, term.length, 0, hash);
            long h1 = hash[0];
            long h2 = hash[1];
            long block = ((h1 >>> 32) * blocks) >>> 32;
            for (int i = 0; i < hashCount; i++)
            {
                int p = (int) ((i < 3 ? h1 >>> (9 * i) : h2 >>> (9 * (i - 3))) & 511);
                if ((bits[(int) (block * 64 + p / 8)] & (1 << (p % 8))) == 0)
                    return false;
            }
            return true;
        }
    }

    /**
     * The threads cannot share a filter read from an input whose absolute reads move a position.
     */
    @Test
    public void testConcurrentLookupsInAFilterThatIsNotMapped() throws Exception
    {
        ShardEngine engine = create(shards, "shard");
        int keys = 10_000;
        for (long token = 0; token < keys; token++)
            apply(engine, replace(token, version("v")));
        engine.commit(() -> data("written"));
        engine.close();
        ExecutorService threads = Executors.newFixedThreadPool(8);
        try (Directory directory = new NIOFSDirectory(directory("shard"));
             DirectoryReader reader = DirectoryReader.open(directory))
        {
            assertThat(reader.leaves()).hasSize(1);
            Terms terms = reader.leaves().get(0).reader().terms(FieldDescription.KEY.name());
            List<Future<Integer>> missed = new ArrayList<>();
            for (int thread = 0; thread < 8; thread++)
            {
                missed.add(threads.submit(() -> {
                    int count = 0;
                    TermsEnum iterator = terms.iterator();
                    for (int round = 0; round < 40; round++)
                    {
                        for (long token = 0; token < keys; token++)
                        {
                            if (!iterator.seekExact(LuceneDocuments.ref(key(token).term())))
                                count++;
                        }
                    }
                    return count;
                }));
            }
            for (Future<Integer> thread : missed)
                assertThat(thread.get(5, TimeUnit.MINUTES)).isZero();
        }
        finally
        {
            threads.shutdown();
        }
    }

    /**
     * The filters of the segments being written are in native memory, freed when the segment is written or given up.
     */
    @Test
    public void testFiltersBeingWrittenAreFreed() throws Exception
    {
        long allocated = MemoryUtil.allocated();
        ShardEngine engine = create(shards, "shard");
        for (long token = 0; token < 1000; token++)
        {
            apply(engine, replace(token, version("v")));
            if (token % 100 == 99)
                engine.refresh();
        }
        engine.expungeDeletes(() -> false);
        engine.commit(() -> data("written"));
        engine.close();
        assertThat(MemoryUtil.allocated()).isEqualTo(allocated);

        // the file of the filters cannot be created
        assertFailedAndFreed("filters", ShardKeyPostingsFormat.EXTENSION, (directory, name, context) -> {
            throw new IOException("No room for " + name);
        }, allocated);
        // the postings fail while they are written, before the filters
        assertFailedAndFreed("postings", "tim", (directory, name, context) -> {
            return new FailingOutput(directory.createOutput(name, context), 1024);
        }, allocated);

        // the engine stops a merge while it writes the filters, as Lucene stops it in a write
        ShardEngine stopped = create(shards(codec(new FailingKeys(ShardKeyPostingsFormat.EXTENSION,
                                                                  (directory, name, context) -> {
            if (context.context != IOContext.Context.MERGE)
                return directory.createOutput(name, context);
            for (MergeTask task : merges.merges())
                task.stop();
            throw new MergePolicy.MergeAbortedException("Stopped while writing " + name);
        }))), "stopped");
        try
        {
            for (long token = 0; token < 1000; token++)
            {
                apply(stopped, replace(token, version("v")));
                if (token % 100 == 99)
                    stopped.refresh();
            }
            for (long token = 0; token < 1000; token += 2)
                apply(stopped, DocumentUpdate.remove(key(token)));
            assertThatThrownBy(() -> stopped.expungeDeletes(() -> false))
            .isInstanceOf(OperationStoppedException.class);
            assertThat(stopped.failure()).isNull();
        }
        finally
        {
            stopped.close();
        }
        assertThat(MemoryUtil.allocated()).isEqualTo(allocated);
    }

    private void assertFailedAndFreed(String name, String extension, FailingOutputs outputs, long allocated)
    throws IOException
    {
        ShardEngine given = create(shards(codec(new FailingKeys(extension, outputs))), name);
        try
        {
            for (long token = 0; token < 2000; token++)
                apply(given, replace(token, version("v")));
            assertThatThrownBy(given::refresh).isInstanceOf(EngineFailedException.class);
        }
        finally
        {
            given.close();
        }
        assertThat(MemoryUtil.allocated()).isEqualTo(allocated);
    }

    /** Creates the outputs of the files of one extension of the format of the keys. */
    private interface FailingOutputs
    {
        IndexOutput create(Directory directory, String name, IOContext context) throws IOException;
    }

    /** An output that fails once so many bytes are written. */
    private static final class FailingOutput extends IndexOutput
    {
        private final IndexOutput out;
        private final long limit;

        private FailingOutput(IndexOutput out, long limit)
        {
            super(out.toString(), out.getName());
            this.out = out;
            this.limit = limit;
        }

        @Override
        public void writeByte(byte b) throws IOException
        {
            check(1);
            out.writeByte(b);
        }

        @Override
        public void writeBytes(byte[] b, int offset, int length) throws IOException
        {
            check(length);
            out.writeBytes(b, offset, length);
        }

        private void check(int length) throws IOException
        {
            if (out.getFilePointer() + length > limit)
                throw new IOException("No room in " + out.getName());
        }

        @Override
        public long getFilePointer()
        {
            return out.getFilePointer();
        }

        @Override
        public long getChecksum() throws IOException
        {
            return out.getChecksum();
        }

        @Override
        public void close() throws IOException
        {
            out.close();
        }
    }

    /** The format of the keys, whose files of one extension are created by a test. */
    private static final class FailingKeys extends PostingsFormat
    {
        private final PostingsFormat keys = new ShardKeyPostingsFormat();
        private final String extension;
        private final FailingOutputs outputs;

        private FailingKeys(String extension, FailingOutputs outputs)
        {
            super(ShardKeyPostingsFormat.NAME);
            this.extension = extension;
            this.outputs = outputs;
        }

        @Override
        public FieldsConsumer fieldsConsumer(SegmentWriteState state) throws IOException
        {
            Directory unwritable = new FilterDirectory(state.directory)
            {
                @Override
                public IndexOutput createOutput(String name, IOContext context) throws IOException
                {
                    if (name.endsWith("." + extension))
                        return outputs.create(in, name, context);
                    return super.createOutput(name, context);
                }
            };
            return keys.fieldsConsumer(new SegmentWriteState(state.infoStream, unwritable, state.segmentInfo,
                                                             state.fieldInfos, state.segUpdates, state.context,
                                                             state.segmentSuffix));
        }

        @Override
        public FieldsProducer fieldsProducer(SegmentReadState state) throws IOException
        {
            return keys.fieldsProducer(state);
        }
    }

    /** The files of the formats of the index in the last commit. */
    private List<String> filesOfTheFormats(String name) throws IOException
    {
        List<String> files = new ArrayList<>();
        for (String file : new TreeSet<>(lastCommit(name).files(false)))
        {
            if (file.contains("_" + KEYS + "_") || file.contains("_" + DOC_VALUES + "_"))
                files.add(file);
        }
        return files;
    }

    private interface Damage
    {
        void apply(Path file) throws IOException;
    }

    private static void tear(Path file) throws IOException
    {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE))
        {
            long size = channel.size();
            ByteBuffer zeros = ByteBuffer.allocate((int) (size / 2));
            while (zeros.hasRemaining())
                channel.write(zeros, size - size / 2 + zeros.position());
        }
    }

    /**
     * Every damage of a file of the keys or of the versions is found when the shard is opened, or when its commit is
     * verified, and the filter of the keys always when it is opened.
     */
    @Test
    public void testDamagedFilesOfTheFormats() throws Exception
    {
        Map<String, Damage> damages = new HashMap<>();
        damages.put("truncated", file -> FileDamage.truncate(file, Files.size(file) / 2));
        damages.put("torn", ShardCodecTest::tear);
        damages.put("flipped", file -> FileDamage.flip(file, Files.size(file) / 2, 1));
        ShardEngine engine = create(shards, "written");
        writeSegments(engine);
        engine.close();
        List<String> foundByVerify = new ArrayList<>();
        int checked = 0;
        for (String written : filesOfTheFormats("written"))
        {
            for (Map.Entry<String, Damage> damage : damages.entrySet())
            {
                String name = "shard" + checked++;
                copy(directory("written"), directory(name));
                Path file = directory(name).resolve(written);
                damage.getValue().apply(file);
                Throwable opening = catchThrowable(() -> open(name));
                if (opening == null)
                {
                    assertThat(file.toString()).doesNotEndWith("." + ShardKeyPostingsFormat.EXTENSION);
                    foundByVerify.add(damage.getKey() + " " + written);
                    ShardEngine damaged = opened.get(opened.size() - 1);
                    try (PinnedCommit commit = damaged.pinLastCommit())
                    {
                        assertCorrupt(catchThrowable(() -> commit.verify(() -> false)));
                    }
                }
                else
                {
                    assertCorrupt(opening);
                }
            }
        }
        assertThat(checked).isGreaterThanOrEqualTo(3 * 6);
        assertThat(foundByVerify).allMatch(damage -> damage.startsWith("flipped"));
    }

    /**
     * A version of the filters that differs because of a damage is not a version that this release does not have.
     */
    @Test
    public void testDamagedVersionOfTheFilters() throws Exception
    {
        ShardEngine engine = create(shards, "shard");
        apply(engine, replace(1, version("v")));
        engine.commit(() -> data("written"));
        engine.close();
        String segment = lastCommit("shard").info(0).info.name;
        Path filter = directory("shard").resolve(segment + "_" + KEYS + "_0." + ShardKeyPostingsFormat.EXTENSION);
        // magic, codec name and version, which ends at its lowest byte
        int version = 4 + 1 + "JsonIndexKeyBloom".length() + 3;
        FileDamage.flip(filter, version, 1);
        assertCorrupt(catchThrowable(() -> shards.readLastCommit(directory("shard"))));
        assertCorrupt(catchThrowable(() -> open("shard")));
    }

    private static void assertCorrupt(Throwable thrown)
    {
        assertThat(thrown).isInstanceOfSatisfying(EngineFailedException.class,
                                                  e -> assertThat(e.reason())
                                                       .isEqualTo(EngineFailedException.Reason.CORRUPT));
    }

    private static void copy(Path from, Path to) throws IOException
    {
        Files.createDirectories(to);
        try (Stream<Path> files = Files.list(from))
        {
            for (Path file : (Iterable<Path>) files::iterator)
            {
                if (!file.getFileName().toString().equals("write.lock"))
                    Files.copy(file, to.resolve(file.getFileName()));
            }
        }
    }

    /** The postings of the keys under a name that no release has. */
    private static final class UnknownKeys extends PostingsFormat
    {
        private final PostingsFormat keys = new ShardKeyPostingsFormat();

        private UnknownKeys()
        {
            super("JsonIndexKey99");
        }

        @Override
        public FieldsConsumer fieldsConsumer(SegmentWriteState state) throws IOException
        {
            return keys.fieldsConsumer(state);
        }

        @Override
        public FieldsProducer fieldsProducer(SegmentReadState state) throws IOException
        {
            return keys.fieldsProducer(state);
        }
    }

    /** The doc values that a lookup reads under a name that no release has. */
    private static final class UnknownDocValues extends DocValuesFormat
    {
        private final DocValuesFormat versions = new Lucene90DocValuesFormat();

        private UnknownDocValues()
        {
            super("Unknown99");
        }

        @Override
        public DocValuesConsumer fieldsConsumer(SegmentWriteState state) throws IOException
        {
            return versions.fieldsConsumer(state);
        }

        @Override
        public DocValuesProducer fieldsProducer(SegmentReadState state) throws IOException
        {
            return versions.fieldsProducer(state);
        }
    }

    private static Codec codec(PostingsFormat keys, DocValuesFormat lookedUp)
    {
        return ShardCodec.create(keys, lookedUp, name -> name.equals(VERSION.name()));
    }

    private static Codec codec(PostingsFormat keys)
    {
        return codec(keys, new Lucene90DocValuesFormat());
    }

    /**
     * A shard written with the codec, and what the opening by this release throws.
     */
    private Throwable openWritten(String name, Codec codec, Class<? extends Throwable> cause) throws Exception
    {
        ShardEngine engine = create(shards(codec), name);
        apply(engine, documentWithEveryFieldType(1), replace(2, version("2")));
        engine.commit(() -> data("written"));
        engine.close();
        return assertRefused(name, cause);
    }

    /**
     * Neither the shard nor another one that would add it takes it, and the files are left as they are.
     */
    private Throwable assertRefused(String name, Class<? extends Throwable> cause) throws Exception
    {
        Set<String> files = fileNames(name);

        Throwable opening = catchThrowable(() -> open(name));
        assertUnsupported(opening);
        assertThat(opening).hasRootCauseInstanceOf(cause);
        assertUnsupported(catchThrowable(() -> shards.readLastCommit(directory(name))));
        assertThat(fileNames(name)).isEqualTo(files);

        // another shard does not take it, and does not fail
        ShardEngine other = create(shards, "other-" + name);
        assertThatThrownBy(() -> other.addShards(List.of(directory(name))))
        .isInstanceOf(IOException.class)
        .isNotInstanceOf(EngineFailedException.class);
        assertThat(other.failure()).isNull();
        apply(other, replace(3, version("3")));
        other.commit(() -> data("other"));
        return opening;
    }

    private static void assertUnsupported(Throwable thrown)
    {
        assertThat(thrown).isInstanceOfSatisfying(EngineFailedException.class,
                                                  e -> assertThat(e.reason())
                                                       .isEqualTo(EngineFailedException.Reason.UNSUPPORTED_FORMAT));
    }

    private Set<String> fileNames(String name) throws IOException
    {
        try (Stream<Path> files = Files.list(directory(name)))
        {
            return files.map(file -> file.getFileName().toString()).collect(Collectors.toCollection(TreeSet::new));
        }
    }

    @Test
    public void testUnknownFormatOfTheKeys() throws Exception
    {
        assertThatThrownBy(() -> PostingsFormat.forName("JsonIndexKey99"))
        .isExactlyInstanceOf(IllegalArgumentException.class);
        Throwable opening = openWritten("keys", codec(new UnknownKeys()),
                                        IllegalArgumentException.class);
        assertThat(opening).hasStackTraceContaining("JsonIndexKey99");
    }

    @Test
    public void testUnknownFormatOfTheDocValues() throws Exception
    {
        assertThatThrownBy(() -> DocValuesFormat.forName("Unknown99"))
        .isExactlyInstanceOf(IllegalArgumentException.class);
        Throwable opening = openWritten("versions", codec(new ShardKeyPostingsFormat(), new UnknownDocValues()),
                                        IllegalArgumentException.class);
        assertThat(opening).hasStackTraceContaining("Unknown99");
    }

    @Test
    public void testUnknownCodec() throws Exception
    {
        Codec unknown = new FilterCodec("JsonIndexFuture", codec(new ShardKeyPostingsFormat()))
        {
        };
        assertThatThrownBy(() -> Codec.forName("JsonIndexFuture")).isExactlyInstanceOf(IllegalArgumentException.class);
        openWritten("codec", unknown, IllegalArgumentException.class);
    }

    @Test
    public void testNewerVersionOfTheFilters() throws Exception
    {
        ShardKeyPostingsFormat newer = new ShardKeyPostingsFormat(ShardKeyPostingsFormat.VERSION_CURRENT + 1);
        openWritten("newer", codec(newer), IndexFormatTooNewException.class);
    }

    @Test
    public void testVersionOfTheFiltersThatIsNoLongerRead() throws Exception
    {
        ShardKeyPostingsFormat older = new ShardKeyPostingsFormat(ShardKeyPostingsFormat.VERSION_START - 1);
        openWritten("older", codec(older), IndexFormatTooOldException.class);
    }

    @Test
    public void testFormatsAreFoundByName()
    {
        assertThat(PostingsFormat.forName(KEYS)).isInstanceOf(ShardKeyPostingsFormat.class);
        assertThat(PostingsFormat.availablePostingsFormats()).contains(KEYS);
    }

    /** The production directories give mapped inputs, whose filters are not copied to the heap. */
    @Test
    public void testFiltersAreReadInPlaceFromTheInputsOfTheShards() throws Exception
    {
        Path path = folder.newFolder("inputs").toPath();
        try (Directory shard = new LuceneShards(new Settings(), file -> {}, merges).openLuceneDirectory(path);
             Directory unmapped = new NIOFSDirectory(path))
        {
            try (IndexOutput output = shard.createOutput("file", IOContext.DEFAULT))
            {
                for (int i = 0; i < 128; i++)
                    output.writeByte((byte) i);
            }
            try (IndexInput input = shard.openInput("file", IOContext.DEFAULT))
            {
                assertThat(KeyBloomFilter.isMapped(input.randomAccessSlice(64, 64))).isTrue();
            }
            try (IndexInput input = unmapped.openInput("file", IOContext.DEFAULT))
            {
                assertThat(KeyBloomFilter.isMapped(input.randomAccessSlice(64, 64))).isFalse();
            }
        }
    }

    /** Several engines and releases share the formats in one process. */
    @Test
    public void testFormatsHaveNoStaticState()
    {
        for (Class<?> type : List.of(ShardCodec.class, ShardKeyPostingsFormat.class, KeyBloomFilter.class))
        {
            for (Field field : type.getDeclaredFields())
            {
                if (Modifier.isStatic(field.getModifiers()))
                    assertThat(Modifier.isFinal(field.getModifiers())
                               && (field.getType().isPrimitive() || field.getType() == String.class
                                   || field.getType() == Logger.class))
                    .as(type.getSimpleName() + "." + field.getName()).isTrue();
            }
        }
    }
}
