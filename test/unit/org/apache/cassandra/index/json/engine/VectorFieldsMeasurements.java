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
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

import com.sun.management.ThreadMXBean;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.document.DedicatedPaths;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.test.microbench.index.json.ReferenceDocument;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;

/**
 * Measures what the vector ids and hashes cost in the documents of a shard, and the lookups of a refresh and of a vector
 * search in them. Not a test: the numbers are those of the machine.
 * <pre>
 * java -Xmx4g -cp ... org.apache.cassandra.index.json.engine.VectorFieldsMeasurements fields|lookups directory [documents]
 * </pre>
 * The directory is emptied. The documents are orders of 1 KB with 20 paths.
 */
public final class VectorFieldsMeasurements
{
    private static final String NONCE = "000102030405060708090a0b0c0d0e0f";
    private static final FieldDescription ID = FieldDescription.vectorId(NONCE);
    private static final int BATCH = 500;
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    /** The vector fields of the documents. */
    private enum Variant
    {
        NONE("no vector fields"),
        ID_ONLY("the id"),
        ID_AND_HASH("the id and the hash"),
        SOME_WITHOUT("the same, 1% without a vector: -1"),
        TWO_STARTS("the same, 1% with ids of an earlier start of the node"),
        ONE_OF_100_SHARDS("the ids of one shard of 100, one in five much older");

        private final String description;

        Variant(String description)
        {
            this.description = description;
        }

        PathIndexValues values(long sequence, Random random)
        {
            long id = (5L << 40) + sequence;
            boolean isOther = random.nextInt(100) == 0;
            switch (this)
            {
                case NONE:
                    return PathIndexValues.NONE;
                case ID_ONLY:
                    // the hash of a value that takes no bits
                    return PathIndexValues.builder().vector(NONCE, id, 0).build();
                case SOME_WITHOUT:
                    if (isOther)
                        return PathIndexValues.builder().noVector(NONCE).build();
                    break;
                case TWO_STARTS:
                    if (isOther)
                        id -= 1L << 40;
                    break;
                case ONE_OF_100_SHARDS:
                    // a document that was written again keeps the id of its vector
                    id = (5L << 40) + Math.max(0, sequence - (random.nextInt(5) == 0 ? random.nextInt(100_000) : 0)) * 100
                         + random.nextInt(100);
                    break;
                default:
            }
            return PathIndexValues.builder().vector(NONCE, id, random.nextLong()).build();
        }
    }

    private static final class Settings implements EngineSettings
    {
        private final long bufferedBytes;

        private Settings(long bufferedBytes)
        {
            this.bufferedBytes = bufferedBytes;
        }

        @Override
        public String tableName()
        {
            return "measured";
        }

        @Override
        public long maxSegmentBytes()
        {
            return 5L << 30;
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
            return bufferedBytes;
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

    private final Path directory;
    private final int documents;
    private final DocumentBuilder plain = builder(List.of());
    private final DocumentBuilder withVectors = builder(List.of(NONCE));

    private VectorFieldsMeasurements(Path directory, int documents)
    {
        this.directory = directory;
        this.documents = documents;
    }

    public static void main(String[] args) throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        VectorFieldsMeasurements measurements = new VectorFieldsMeasurements(Paths.get(args[1]),
                                                                             args.length > 2 ? Integer.parseInt(args[2]) : 200_000);
        print("%s, %d documents of 1 KB, Java %s", args[0], measurements.documents, Runtime.version());
        if (args[0].equals("fields"))
            measurements.fields();
        else
            measurements.lookups();
    }

    private static void print(String format, Object... args)
    {
        System.out.printf(format + "%n", args);
    }

    private static DocumentBuilder builder(List<String> vectorIndexes)
    {
        return new DocumentBuilder(DocumentSettings.builder().idType(UTF8Type.instance).vectorIndexes(vectorIndexes).build(),
                                   DedicatedPaths.create(200, List.of()));
    }

    private static DocumentKey key(int document)
    {
        ByteBuffer key = ByteBufferUtil.bytes(String.format("order-%020d", document));
        return DocumentBuilder.key(key, Murmur3Partitioner.instance.getToken(key).getLongValue());
    }

    /** One in ten has expired at the time 1,000. */
    private DocumentUpdate document(int document, PathIndexValues vectors)
    {
        ByteBuffer json = ByteBufferUtil.bytes(ReferenceDocument.SMALL.generate(1, document));
        long expiration = document % 10 == 0 ? 500 : 2_000_000_000L;
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(document, expiration, 100, expiration, json), 7, false);
        DocumentBuilder builder = vectors == PathIndexValues.NONE ? plain : withVectors;
        return DocumentUpdate.replace(builder.document(key(document), stamp, json, false, (key, parsed) -> vectors));
    }

    private ShardEngine create(long bufferedBytes) throws IOException
    {
        Path shard = directory.resolve("shard");
        if (Files.exists(shard))
        {
            try (Stream<Path> files = Files.walk(shard))
            {
                for (Path file : (Iterable<Path>) files.sorted(Comparator.reverseOrder())::iterator)
                    Files.delete(file);
            }
        }
        return create(shard, bufferedBytes);
    }

    static ShardEngine create(Path shard, long bufferedBytes) throws IOException
    {
        MergeGuard guard = new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return true;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        };
        return new LuceneShards(new Settings(bufferedBytes), path -> {}, new InMemoryMergeExecutor(guard))
               .create(shard, commit(), ShardRole.SERVING);
    }

    private static CommitData commit()
    {
        return new CommitData(Map.of(), Set.of());
    }

    // ---- size and cost of the fields

    private void fields() throws IOException
    {
        // one segment: exact differences of the sizes
        long[] withoutFields = new long[1];
        for (Variant variant : Variant.values())
        {
            try (ShardEngine engine = create(2L << 30))
            {
                write(engine, variant, documents, false);
                long bytes = engine.statistics().diskBytes();
                if (variant == Variant.NONE)
                    withoutFields[0] = bytes;
                print("  %-55s %d segment, %.1f bytes a document, %+.2f for the fields", variant.description,
                      engine.statistics().segments(), bytes / (double) documents, (bytes - withoutFields[0]) / (double) documents);
                printDocValues();
            }
        }
        Map<Variant, double[]> rounds = new TreeMap<>();
        int measured = 5;
        for (int round = -1; round < measured; round++)
        {
            for (Variant variant : new Variant[]{ Variant.NONE, Variant.ID_ONLY, Variant.ID_AND_HASH })
            {
                try (ShardEngine engine = create(16L << 20))
                {
                    double micros = write(engine, variant, documents, true);
                    if (round >= 0)
                        rounds.computeIfAbsent(variant, v -> new double[measured])[round] = micros;
                }
            }
        }
        print("  CPU of a document in the engine, refreshed every 1,000, with the merges, on one thread, %d rounds", measured);
        for (Map.Entry<Variant, double[]> entry : rounds.entrySet())
        {
            double[] micros = entry.getValue();
            Arrays.sort(micros);
            print("  %-55s %.1f us (%.1f to %.1f)", entry.getKey().description, micros[measured / 2], micros[0],
                  micros[measured - 1]);
        }
    }

    private void printDocValues() throws IOException
    {
        long bytes = 0;
        try (Stream<Path> files = Files.list(directory.resolve("shard")))
        {
            for (Path file : (Iterable<Path>) files::iterator)
            {
                if (file.toString().endsWith(".dvd"))
                    bytes += Files.size(file);
            }
        }
        print("  %-55s of them %.2f bytes a document in the doc values", "", bytes / (double) documents);
    }

    /** @return the CPU of the thread for each document, in microseconds, without the making of the documents */
    private double write(ShardEngine engine, Variant variant, int count, boolean refresh) throws IOException
    {
        Random random = new Random(3);
        long cpu = 0;
        for (int first = 0; first < count; first += BATCH)
        {
            List<DocumentUpdate> batch = new ArrayList<>(BATCH);
            for (int i = first; i < Math.min(count, first + BATCH); i++)
                batch.add(document(i, variant.values(i, random)));
            long start = THREADS.getCurrentThreadCpuTime();
            engine.apply(batch);
            if (refresh && (first / BATCH & 1) == 1)
            {
                engine.refresh();
                engine.maybeMerge();
            }
            cpu += THREADS.getCurrentThreadCpuTime() - start;
        }
        long start = THREADS.getCurrentThreadCpuTime();
        engine.refresh();
        engine.commit(VectorFieldsMeasurements::commit);
        cpu += THREADS.getCurrentThreadCpuTime() - start;
        return cpu / 1e3 / count;
    }

    // ---- lookups

    private void lookups() throws IOException
    {
        // no flush for want of space between two refreshes
        try (ShardEngine engine = create(256L << 20))
        {
            write(engine, Variant.ID_AND_HASH, documents, true);
            print("  a shard of %d segments, %d MB", engine.statistics().segments(), engine.statistics().diskBytes() >> 20);
            try (ShardReader reader = engine.acquireReader())
            {
                for (int candidates : new int[]{ 92, 100, 336, 1000, 5760 })
                    candidates(reader, candidates);
            }
            refreshes(engine);
        }
    }

    private interface Lookup
    {
        /** @return how many pass */
        int of(ShardReader reader, DocumentKey[] keys, long[] ids) throws IOException;
    }

    /** The candidates of a search, in the order of their scores: any. */
    private void candidates(ShardReader reader, int count) throws IOException
    {
        Lookup[] lookups =
        {
            VectorFieldsMeasurements::testOneByOne,
            VectorFieldsMeasurements::testTogether,
            VectorFieldsMeasurements::readAtDocuments
        };
        String[] names =
        {
            "found by key, one by one, with _vord and _ldt",
            "found by key, in the order of the terms, with both",
            "_vord alone, of documents already found"
        };
        for (int l = 0; l < lookups.length; l++)
        {
            Random random = new Random(29);
            int rounds = Math.max(200, 200_000 / count);
            double[] micros = new double[rounds];
            // found before any is read, or the values would be in the cache of the processor
            long[][] located = new long[2 * rounds][];
            if (l == 2)
            {
                Random same = new Random(29);
                for (int round = 0; round < located.length; round++)
                {
                    DocumentKey[] keys = new DocumentKey[count];
                    for (int i = 0; i < count; i++)
                        keys[i] = key(same.nextInt(documents));
                    located[round] = find(reader, keys);
                }
            }
            for (int round = -rounds; round < rounds; round++)
            {
                DocumentKey[] keys = new DocumentKey[count];
                long[] ids = new long[count];
                int expected = 0;
                for (int i = 0; i < count; i++)
                {
                    int document = random.nextInt(documents);
                    keys[i] = key(document);
                    ids[i] = (5L << 40) + document;
                    expected += document % 10 == 0 && l < 2 ? 0 : 1;
                }
                VectorFieldsMeasurements.located = located[round + rounds];
                long start = System.nanoTime();
                int passed = lookups[l].of(reader, keys, ids);
                if (round >= 0)
                    micros[round] = (System.nanoTime() - start) / 1e3;
                if (passed != expected)
                    throw new AssertionError(names[l] + ": " + passed + " of " + expected);
            }
            Arrays.sort(micros);
            print("  %5d candidates, %-52s %8.1f us (p99 %.1f), %.2f each", count, names[l], micros[rounds / 2],
                  micros[rounds * 99 / 100], micros[rounds / 2] / count);
        }
    }

    private static final long NOW = 1000;

    private static int testOneByOne(ShardReader reader, DocumentKey[] keys, long[] ids) throws IOException
    {
        int passed = 0;
        for (int i = 0; i < keys.length; i++)
        {
            StoredDocument document = reader.lookup(keys[i]);
            if (document != null && document.longValue(ID) == ids[i] && document.longValue(Fields.LOCAL_DELETION_TIME) > NOW)
                passed++;
        }
        return passed;
    }

    /**
     * In each segment one walk over its terms, and one over its doc values.
     */
    private static int testTogether(ShardReader reader, DocumentKey[] keys, long[] ids) throws IOException
    {
        Integer[] order = new Integer[keys.length];
        BytesRef[] terms = new BytesRef[keys.length];
        for (int i = 0; i < keys.length; i++)
        {
            order[i] = i;
            terms[i] = LuceneDocuments.ref(keys[i].term());
        }
        Arrays.sort(order, Comparator.comparing(i -> terms[i]));
        int passed = 0;
        long[] found = new long[keys.length];
        for (LeafReaderContext context : ((LuceneShardReader) reader).leaves())
        {
            LeafReader leaf = context.reader();
            Bits live = LuceneShardReader.documentsOf(leaf);
            TermsEnum enumeration = leaf.terms(LuceneDocuments.KEY).iterator();
            PostingsEnum postings = null;
            int size = 0;
            for (int i : order)
            {
                if (!enumeration.seekExact(terms[i]))
                    continue;
                postings = enumeration.postings(postings, PostingsEnum.NONE);
                for (int document = postings.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS; document = postings.nextDoc())
                {
                    if (live == null || live.get(document))
                        found[size++] = (long) document << Integer.SIZE | i;
                }
            }
            Arrays.sort(found, 0, size);
            BinaryDocValues fullKeys = leaf.getBinaryDocValues(LuceneDocuments.KEY);
            NumericDocValues vectorIds = leaf.getNumericDocValues(ID.name());
            NumericDocValues expirations = leaf.getNumericDocValues(Fields.LOCAL_DELETION_TIME.name());
            int last = -1;
            for (int f = 0; f < size; f++)
            {
                int document = (int) (found[f] >>> Integer.SIZE);
                int i = (int) found[f];
                // the same candidate twice
                boolean isSame = document == last;
                last = document;
                if ((isSame || DocumentKeyQuery.hasKey(fullKeys, document, LuceneDocuments.ref(keys[i].key())))
                    && vectorIds.advanceExact(document) && vectorIds.longValue() == ids[i]
                    && expirations.advanceExact(document) && expirations.longValue() > NOW)
                    passed++;
            }
        }
        return passed;
    }

    /** The documents that {@link #readAtDocuments} reads, as segment and number, sorted. */
    private static long[] located;

    private static long[] find(ShardReader reader, DocumentKey[] keys) throws IOException
    {
        List<LeafReaderContext> leaves = ((LuceneShardReader) reader).leaves();
        long[] located = new long[keys.length];
        for (int i = 0; i < keys.length; i++)
        {
            LuceneShardReader.Document document = (LuceneShardReader.Document) reader.lookup(keys[i]);
            int segment = 0;
            while (leaves.get(segment).reader() != document.values().leaf)
                segment++;
            located[i] = (long) segment << Integer.SIZE | document.document();
        }
        Arrays.sort(located);
        return located;
    }

    private static int readAtDocuments(ShardReader reader, DocumentKey[] keys, long[] ids) throws IOException
    {
        List<LeafReaderContext> leaves = ((LuceneShardReader) reader).leaves();
        int found = 0;
        int segment = -1;
        NumericDocValues values = null;
        for (long place : located)
        {
            if (segment != (int) (place >>> Integer.SIZE))
            {
                segment = (int) (place >>> Integer.SIZE);
                values = leaves.get(segment).reader().getNumericDocValues(ID.name());
            }
            if (values.advanceExact((int) place) && values.longValue() >= 0)
                found++;
        }
        return found;
    }

    /**
     * A second of changed vectors at a time: the old ids from the last reader, the refresh, and the new ids from the new
     * reader, of all the keys as after a failed refresh.
     */
    private void refreshes(ShardEngine engine) throws IOException
    {
        int seconds = 60;
        for (int changed : new int[]{ 10, 1000, 10_000 })
        {
            Random random = new Random(31);
            double[][] micros = new double[4][seconds];
            ShardReader reader = engine.acquireReader();
            long sequence = 1L << 30;
            for (int second = 0; second < seconds; second++)
            {
                List<DocumentUpdate> updates = new ArrayList<>();
                Collection<DocumentKey> keys = new ArrayList<>();
                for (int i = 0; i < changed; i++)
                {
                    DocumentUpdate update = document(random.nextInt(documents), Variant.ID_AND_HASH.values(sequence++, random));
                    updates.add(update);
                    keys.add(update.key());
                }
                long start = System.nanoTime();
                int found = ids(reader, keys);
                micros[0][second] = (System.nanoTime() - start) / 1e3;
                start = System.nanoTime();
                for (int first = 0; first < changed; first += BATCH)
                    engine.apply(updates.subList(first, Math.min(changed, first + BATCH)));
                micros[1][second] = (System.nanoTime() - start) / 1e3;
                start = System.nanoTime();
                engine.refresh();
                micros[2][second] = (System.nanoTime() - start) / 1e3;
                reader.close();
                reader = engine.acquireReader();
                start = System.nanoTime();
                found += ids(reader, keys);
                micros[3][second] = (System.nanoTime() - start) / 1e3;
                if (found != 2 * changed)
                    throw new AssertionError(found);
                engine.maybeMerge();
            }
            int segments = reader.segments();
            reader.close();
            for (double[] each : micros)
                Arrays.sort(each);
            int half = seconds / 2;
            double refresh = micros[2][half];
            print("  %5d changed documents a second: old ids %.2f us each, apply %.1f us each, refresh %.1f ms,"
                  + " new ids %.2f us each (%d segments at the end)", changed, micros[0][half] / changed, micros[1][half] / changed,
                  refresh / 1e3, micros[3][half] / changed, segments);
            print("        keys written during the refresh: %.0f, their lookups %.0f us; those of a whole second: %.1f ms",
                  changed * refresh / 1e6, refresh / 1e6 * micros[3][half], micros[3][half] / 1e3);
        }
    }

    private static int ids(ShardReader reader, Collection<DocumentKey> keys) throws IOException
    {
        int found = 0;
        for (DocumentKey key : keys)
            found += reader.lookup(key).longValue(ID) >= 0 ? 1 : 0;
        return found;
    }
}
