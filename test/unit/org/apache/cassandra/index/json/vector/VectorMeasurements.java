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

package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.LongBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ForkJoinPool;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.NodesIterator;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.ASHVectors;
import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.quantization.ImmutablePQVectors;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.util.FixedBitSet;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;

/**
 * Measures the parts of a vector store that its design only calculates. Not a test: the numbers are those of the machine
 * and of the vectors given.
 * <pre>
 * java -Xmx6g --add-modules jdk.incubator.vector --add-exports java.base/sun.nio.ch=ALL-UNNAMED \
 *      --add-exports java.base/jdk.internal.ref=ALL-UNNAMED -cp ... \
 *      org.apache.cassandra.index.json.vector.VectorMeasurements \
 *      codes|compactions|identical|groups|limits|placements|first|entry|copies|near|almost|nearest|find|rebuild|live \
 *      [directory [dimension [vectors [threads [base.fvecs queries.fvecs]]]]]
 * </pre>
 * Without the files of vectors, they are generated in clusters. The directory gets the files of the segments, which stay.
 */
public final class VectorMeasurements
{
    static final int K = 10;
    private static final int QUERIES = 1000;
    private static final int ROUNDS = 7;
    private static final int WARM_UP_ROUNDS = 3;
    private static final int TRAINING_VECTORS = 64_000;
    private static final long NEVER = Long.MAX_VALUE / 2;

    private static final OperatingSystemMXBean SYSTEM = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    final Path directory;
    final int dimension;
    final int count;
    final ForkJoinPool pool;
    private final String[] files;

    private VectorMeasurements(String[] args)
    {
        directory = Paths.get(args.length > 1 ? args[1] : ".");
        dimension = args.length > 2 ? Integer.parseInt(args[2]) : 768;
        count = args.length > 3 ? Integer.parseInt(args[3]) : 100_000;
        pool = new ForkJoinPool(args.length > 4 ? Integer.parseInt(args[4]) : 6);
        files = args.length > 6 ? new String[]{ args[5], args[6] } : null;
    }

    public static void main(String[] args) throws Exception
    {
        VectorMeasurements measurements = new VectorMeasurements(args);
        print("%s, %d vectors of %d dimensions, %s, %d threads, Java %s, %s", args[0], measurements.count, measurements.dimension,
              measurements.files == null ? "generated in clusters" : measurements.files[0],
              measurements.pool.getParallelism(), Runtime.version(),
              VectorizationProvider.getInstance().getClass().getSimpleName());
        switch (args[0])
        {
            case "codes":
                measurements.codes();
                break;
            case "identical":
                measurements.identical();
                break;
            case "compactions":
                measurements.compactions();
                break;
            case "limits":
                new VisitLimitMeasurements(measurements).run();
                break;
            case "placements":
                new VisitLimitMeasurements(measurements).placements();
                break;
            case "entry":
                new VisitLimitMeasurements(measurements).entryNodes();
                break;
            case "first":
                new VisitLimitMeasurements(measurements).firstVectors();
                break;
            case "copies":
                new VisitLimitMeasurements(measurements).copiesFirst();
                break;
            case "near":
                new VisitLimitMeasurements(measurements).nearOneAnother();
                break;
            case "almost":
                new VisitLimitMeasurements(measurements).almostEqual();
                break;
            case "nearest":
                new VisitLimitMeasurements(measurements).nearestRejected();
                break;
            case "find":
                new VisitLimitMeasurements(measurements).findCopies();
                new VisitLimitMeasurements(measurements).listsOfIds();
                break;
            case "groups":
                measurements.groups();
                break;
            case "rebuild":
                measurements.rebuild();
                break;
            case "live":
                measurements.live();
                break;
            default:
                throw new IllegalArgumentException(args[0]);
        }
        measurements.pool.shutdown();
    }

    static void print(String format, Object... args)
    {
        System.out.printf(format + "%n", args);
    }

    VectorFloat<?>[] base(int vectors) throws IOException
    {
        return files == null ? VectorData.clustered(vectors, dimension, 7)
                             : VectorData.read(Paths.get(files[0]), vectors, dimension);
    }

    VectorFloat<?>[] queries() throws IOException
    {
        return files == null ? VectorData.clustered(QUERIES, dimension, 8)
                             : VectorData.read(Paths.get(files[1]), QUERIES, dimension);
    }

    /** Time, and the CPU of the process with its compiler and collector threads. */
    static <T> T timed(String what, int items, Callable<T> task) throws Exception
    {
        long cpu = SYSTEM.getProcessCpuTime();
        long start = System.nanoTime();
        T result = task.call();
        double seconds = (System.nanoTime() - start) / 1e9;
        double cpuSeconds = (SYSTEM.getProcessCpuTime() - cpu) / 1e9;
        print("  %-44s %8.2f s, CPU %8.2f s, %8.1f us of CPU for each of %d", what, seconds, cpuSeconds,
              cpuSeconds * 1e6 / items, items);
        return result;
    }

    ProductQuantization trainPq(VectorFloat<?>[] vectors, int codeBytes)
    {
        VectorFloat<?>[] sample = sample(vectors, TRAINING_VECTORS);
        return ProductQuantization.compute(VectorData.values(sample), codeBytes, 256, false, -1, pool, pool);
    }

    private static VectorFloat<?>[] sample(VectorFloat<?>[] vectors, int size)
    {
        if (size >= vectors.length)
            return vectors;
        VectorFloat<?>[] sample = new VectorFloat<?>[size];
        for (int i = 0; i < size; i++)
            sample[i] = vectors[(int) (i * (long) vectors.length / size)];
        return sample;
    }

    FileChannel create(String name) throws IOException
    {
        return FileChannel.open(directory.resolve(name), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                                StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    GraphFile write(String name, ImmutableGraphIndex graph, VectorFloat<?>[] vectors) throws IOException
    {
        Path path = directory.resolve(name);
        Files.deleteIfExists(path);
        GraphFile.write(path, graph, VectorData.values(vectors));
        return new GraphFile(path);
    }

    // ---- codes: three codes on the same vectors

    private static final class Code implements AutoCloseable
    {
        final String name;
        final CompressedVectors heap;
        final MappedCodes mapped;
        final BuildScoreProvider build;
        private final FileChannel file;

        Code(String name, CompressedVectors heap, MappedCodes mapped, BuildScoreProvider build, FileChannel file)
        {
            this.file = file;
            this.name = name;
            this.heap = heap;
            this.mapped = mapped;
            this.build = build;
        }

        @Override
        public void close() throws IOException
        {
            file.close();
        }
    }

    private Code pq(String name, VectorFloat<?>[] vectors, int codeBytes) throws Exception
    {
        ProductQuantization pq = timed(name + " training", 1, () -> trainPq(vectors, codeBytes));
        PQVectors codes = timed(name + " encoding", vectors.length, () -> pq.encodeAll(VectorData.values(vectors), pool));
        print("  %s: %d bytes a code, model %d KB of heap, %d KB in a file", name, codeBytes, pq.ramBytesUsed() >> 10,
              pq.compressorSize() >> 10);
        FileChannel file = create("codes-" + codeBytes);
        CodeFiles.write(codes, file);
        return new Code(name, codes, CodeFiles.cosine(pq, directory.resolve("codes-" + codeBytes)), BuildScoreProvider.pqBuildScoreProvider(COSINE, codes),
                        file);
    }

    private Code ash(String name, VectorFloat<?>[] vectors, int bits) throws Exception
    {
        int dimensions = dimension / 2;
        AsymmetricHashing ash = timed(name + " training", 1, () ->
            AsymmetricHashing.initialize(VectorData.values(sample(vectors, 10 * dimension)), COSINE, AsymmetricHashing.ITQ,
                                         AsymmetricHashing.HEADER_BITS + dimensions * bits, 1, bits, pool));
        ASHVectors codes = timed(name + " encoding", vectors.length, () -> ash.encodeAll(VectorData.values(vectors), pool));
        FileChannel file = create("codes-ash");
        CodeFiles.write(codes, file);
        print("  %s: %d bytes a code (%d in the file of the prototype), model %d KB of heap, %d KB in a file", name,
              codes.getCompressedSize(), file.size() / vectors.length, ash.ramBytesUsed() >> 10, ash.compressorSize() >> 10);
        return new Code(name, codes, CodeFiles.cosine(ash, directory.resolve("codes-ash")), BuildScoreProvider.ashBuildScoreProvider(codes), file);
    }

    private void codes() throws Exception
    {
        VectorFloat<?>[] vectors = base(count);
        VectorFloat<?>[] queries = queries();
        float[] kth = VectorData.kthSimilarities(vectors, queries, K, Bits.ALL, pool);
        List<Code> codes = List.of(pq("PQ 1/16", vectors, dimension / 4),
                                   pq("PQ 1/32", vectors, dimension / 8),
                                   ash("ASH 2 bits", vectors, 2));

        ImmutableGraphIndex exact = timed("graph from the vectors", count, () ->
            VectorData.build(BuildScoreProvider.randomAccessScoreProvider(VectorData.values(vectors), COSINE), vectors, pool));
        try (GraphFile file = write("graph-exact", exact, vectors))
        {
            print("  record %d bytes", file.layout.recordBytes);
            for (Code code : codes)
            {
                print(" the graph from the vectors, walked with %s", code.name);
                for (int beam : new int[]{ 32, 64, 128 })
                    searches(file, code.name, code.mapped::scoreFunction, queries, kth, beam, Bits.ALL);
                searches(file, code.name + ", codes on heap", query -> code.heap.precomputedScoreFunctionFor(query, COSINE),
                         queries, kth, 64, Bits.ALL);
            }
        }
        for (Code code : codes)
        {
            ImmutableGraphIndex own = timed("graph from " + code.name, count, () -> VectorData.build(code.build, vectors, pool));
            try (GraphFile file = write("graph-own", own, vectors))
            {
                for (int beam : new int[]{ 32, 64, 128 })
                    searches(file, code.name + ", its own graph", code.mapped::scoreFunction, queries, kth, beam, Bits.ALL);
            }
            code.close();
        }
    }

    // ---- compactions from the codes

    /** A segment on disk, and which vector each ordinal is. */
    private static final class Segment
    {
        final GraphFile file;
        final int[] ids;

        Segment(GraphFile file, int[] ids)
        {
            this.file = file;
            this.ids = ids;
        }
    }

    /**
     * 16 frozen segments are compacted by four, twice, then the one that is left is rebuilt twice, each time without a fifth
     * of its vectors. Every output is a new graph, built from the codes of the vectors that stay; the full vectors are read
     * from the inputs. At the end {@code count} vectors are left, and the graph is compared with those built at once.
     */
    private void compactions() throws Exception
    {
        int first = (int) (count / 0.64);
        VectorFloat<?>[] vectors = base(first);
        VectorFloat<?>[] queries = queries();
        // the round of the rebuilds in which a vector is dead, 2 for those that stay
        int[] deadIn = new int[first];
        Arrays.fill(deadIn, 2);
        Random random = new Random(13);
        for (int round = 0, left = first; round < 2; round++)
        {
            int next = round == 0 ? count * 5 / 4 : count;
            for (; left > next; left--)
            {
                int i = random.nextInt(first);
                while (deadIn[i] != 2)
                    i = random.nextInt(first);
                deadIn[i] = round;
            }
        }
        for (Code all : List.of(pq("PQ 1/16", vectors, dimension / 4),
                                pq("PQ 1/32", vectors, dimension / 8),
                                ash("ASH 2 bits", vectors, 2)))
        {
            print(" %s", all.name);
            List<Segment> segments = new ArrayList<>();
            for (int s = 0; s < 16; s++)
            {
                int[] ids = IntStream.range((int) (s * (long) first / 16), (int) ((s + 1) * (long) first / 16)).toArray();
                VectorFloat<?>[] own = select(vectors, ids);
                segments.add(new Segment(write("segment-0-" + s, VectorData.build(
                    BuildScoreProvider.randomAccessScoreProvider(VectorData.values(own), COSINE), own, pool), own), ids));
            }
            for (int compaction = 1; compaction <= 4; compaction++)
            {
                int round = compaction - 3;
                List<Segment> outputs = new ArrayList<>();
                int inputs = compaction <= 2 ? 4 : 1;
                for (int from = 0; from < segments.size(); from += inputs)
                {
                    List<Segment> merged = segments.subList(from, from + inputs);
                    outputs.add(compact("segment-" + compaction + '-' + from, merged, all.heap, id -> deadIn[id] > round));
                }
                for (Segment segment : segments)
                    segment.file.close();
                segments = outputs;
                if (segments.size() == 1)
                    recallOf("after compaction " + compaction, segments.get(0).file, vectors, segments.get(0).ids, all.heap,
                             queries);
            }
            Segment last = segments.get(0);
            VectorFloat<?>[] own = select(vectors, last.ids);
            try (GraphFile once = write("segment-once", VectorData.build(scoresOf(select(all.heap, last.ids)), own, pool), own))
            {
                recallOf("built once from the codes", once, vectors, last.ids, all.heap, queries);
            }
            try (GraphFile exact = write("segment-exact", VectorData.build(
                BuildScoreProvider.randomAccessScoreProvider(VectorData.values(own), COSINE), own, pool), own))
            {
                recallOf("built once from the vectors", exact, vectors, last.ids, all.heap, queries);
            }
            last.file.close();
            all.close();
        }
    }

    private Segment compact(String name, List<Segment> inputs, CompressedVectors codes, IntPredicate isLive) throws IOException
    {
        List<Integer> ids = new ArrayList<>();
        List<VectorFloat<?>> vectors = new ArrayList<>();
        for (Segment input : inputs)
        {
            FullVectors full = input.file.fullVectors();
            for (int ordinal = 0; ordinal < input.ids.length; ordinal++)
            {
                if (isLive.test(input.ids[ordinal]))
                {
                    ids.add(input.ids[ordinal]);
                    vectors.add(full.read(ordinal).copy());
                }
            }
        }
        int[] kept = ids.stream().mapToInt(id -> id).toArray();
        VectorFloat<?>[] own = vectors.toArray(new VectorFloat<?>[0]);
        return new Segment(write(name, VectorData.build(scoresOf(select(codes, kept)), own, pool), own), kept);
    }

    private static VectorFloat<?>[] select(VectorFloat<?>[] vectors, int[] ids)
    {
        return Arrays.stream(ids).mapToObj(id -> vectors[id]).toArray(VectorFloat<?>[]::new);
    }

    private static CompressedVectors select(CompressedVectors codes, int[] ids)
    {
        if (codes instanceof ASHVectors)
        {
            ASHVectors ash = (ASHVectors) codes;
            return new ASHVectors((AsymmetricHashing) ash.getCompressor(),
                                  Arrays.stream(ids).mapToObj(ash::get).toArray(AsymmetricHashing.QuantizedVector[]::new));
        }
        PQVectors pq = (PQVectors) codes;
        ByteSequence<?>[] kept = Arrays.stream(ids).mapToObj(id -> pq.get(id).copy()).toArray(ByteSequence<?>[]::new);
        return new ImmutablePQVectors(pq.getCompressor(), kept, kept.length, 1);
    }

    private static BuildScoreProvider scoresOf(CompressedVectors codes)
    {
        return codes instanceof ASHVectors ? BuildScoreProvider.ashBuildScoreProvider((ASHVectors) codes)
                                           : BuildScoreProvider.pqBuildScoreProvider(COSINE, (PQVectors) codes);
    }

    private void recallOf(String name, GraphFile file, VectorFloat<?>[] vectors, int[] ids, CompressedVectors codes,
                          VectorFloat<?>[] queries) throws IOException
    {
        CompressedVectors own = select(codes, ids);
        float[] kth = VectorData.kthSimilarities(select(vectors, ids), queries, K, Bits.ALL, pool);
        for (int beam : new int[]{ 32, 64 })
            searches(file, name + ", " + ids.length, query -> own.precomputedScoreFunctionFor(query, COSINE), queries, kth, beam,
                     Bits.ALL);
    }

    private interface Scores
    {
        ScoreFunction of(VectorFloat<?> query);
    }

    /**
     * Searches a graph with one thread as a segment task does, and scores all that it finds with the full vectors. The
     * files are in the page cache.
     *
     * @return the recall
     */
    private static double searches(GraphFile file, String name, Scores codes, VectorFloat<?>[] queries, float[] kth, int beam,
                                   Bits accepted) throws IOException
    {
        return searches(file, name, codes, queries, kth, beam, accepted, Integer.MAX_VALUE);
    }

    private static double searches(GraphFile file, String name, Scores codes, VectorFloat<?>[] queries, float[] kth, int beam,
                                   Bits accepted, int maxExpanded) throws IOException
    {
        FullVectors full = file.fullVectors();
        double[] means = new double[ROUNDS];
        long[] nanos = new long[queries.length];
        long expanded = 0;
        long scored = 0;
        int found = 0;
        long reads = 0;
        int stopped = 0;
        try (GraphFile.Searcher searcher = file.new Searcher(beam))
        {
            for (int round = -WARM_UP_ROUNDS; round < ROUNDS; round++)
            {
                expanded = scored = found = stopped = 0;
                reads = searcher.reader.reads();
                for (int q = 0; q < queries.length; q++)
                {
                    long start = System.nanoTime();
                    SearchResult result = searcher.search(queries[q], codes.of(queries[q]), beam, accepted, maxExpanded,
                                                          start + NEVER);
                    int found1 = 0;
                    for (SearchResult.NodeScore node : result.getNodes())
                        found1 += COSINE.compare(queries[q], full.read(node.node)) >= kth[q] ? 1 : 0;
                    nanos[q] = System.nanoTime() - start;
                    found += Math.min(K, found1);
                    expanded += searcher.view.expanded();
                    scored += result.getVisitedCount();
                    stopped += searcher.view.isStopped() ? 1 : 0;
                }
                reads = searcher.reader.reads() - reads;
                if (round >= 0)
                    means[round] = Arrays.stream(nanos).average().getAsDouble() / 1000;
            }
        }
        Arrays.sort(means);
        Arrays.sort(nanos);
        double recall = found / (double) (K * queries.length);
        int n = queries.length;
        print("    %-28s beam %3d: recall@10 %.3f, %6.0f us a query (rounds %.0f to %.0f), p99 %.0f us, %d expanded, %d scored,"
              + " %.1f records read, %d searches stopped", name, beam, recall, means[ROUNDS / 2], means[0], means[ROUNDS - 1],
              nanos[n * 99 / 100] / 1e3, expanded / n, scored / n, reads / (double) n, stopped);
        return recall;
    }

    // ---- identical vectors

    private void identical() throws Exception
    {
        VectorFloat<?>[] queries = queries();
        for (int variant = 0; variant < 5; variant++)
        {
            VectorFloat<?>[] vectors = base(count);
            Random random = new Random(5);
            FixedBitSet group = new FixedBitSet(count);
            String name = "no copies";
            if (variant == 1 || variant == 3)
            {
                name = "1% are copies, each of another vector";
                for (int i = 0; i < count / 100; i++)
                    vectors[random.nextInt(count)] = vectors[random.nextInt(count)];
            }
            if (variant >= 2)
            {
                int size = variant == 4 ? count / 10 : 1000;
                name = (variant == 3 ? name + ", and " : "") + size + " are the same vector";
                VectorFloat<?> same = vectors[0];
                while (group.cardinality() < size)
                {
                    int i = random.nextInt(count);
                    vectors[i] = same;
                    group.set(i);
                }
            }
            print(" %s", name);
            ProductQuantization pq = trainPq(vectors, dimension / 4);
            PQVectors codes = pq.encodeAll(VectorData.values(vectors), pool);
            try (FileChannel codesFile = create("codes-identical"))
            {
                CodeFiles.write(codes, codesFile);
                MappedCodes mapped = CodeFiles.cosine(pq, directory.resolve("codes-identical"));
                ImmutableGraphIndex graph = timed("graph", count, () ->
                    VectorData.build(BuildScoreProvider.pqBuildScoreProvider(COSINE, codes), vectors, pool));
                reachable(graph, group);
                try (GraphFile file = write("graph-identical", graph, vectors))
                {
                    int beam = 64;
                    searches(file, "queries of the set", mapped::scoreFunction, queries,
                             VectorData.kthSimilarities(vectors, queries, K, Bits.ALL, pool), beam, Bits.ALL);
                    FixedBitSet tenth = random(count, 10);
                    searches(file, "the same, 10% accepted", mapped::scoreFunction, queries,
                             VectorData.kthSimilarities(vectors, queries, K, tenth, pool), beam, tenth);
                    if (group.cardinality() == 0)
                        continue;
                    VectorFloat<?>[] near = near(vectors[group.nextSetBit(0)], Arrays.copyOf(queries, 200));
                    // as a filter that leaves the boilerplate out
                    Bits others = Bits.inverseOf(group);
                    // most of the group is dead, as after boilerplate was replaced
                    int kept = group.nextSetBit(group.nextSetBit(0) + 1);
                    Bits few = i -> !group.get(i) || i == kept;
                    for (int limit : new int[]{ Integer.MAX_VALUE, 4 * beam })
                    {
                        print("   queries near the group, at most %d expanded", limit);
                        nearGroup(file, "all accepted", mapped, vectors, near, beam, Bits.ALL, limit);
                        nearGroup(file, "group not accepted", mapped, vectors, near, beam, others, limit);
                        nearGroup(file, "one of the group accepted", mapped, vectors, near, beam, few, limit);
                    }
                }
            }
        }
    }

    private void nearGroup(GraphFile file, String name, MappedCodes codes, VectorFloat<?>[] vectors, VectorFloat<?>[] near,
                           int beam, Bits accepted, int maxExpanded) throws IOException
    {
        searches(file, name, codes::scoreFunction, near, VectorData.kthSimilarities(vectors, near, K, accepted, pool), beam,
                 accepted, maxExpanded);
    }

    /**
     * The queries near one group miss the same vectors, so that a group is one sample: here are five, each in a graph with
     * 1,000 copies and in one without any.
     */
    private void groups() throws Exception
    {
        VectorFloat<?>[] queries = Arrays.copyOf(queries(), 200);
        int samples = 5;
        for (int size : new int[]{ 1, 1000 })
        {
            for (int build = 0; build < (size == 1 ? 1 : samples); build++)
            {
                VectorFloat<?>[] vectors = base(count);
                FixedBitSet group = new FixedBitSet(count);
                group.set(build);
                Random random = new Random(41 + build);
                while (group.cardinality() < size)
                {
                    int i = samples + random.nextInt(count - samples);
                    vectors[i] = vectors[build];
                    group.set(i);
                }
                PQVectors codes = trainPq(vectors, dimension / 4).encodeAll(VectorData.values(vectors), pool);
                ImmutableGraphIndex graph = VectorData.build(BuildScoreProvider.pqBuildScoreProvider(COSINE, codes), vectors, pool);
                try (GraphFile file = write("graph-groups", graph, vectors))
                {
                    for (int sample = size == 1 ? 0 : build; sample < (size == 1 ? samples : build + 1); sample++)
                    {
                        FixedBitSet excluded = new FixedBitSet(count);
                        for (int i = 0; i < count; i++)
                        {
                            if (size == 1 ? i == sample : group.get(i))
                                excluded.set(i);
                        }
                        misses(file, "group " + sample + " of " + size, codes, vectors, near(vectors[sample], queries),
                               Bits.inverseOf(excluded));
                    }
                }
            }
        }
    }

    private void misses(GraphFile file, String name, PQVectors codes, VectorFloat<?>[] vectors, VectorFloat<?>[] near,
                        Bits accepted) throws IOException
    {
        int beam = 64;
        for (int limit : new int[]{ Integer.MAX_VALUE, 16 * beam, 4 * beam })
        {
            float[] kth = VectorData.kthSimilarities(vectors, near, K, accepted, pool);
            FixedBitSet missed = new FixedBitSet(count);
            FixedBitSet wanted = new FixedBitSet(count);
            int misses = 0;
            long expanded = 0;
            try (GraphFile.Searcher searcher = file.new Searcher(beam))
            {
                for (int q = 0; q < near.length; q++)
                {
                    FixedBitSet found = new FixedBitSet(count);
                    ScoreFunction scores = codes.precomputedScoreFunctionFor(near[q], COSINE);
                    for (SearchResult.NodeScore node : searcher.search(near[q], scores, beam, accepted, limit,
                                                                       System.nanoTime() + NEVER).getNodes())
                        found.set(node.node);
                    expanded += searcher.view.expanded();
                    for (int i = 0; i < count; i++)
                    {
                        if (accepted.get(i) && COSINE.compare(near[q], vectors[i]) >= kth[q])
                        {
                            wanted.set(i);
                            if (!found.get(i))
                            {
                                misses++;
                                missed.set(i);
                            }
                        }
                    }
                }
            }
            print("  %-18s not accepted, limit %10d: recall@10 %.3f, %d expanded; %d vectors are neighbours, %d of them missed at"
                  + " least once", name, limit, 1 - misses / (double) (K * near.length), expanded / near.length,
                  wanted.cardinality(), missed.cardinality());
        }
    }

    static FixedBitSet random(int size, int oneOf)
    {
        Random random = new Random(11);
        FixedBitSet bits = new FixedBitSet(size);
        for (int i = 0; i < size; i++)
        {
            if (random.nextInt(oneOf) == 0)
                bits.set(i);
        }
        return bits;
    }

    /** A vector mixed with each of the queries, which stays the nearest one. */
    VectorFloat<?>[] near(VectorFloat<?> vector, VectorFloat<?>[] queries)
    {
        VectorFloat<?>[] near = new VectorFloat<?>[queries.length];
        for (int q = 0; q < queries.length; q++)
        {
            float[] values = new float[dimension];
            for (int d = 0; d < dimension; d++)
                values[d] = 0.7f * vector.get(d) + 0.3f * queries[q].get(d);
            near[q] = VectorData.unit(values);
        }
        return near;
    }

    /** Walks the whole graph from the entry node. */
    static void reachable(ImmutableGraphIndex graph, FixedBitSet group) throws IOException
    {
        int size = graph.getIdUpperBound();
        FixedBitSet seen = new FixedBitSet(size);
        ArrayDeque<Integer> left = new ArrayDeque<>();
        long edgesOfGroup = 0;
        long edgesInside = 0;
        try (ImmutableGraphIndex.View view = graph.getView())
        {
            left.add(view.entryNode().node);
            seen.set(view.entryNode().node);
            while (!left.isEmpty())
            {
                int node = left.poll();
                for (NodesIterator neighbours = view.getNeighborsIterator(0, node); neighbours.hasNext(); )
                {
                    int neighbour = neighbours.nextInt();
                    if (group.get(node))
                    {
                        edgesOfGroup++;
                        edgesInside += group.get(neighbour) ? 1 : 0;
                    }
                    if (!seen.getAndSet(neighbour))
                        left.add(neighbour);
                }
            }
        }
        int groupReached = 0;
        for (int i = 0; i < size; i++)
            groupReached += group.get(i) && seen.get(i) ? 1 : 0;
        print("  %d of %d nodes are reached from the entry, mean degree %.1f; of the group %d of %d, %.1f edges each, %.1f of them"
              + " inside the group", seen.cardinality(), size, graph.getAverageDegree(0), groupReached, group.cardinality(),
              edgesOfGroup / (double) Math.max(1, groupReached), edgesInside / (double) Math.max(1, groupReached));
    }

    // ---- the CPU of a rebuild

    /**
     * Vectors in a file, mapped in parts: more than the heap has room for.
     */
    private static final class VectorFile implements RandomAccessVectorValues
    {
        private static final int PART = 100_000;

        private final ByteBuffer[] parts;
        private final int[] ordinals;
        private final int dimension;

        VectorFile(FileChannel file, int[] ordinals, int dimension) throws IOException
        {
            this.ordinals = ordinals;
            this.dimension = dimension;
            long partBytes = PART * (long) dimension * Float.BYTES;
            parts = new ByteBuffer[(int) ((file.size() + partBytes - 1) / partBytes)];
            for (int i = 0; i < parts.length; i++)
                parts[i] = file.map(FileChannel.MapMode.READ_ONLY, i * partBytes, Math.min(partBytes, file.size() - i * partBytes));
        }

        @Override
        public int size()
        {
            return ordinals.length;
        }

        @Override
        public int dimension()
        {
            return dimension;
        }

        @Override
        public VectorFloat<?> getVector(int node)
        {
            int ordinal = ordinals[node];
            ByteBuffer part = parts[ordinal / PART].duplicate();
            part.position(ordinal % PART * dimension * Float.BYTES);
            float[] values = new float[dimension];
            part.asFloatBuffer().get(values);
            return VectorData.TYPES.createFloatVector(values);
        }

        @Override
        public boolean isValueShared()
        {
            return false;
        }

        @Override
        public RandomAccessVectorValues copy()
        {
            return this;
        }
    }

    private void rebuild() throws Exception
    {
        int distinct = Math.min(count, files == null ? 100_000 : 200_000);
        VectorFloat<?>[] vectors = base(distinct);

        // the first insertion of a new vector, in the recent graph with the vectors on heap
        VectorFloat<?>[] recent = Arrays.copyOf(vectors, Math.min(50_000, distinct));
        timed("insertion in a recent graph of " + recent.length, recent.length, () ->
            VectorData.build(BuildScoreProvider.randomAccessScoreProvider(VectorData.values(recent), COSINE), recent, pool));

        ProductQuantization pq = timed("training", 1, () -> trainPq(vectors, dimension / 4));
        try (FileChannel file = create("vectors"))
        {
            // beyond those that there are, each is a mix of two of them
            Random random = new Random(13);
            ByteBuffer buffer = ByteBuffer.allocateDirect(dimension * Float.BYTES);
            for (int i = 0; i < count; i++)
            {
                VectorFloat<?> vector = vectors[i % distinct];
                if (i >= distinct)
                {
                    VectorFloat<?> other = vectors[random.nextInt(distinct)];
                    float[] values = new float[dimension];
                    for (int d = 0; d < dimension; d++)
                        values[d] = 0.7f * vector.get(d) + 0.3f * other.get(d);
                    vector = VectorData.unit(values);
                }
                buffer.clear();
                for (int d = 0; d < dimension; d++)
                    buffer.putFloat(vector.get(d));
                buffer.flip();
                while (buffer.hasRemaining())
                    file.write(buffer);
            }
            Arrays.fill(vectors, null);
            Arrays.fill(recent, null);

            FixedBitSet dead = random(count, 5);
            int[] live = IntStream.range(0, count).filter(i -> !dead.get(i)).toArray();
            print(" a segment of %d vectors, %d of them dead", count, count - live.length);
            VectorFile left = new VectorFile(file, live, dimension);

            long cpu = SYSTEM.getProcessCpuTime();
            long start = System.nanoTime();
            PQVectors codes = timed("encoding again", live.length, () -> pq.encodeAll(left, pool));
            ImmutableGraphIndex graph = timed("graph from the codes", live.length, () ->
                VectorData.build(BuildScoreProvider.pqBuildScoreProvider(COSINE, codes), left, pool));
            print("  graph %d bytes of heap a node, codes %d", graph.ramBytesUsed() / live.length,
                  codes.ramBytesUsed() / live.length);
            Path path = directory.resolve("graph-rebuilt");
            Files.deleteIfExists(path);
            timed("writing, one thread", live.length, () -> {
                GraphFile.write(path, graph, left);
                return null;
            });
            double cpuSeconds = (SYSTEM.getProcessCpuTime() - cpu) / 1e9;
            print("  the rebuild: %.1f s, CPU %.1f s: %.2f ms for each vector kept, %.2f ms for each dead one, file of %d bytes a"
                  + " vector",
                  (System.nanoTime() - start) / 1e9, cpuSeconds, cpuSeconds * 1e3 / live.length,
                  cpuSeconds * 1e3 / (count - live.length), Files.size(path) / live.length);
        }
    }

    // ---- the versions of the live set

    /** The segments of a node with 125 million live vectors, 20% dead ones beside them. */
    private static final int SEGMENTS = 90;
    private static final int SEGMENT_VECTORS = 156_250_000 / SEGMENTS;
    private static final int RECENT_VECTORS = 157_000;

    private void live()
    {
        int[] sizes = new int[SEGMENTS + 1];
        Arrays.fill(sizes, SEGMENT_VECTORS);
        sizes[SEGMENTS] = RECENT_VECTORS;
        LiveVersion first = LiveVersion.empty(sizes);
        print(" a live set of %d segments of %d vectors and a recent graph of %d: %.1f MB of heap", SEGMENTS, SEGMENT_VECTORS,
              RECENT_VECTORS, LiveVersion.bytes(List.of(first)) / 1e6);
        print(" 1,000 changed vectors a second: each clears a bit of any segment and sets one of the recent graph");
        for (int refreshes : new int[]{ 1, 10, 100 })
            publish(first, refreshes, 1000 / refreshes);
        print(" 10,000 changed vectors a second");
        publish(first, 100, 100);
        print(" 100 refreshes a second, each with a bit of every segment");
        publish(first, 100, SEGMENTS);
        reads(first, sizes);
        ids();
    }

    /**
     * Publishes 20 s of versions, without waiting, after as many to warm up. Each of 64 searches holds the version that
     * was the last when it began.
     */
    private static void publish(LiveVersion first, int perSecond, int changes)
    {
        Random random = new Random(17);
        int seconds = 20;
        int versions = Math.max(2000, perSecond * seconds);
        long[] nanos = new long[versions];
        List<LiveVersion> published = new ArrayList<>();
        long allocated = 0;
        LiveVersion last = first;
        int recent = 0;
        for (int i = -versions; i < versions; i++)
        {
            long[] cleared = new long[changes];
            long[] set = new long[changes];
            for (int c = 0; c < changes; c++)
            {
                int segment = changes == SEGMENTS ? c : random.nextInt(SEGMENTS);
                cleared[c] = LiveVersion.position(segment, random.nextInt(SEGMENT_VECTORS));
                set[c] = LiveVersion.position(SEGMENTS, recent++ % RECENT_VECTORS);
            }
            long bytes = THREADS.getThreadAllocatedBytes(Thread.currentThread().getId());
            long start = System.nanoTime();
            last = last.with(cleared, set);
            if (i < 0)
                continue;
            nanos[i] = System.nanoTime() - start;
            allocated += THREADS.getThreadAllocatedBytes(Thread.currentThread().getId()) - bytes;
            if (published.size() == 256)
                published.remove(0);
            published.add(last);
        }
        Arrays.sort(nanos);
        double mean = Arrays.stream(nanos).average().getAsDouble();
        print("  %3d refreshes of %4d changes: median %.1f us, mean %.1f, p99 %.1f, %.3f%% of a core, %.0f KB each, %.2f MB/s",
              perSecond, changes, nanos[versions / 2] / 1e3, mean / 1e3, nanos[versions * 99 / 100] / 1e3, mean * perSecond / 1e7,
              allocated / 1e3 / versions, allocated / 1e6 / versions * perSecond);

        // the memory that the older versions add to the last one
        long alone = LiveVersion.bytes(List.of(last));
        for (int holdMillis : new int[]{ 100, 1000 })
        {
            // just after a refresh: every search that runs began before it, at any moment of the time that a search takes
            Collection<LiveVersion> held = new ArrayList<>();
            held.add(last);
            for (int search = 0; search < 64; search++)
                held.add(published.get(Math.max(0, 254 - (int) (random.nextInt(holdMillis) * (long) perSecond / 1000))));
            print("     held by 64 searches of up to %d ms: %.2f MB more", holdMillis, (LiveVersion.bytes(held) - alone) / 1e6);
        }
        print("     held by 256 kept views, each with the next version: %.1f MB more",
              (LiveVersion.bytes(published) - alone) / 1e6);
    }

    private static void reads(LiveVersion version, int[] sizes)
    {
        int[] ordinals = new Random(19).ints(1 << 16, 0, sizes[0]).toArray();
        FixedBitSet flat = new FixedBitSet(sizes[0]);
        Bits paged = version.bits(0);
        IntFunction<Double> round = which -> {
            Bits bits = which == 0 ? paged : flat;
            int set = 0;
            long start = System.nanoTime();
            for (int repeat = 0; repeat < 100; repeat++)
            {
                for (int ordinal : ordinals)
                    set += bits.get(ordinal) ? 1 : 0;
            }
            double nanos = (System.nanoTime() - start) / (100.0 * ordinals.length);
            return set == 0 ? nanos : -1;
        };
        double[] best = { Double.MAX_VALUE, Double.MAX_VALUE };
        for (int i = 0; i < 20; i++)
        {
            for (int which = 0; which < 2; which++)
                best[which] = Math.min(best[which], round.apply(which));
        }
        print(" a test of a random bit: %.2f ns in pages, %.2f ns in one array", best[0], best[1]);
    }

    /** From an id to its position: a search in the sorted ids of each segment that may have it. */
    private static void ids()
    {
        LongBuffer[] segments = new LongBuffer[SEGMENTS];
        for (int s = 0; s < SEGMENTS; s++)
            segments[s] = ByteBuffer.allocateDirect(SEGMENT_VECTORS * Long.BYTES).asLongBuffer();
        for (int s = 0; s < SEGMENTS; s++)
        {
            for (int i = 0; i < SEGMENT_VECTORS; i++)
                segments[s].put(i, s * (long) SEGMENT_VECTORS + i);
        }
        findIds(segments, "ranges of ids that do not meet");

        // as after a rebuild from the rows, which are in the order of their tokens: an id can be in any segment
        Random random = new Random(23);
        int[] sizes = new int[SEGMENTS];
        for (long id = 0; id < SEGMENTS * (long) SEGMENT_VECTORS; id++)
        {
            int s = random.nextInt(SEGMENTS);
            while (sizes[s] == SEGMENT_VECTORS)
                s = (s + 1) % SEGMENTS;
            segments[s].put(sizes[s]++, id);
        }
        findIds(segments, "ids of the whole range, at random");
    }

    private static void findIds(LongBuffer[] segments, String name)
    {
        Random random = new Random(29);
        for (boolean last : new boolean[]{ false, true })
        {
            double[] micros = new double[41];
            for (int round = -20; round < micros.length; round++)
            {
                long[] ids = new long[1000];
                for (int i = 0; i < ids.length; i++)
                    ids[i] = segments[last ? SEGMENTS - 1 : random.nextInt(SEGMENTS)].get(random.nextInt(SEGMENT_VECTORS));
                long start = System.nanoTime();
                int found = 0;
                for (long id : ids)
                    found += find(segments, id) >= 0 ? 1 : 0;
                if (round >= 0)
                    micros[round] = (System.nanoTime() - start) / 1e3 / ids.length;
                if (found != ids.length)
                    throw new AssertionError(found);
            }
            Arrays.sort(micros);
            print(" the position of an id among %d, segments with %s, %s: median %.1f us (%.1f to %.1f)",
                  SEGMENTS * (long) SEGMENT_VECTORS, name, last ? "in the last one searched" : "in any",
                  micros[micros.length / 2], micros[0], micros[micros.length - 1]);
        }
    }

    private static long find(LongBuffer[] segments, long id)
    {
        for (int s = 0; s < segments.length; s++)
        {
            LongBuffer ids = segments[s];
            int low = 0;
            int high = SEGMENT_VECTORS - 1;
            if (id < ids.get(low) || id > ids.get(high))
                continue;
            while (low <= high)
            {
                int middle = (low + high) >>> 1;
                long value = ids.get(middle);
                if (value == id)
                    return LiveVersion.position(s, middle);
                if (value < id)
                    low = middle + 1;
                else
                    high = middle - 1;
            }
        }
        return -1;
    }
}
