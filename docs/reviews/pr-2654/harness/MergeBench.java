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

import io.github.jbellis.jvector.disk.*;
import io.github.jbellis.jvector.graph.*;
import io.github.jbellis.jvector.graph.disk.*;
import io.github.jbellis.jvector.graph.disk.feature.*;
import io.github.jbellis.jvector.graph.similarity.*;
import io.github.jbellis.jvector.quantization.*;
import io.github.jbellis.jvector.util.*;
import io.github.jbellis.jvector.vector.*;
import io.github.jbellis.jvector.vector.types.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;
import java.util.stream.*;

/** Rebuild-from-scratch (what CompactionGraph does) vs OnDiskGraphIndexCompactor, same sources. */
public class MergeBench {
    static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
    static final VectorSimilarityFunction VSF = VectorSimilarityFunction.COSINE;
    public static int DIM, DEGREE = 32, BEAM = 100;
    static Random rnd = new Random(42);

    static List<VectorFloat<?>> gen(int n, float[][] centers) {
        var out = new ArrayList<VectorFloat<?>>(n);
        for (int i = 0; i < n; i++) {
            float[] c = centers[rnd.nextInt(centers.length)], v = new float[DIM];
            double norm = 0;
            for (int d = 0; d < DIM; d++) { v[d] = c[d] + 0.35f * (float) rnd.nextGaussian(); norm += v[d] * v[d]; }
            norm = Math.sqrt(norm);
            for (int d = 0; d < DIM; d++) v[d] /= norm;
            out.add(vts.createFloatVector(v));
        }
        return out;
    }

    static void write(ImmutableGraphIndex g, RandomAccessVectorValues ravv, Path p) throws Exception {
        try (var w = new OnDiskGraphIndexWriter.Builder(g, p).with(new InlineVectors(DIM))
                .withMapper(new OrdinalMapper.IdentityMapper(ravv.size() - 1)).build()) {
            var local = ravv.threadLocalSupplier();
            Map<FeatureId, IntFunction<Feature.State>> s = Feature.singleStateFactory(FeatureId.INLINE_VECTORS,
                    o -> new InlineVectors.State(local.get().getVector(o)));
            w.write(s);
        }
    }

    static double recall(Path p, List<VectorFloat<?>> queries, int[][] gt, int[] newToGlobal) throws Exception {
        try (var rs = new SimpleMappedReader.Supplier(p)) {
            var idx = OnDiskGraphIndex.load(rs);
            int hit = 0, tot = 0;
            try (var view = idx.getView(); var searcher = new GraphSearcher(idx)) {
                for (int q = 0; q < queries.size(); q++) {
                    var ssp = DefaultSearchScoreProvider.exact(queries.get(q), VSF, (RandomAccessVectorValues) view);
                    var r = searcher.search(ssp, 10, 100, 0f, 0f, Bits.ALL);
                    Set<Integer> want = Arrays.stream(gt[q]).boxed().collect(Collectors.toSet());
                    for (var ns : r.getNodes()) if (want.contains(newToGlobal[ns.node])) hit++;
                    tot += 10;
                }
            }
            return (double) hit / tot;
        }
    }

    static int[][] groundTruth(List<VectorFloat<?>> queries, List<VectorFloat<?>> all, int[] liveGlobal) {
        return queries.parallelStream().map(q -> {
            var heap = new PriorityQueue<float[]>(Comparator.comparingDouble(a -> a[0]));
            for (int g : liveGlobal) {
                heap.add(new float[]{VSF.compare(q, all.get(g)), g});
                if (heap.size() > 10) heap.poll();
            }
            return heap.stream().mapToInt(a -> (int) a[1]).toArray();
        }).toArray(int[][]::new);
    }

    public static void main(String[] a) throws Exception {
        int n = Integer.parseInt(a[0]); DIM = Integer.parseInt(a[1]); int k = Integer.parseInt(a[2]);
        Path dir = Files.createTempDirectory(Path.of(a[3]), "mb");
        float[][] centers = new float[200][DIM];
        for (var c : centers) for (int d = 0; d < DIM; d++) c[d] = (float) rnd.nextGaussian();
        var all = gen(n, centers);
        var queries = gen(300, centers);
        var simd = PhysicalCoreExecutor.pool(); var fjp = ForkJoinPool.commonPool();
        System.out.printf("n=%d dim=%d sources=%d degree=%d beam=%d cores=%d%n", n, DIM, k, DEGREE, BEAM, Runtime.getRuntime().availableProcessors());

        // sources: as flushed memtables (exact scoring)
        int[] sz = new int[k], off = new int[k]; boolean skew = a.length > 4 && a[4].equals("skew");
        { int used = 0; for (int s = 0; s < k; s++) { sz[s] = skew ? (s == 0 ? n - (k - 1) * (n / 10) : n / 10) : n / k; off[s] = used; used += sz[s]; } }
        double[] lives = a.length > 5 ? new double[]{1.0} : new double[]{1.0, 0.5, 0.25};
        System.out.println("source sizes " + Arrays.toString(sz));
        long t0 = System.nanoTime();
        var paths = new ArrayList<Path>(); var supp = new ArrayList<ReaderSupplier>(); var sources = new ArrayList<OnDiskGraphIndex>();
        for (int s = 0; s < k; s++) {
            var ravv = new ListRandomAccessVectorValues(new ArrayList<>(all.subList(off[s], off[s] + sz[s])), DIM);
            var b = new GraphIndexBuilder(BuildScoreProvider.randomAccessScoreProvider(ravv, VSF), DIM, DEGREE, BEAM, 1.2f, 1.2f, true, true, simd, fjp);
            var g = b.build(ravv);
            Path p = dir.resolve("src" + s); write(g, ravv, p); b.close(); paths.add(p);
            var rs = new SimpleMappedReader.Supplier(p); supp.add(rs); sources.add(OnDiskGraphIndex.load(rs));
        }
        System.out.printf("build %d source graphs: %.1fs%n", k, (System.nanoTime() - t0) / 1e9);

        System.out.println("live | method  | seconds | recall@10");
        for (double live : lives) {
            var r = new Random(7);
            var bits = new ArrayList<FixedBitSet>(); var liveGlobalL = new ArrayList<Integer>();
            for (int s = 0; s < k; s++) {
                var fb = new FixedBitSet(sz[s]);
                for (int i = 0; i < sz[s]; i++) if (live >= 1.0 || r.nextDouble() < live) { fb.set(i); liveGlobalL.add(off[s] + i); }
                bits.add(fb);
            }
            int[] liveGlobal = liveGlobalL.stream().mapToInt(i -> i).toArray();
            int[][] gt = groundTruth(queries, all, liveGlobal);

            // A: what CompactionGraph does today: PQ-scored full rebuild
            t0 = System.nanoTime();
            var liveVecs = new ArrayList<VectorFloat<?>>(liveGlobal.length);
            for (int g : liveGlobal) liveVecs.add(all.get(g));
            var ravv = new ListRandomAccessVectorValues(liveVecs, DIM);
            var pq = ProductQuantization.compute(ravv, DIM / 4, 256, false, KMeansPlusPlusClusterer.UNWEIGHTED, simd, fjp);
            var pqv = (PQVectors) pq.encodeAll(ravv, simd);
            var b = new GraphIndexBuilder(BuildScoreProvider.pqBuildScoreProvider(VSF, pqv), DIM, DEGREE, BEAM, 1.2f, 1.2f, true, true, simd, fjp);
            var g = b.build(ravv);
            Path out = dir.resolve("rebuild" + live); write(g, ravv, out); b.close();
            double tr = (System.nanoTime() - t0) / 1e9;
            System.out.printf("%.2f | rebuild | %7.1f | %.4f%n", live, tr, recall(out, queries, gt, liveGlobal));
            Files.deleteIfExists(out);

            // B: OnDiskGraphIndexCompactor
            t0 = System.nanoTime();
            var c = new OnDiskGraphIndexCompactor(sources, bits, VSF, null);
            Path out2 = dir.resolve("merge" + live);
            c.compact(out2);
            double tm = (System.nanoTime() - t0) / 1e9;
            int[] newToGlobal = new int[liveGlobal.length];
            var mappers = c.ordinalMappers();
            for (int s = 0; s < k; s++) for (int i = 0; i < sz[s]; i++) if (bits.get(s).get(i))
                newToGlobal[mappers.get(s).oldToNew(i)] = off[s] + i;
            System.out.printf("%.2f | merge   | %7.1f | %.4f%n", live, tm, recall(out2, queries, gt, newToGlobal));
            Files.deleteIfExists(out2);
        }
        for (var s : supp) s.close();
        for (var p : paths) Files.deleteIfExists(p);
        Files.deleteIfExists(dir);
        System.exit(0);
    }
}
