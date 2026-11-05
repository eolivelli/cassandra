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
import io.github.jbellis.jvector.graph.similarity.*;
import io.github.jbellis.jvector.quantization.*;
import io.github.jbellis.jvector.util.*;
import io.github.jbellis.jvector.vector.*;
import io.github.jbellis.jvector.vector.types.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** K output shards: K many-to-one merges over the same sources vs K rebuilds. Shards are contiguous rowid ranges, as token order gives. */
public class KMerge {
    static final VectorSimilarityFunction VSF = VectorSimilarityFunction.COSINE;

    /** top-10 across all shard graphs, as SAI merges per-sstable results; returns recall */
    static double recall(List<Path> outs, List<int[]> newToGlobal, List<VectorFloat<?>> queries, int[][] gt, List<VectorFloat<?>> all) throws Exception {
        long hit = 0;
        var readers = new ArrayList<ReaderSupplier>(); var idx = new ArrayList<OnDiskGraphIndex>();
        for (Path p : outs) { var r = ReaderSupplierFactory.open(p); readers.add(r); idx.add(OnDiskGraphIndex.load(r)); }
        for (int q = 0; q < queries.size(); q++) {
            var heap = new PriorityQueue<float[]>(Comparator.comparingDouble(a -> a[0]));
            for (int s = 0; s < idx.size(); s++) {
                try (var view = idx.get(s).getView(); var searcher = new GraphSearcher(idx.get(s))) {
                    var ssp = DefaultSearchScoreProvider.exact(queries.get(q), VSF, (RandomAccessVectorValues) view);
                    for (var ns : searcher.search(ssp, 10, 100, 0f, 0f, Bits.ALL).getNodes()) {
                        int g = newToGlobal.get(s)[ns.node];
                        heap.add(new float[]{VSF.compare(queries.get(q), all.get(g)), g});
                        if (heap.size() > 10) heap.poll();
                    }
                }
            }
            Set<Integer> want = new HashSet<>(); for (int g : gt[q]) want.add(g);
            for (var e : heap) if (want.contains((int) e[1])) hit++;
        }
        for (var r : readers) r.close();
        return hit / (10.0 * queries.size());
    }

    public static void main(String[] a) throws Exception {
        int n = Integer.parseInt(a[0]); MergeBench.DIM = Integer.parseInt(a[1]); int DIM = MergeBench.DIM; int k = Integer.parseInt(a[2]);
        Path dir = Files.createTempDirectory(Path.of(a[3]), "km");
        int[] mergeKs = Arrays.stream(a[4].split(",")).mapToInt(Integer::parseInt).toArray();
        int[] rebuildKs = Arrays.stream(a[5].split(",")).mapToInt(Integer::parseInt).toArray();
        int jfrK = Integer.parseInt(a[6]);
        float[][] centers = new float[200][DIM];
        for (var c : centers) for (int d = 0; d < DIM; d++) c[d] = (float) MergeBench.rnd.nextGaussian();
        var all = MergeBench.gen(n, centers); var queries = MergeBench.gen(100, centers);
        var simd = PhysicalCoreExecutor.pool(); var fjp = ForkJoinPool.commonPool();
        int per = n / k; int degree = 32, beam = 100, M = DIM / 4;
        long t0 = System.nanoTime();
        var sources = new ArrayList<OnDiskGraphIndex>(); var compressed = new ArrayList<CompressedVectors>(); var supp = new ArrayList<ReaderSupplier>();
        for (int s = 0; s < k; s++) {
            var ravv = new ListRandomAccessVectorValues(new ArrayList<>(all.subList(s * per, (s + 1) * per)), DIM);
            var b = new GraphIndexBuilder(BuildScoreProvider.randomAccessScoreProvider(ravv, VSF), DIM, degree, beam, 1.2f, 1.2f, true, true, simd, fjp);
            var g = b.build(ravv);
            Path p = dir.resolve("src" + s); MergeBench.write(g, ravv, p); b.close();
            var rs = new SimpleMappedReader.Supplier(p); supp.add(rs); sources.add(OnDiskGraphIndex.load(rs));
            var pq = ProductQuantization.compute(ravv, M, 256, false, KMeansPlusPlusClusterer.UNWEIGHTED, simd, fjp);
            compressed.add((PQVectors) pq.encodeAll(ravv, simd));
        }
        System.out.printf("n=%d dim=%d sources=%d cores=%d; built sources in %.1fs%n", n, DIM, k, Runtime.getRuntime().availableProcessors(), (System.nanoTime() - t0) / 1e9);
        int[] allGlobal = new int[per * k]; for (int i = 0; i < allGlobal.length; i++) allGlobal[i] = i;
        int[][] gt = MergeBench.groundTruth(queries, all, allGlobal);
        var sharedPq = ProductQuantization.compute(new ListRandomAccessVectorValues(all, DIM), M, 256, false, KMeansPlusPlusClusterer.UNWEIGHTED, simd, fjp);

        System.out.println("K | method | total_s | slowest_shard_s | recall@10 (top-10 over all shards)");
        for (int K : mergeKs) {
            int failed = 0; var outs = new ArrayList<Path>(); var maps = new ArrayList<int[]>(); double max = 0; t0 = System.nanoTime();
            jdk.jfr.Recording rec = null;
            if (K == jfrK) { rec = new jdk.jfr.Recording(jdk.jfr.Configuration.getConfiguration("profile")); rec.setDestination(Path.of(a[3], "merge-k" + K + ".jfr")); rec.start(); }
            for (int shard = 0; shard < K; shard++) {
                long ts = System.nanoTime();
                var bits = new ArrayList<FixedBitSet>(); int liveCount = 0;
                for (int s = 0; s < k; s++) { var fb = new FixedBitSet(per); int from = (int) ((long) per * shard / K), to = (int) ((long) per * (shard + 1) / K); for (int i = from; i < to; i++) fb.set(i); liveCount += to - from; bits.add(fb); }
                var c = new OnDiskGraphIndexCompactor(sources, compressed, bits, VSF, null);
                Path g = dir.resolve("m" + K + "_" + shard), pqf = dir.resolve("m" + K + "_" + shard + ".pq");
                try { c.compact(g, pqf); } catch (RuntimeException e) {
                    Throwable root = e; while (root.getCause() != null) root = root.getCause();
                    System.out.printf("   K=%d shard=%d FAILED after %.1fs: %s%n", K, shard, (System.nanoTime() - ts) / 1e9, root);
                    failed++; Files.deleteIfExists(g); Files.deleteIfExists(pqf); continue;
                }
                int[] map = new int[liveCount]; var mappers = c.ordinalMappers();
                for (int s = 0; s < k; s++) for (int i = 0; i < per; i++) if (bits.get(s).get(i)) map[mappers.get(s).oldToNew(i)] = s * per + i;
                outs.add(g); maps.add(map); Files.deleteIfExists(pqf);
                max = Math.max(max, (System.nanoTime() - ts) / 1e9);
                System.out.printf("   K=%d shard=%d merge %.1fs%n", K, shard, (System.nanoTime() - ts) / 1e9);
            }
            double tot = (System.nanoTime() - t0) / 1e9;
            if (rec != null) rec.stop();
            System.out.printf("%d | merge | %.1f | %.1f | %.4f | failed_shards=%d%n", K, tot, max, recall(outs, maps, queries, gt, all), failed);
            for (Path p : outs) Files.deleteIfExists(p);
        }
        for (int K : rebuildKs) {
            var outs = new ArrayList<Path>(); var maps = new ArrayList<int[]>(); double max = 0; t0 = System.nanoTime();
            for (int shard = 0; shard < K; shard++) {
                long ts = System.nanoTime();
                var vecs = new ArrayList<VectorFloat<?>>(); var ids = new ArrayList<Integer>();
                for (int s = 0; s < k; s++) { int from = (int) ((long) per * shard / K), to = (int) ((long) per * (shard + 1) / K); for (int i = from; i < to; i++) { vecs.add(all.get(s * per + i)); ids.add(s * per + i); } }
                var ravv = new ListRandomAccessVectorValues(vecs, DIM);
                var pqv = (PQVectors) sharedPq.encodeAll(ravv, simd);
                var b = new GraphIndexBuilder(BuildScoreProvider.pqBuildScoreProvider(VSF, pqv), DIM, degree, beam, 1.2f, 1.2f, true, true, simd, fjp);
                var g = b.build(ravv);
                Path p = dir.resolve("r" + K + "_" + shard); MergeBench.write(g, ravv, p); b.close();
                outs.add(p); maps.add(ids.stream().mapToInt(i -> i).toArray());
                max = Math.max(max, (System.nanoTime() - ts) / 1e9);
            }
            double tot = (System.nanoTime() - t0) / 1e9;
            System.out.printf("%d | rebuild | %.1f | %.1f | %.4f%n", K, tot, max, recall(outs, maps, queries, gt, all));
            for (Path p : outs) Files.deleteIfExists(p);
        }
        for (var s : supp) s.close();
        System.exit(0);
    }
}
