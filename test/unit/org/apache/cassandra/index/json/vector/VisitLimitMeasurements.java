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
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.NodeQueue;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.util.BoundedLongHeap;
import io.github.jbellis.jvector.util.FixedBitSet;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.model.Encodings;

import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.apache.cassandra.index.json.vector.VectorMeasurements.K;
import static org.apache.cassandra.index.json.vector.VectorMeasurements.print;

/**
 * Compares the rules for a walk that goes through many nodes that it may not return: recall and cost, with the records in
 * the page cache and with each read from the disk. The codes are in memory.
 */
final class VisitLimitMeasurements
{
    private static final int BEAM = 64;
    private static final int SAMPLES = 3;
    /** The most nodes that a walk expands, whatever the rule. */
    private static final int MAX_VISITS = 20_000;
    /** A node expanded costs as much as this number of codes scanned. */
    private static final int SCAN_COST_RATIO = 80;
    private static final int MAX_COPIES = 8;
    private static final int GRAPH_ENTRY = -1;
    private static final int DISK_QUERIES = 20;
    private static final long NEVER = Long.MAX_VALUE / 2;

    private enum Group
    {
        COPIES("1,000 copies"),
        /** As when a bulk load begins with them. */
        FIRST_COPIES("1,000 copies, the first vectors of the segment"),
        CONSECUTIVE_COPIES("1,000 copies, one after the other in its middle"),
        NEAR("1,000 near one another"),
        FIRST_NEAR("1,000 near one another, the first vectors of the segment");

        final String description;

        Group(String description)
        {
            this.description = description;
        }
    }

    private enum Rule
    {
        /** Four times what is expected when the nodes that are not accepted are spread evenly. */
        EXPECTED("4 x expected", false),
        /** The same; when it leaves less than a beam of results, the accepted vectors are scanned. */
        EXPECTED_OR_SCAN("4 x expected, scan if beam not full", false),
        MAXIMUM("20,000", false),
        /** Stops when it has cost as much as the scan of the accepted vectors, which then always follows. */
        SCAN("cost of a scan, then always scan", false),
        MAXIMUM_FEW_COPIES("20,000, 8 of each code", true),
        SCAN_FEW_COPIES("cost of a scan, 8 of each code", true),
        EXPECTED_FEW_COPIES("4 x expected, 8 of each code", true),
        /** No walk at all. */
        ONLY_SCAN("only a scan", false);

        static final Rule[] WALKS = { EXPECTED, EXPECTED_OR_SCAN, MAXIMUM, SCAN, MAXIMUM_FEW_COPIES, SCAN_FEW_COPIES,
                                      EXPECTED_FEW_COPIES };
        static final Rule[] PROPOSED = { MAXIMUM, SCAN };

        final String description;
        final boolean fewCopies;

        Rule(String description, boolean fewCopies)
        {
            this.description = description;
            this.fewCopies = fewCopies;
        }

        int limit(int beam, int accepted, int size)
        {
            int expected = (int) (4L * beam * size / accepted);
            switch (this)
            {
                case MAXIMUM:
                case MAXIMUM_FEW_COPIES:
                    return MAX_VISITS;
                case SCAN:
                case SCAN_FEW_COPIES:
                    return Math.min(MAX_VISITS, Math.max(expected, accepted / SCAN_COST_RATIO));
                default:
                    return Math.min(MAX_VISITS, expected);
            }
        }

        boolean scans(boolean isStopped, int results, int beam)
        {
            switch (this)
            {
                case SCAN:
                case SCAN_FEW_COPIES:
                    return isStopped;
                case EXPECTED_OR_SCAN:
                    return isStopped && results < beam;
                default:
                    return false;
            }
        }
    }

    /** The sum of the samples of a case with a rule. */
    private static final class Total
    {
        double recall;
        double worstRecall = 1;
        double expanded;
        double stopped;
        double scanned;
        double micros;
        double diskMicros;

        void add(double recall, double expanded, double stopped, double scanned, double micros, double diskMicros)
        {
            this.recall += recall / SAMPLES;
            worstRecall = Math.min(worstRecall, recall);
            this.expanded += expanded / SAMPLES;
            this.stopped += stopped / SAMPLES;
            this.scanned += scanned / SAMPLES;
            this.micros += micros / SAMPLES;
            this.diskMicros += diskMicros / SAMPLES;
        }
    }

    private final VectorMeasurements data;
    private final Map<String, Map<Rule, Total>> cases = new LinkedHashMap<>();

    VisitLimitMeasurements(VectorMeasurements data)
    {
        this.data = data;
    }

    void run() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        try (Graph graph = new Graph(untouched))
        {
            for (int sample = 0; sample < SAMPLES; sample++)
            {
                VectorFloat<?>[] part = Arrays.copyOfRange(queries, sample * 333, (sample + 1) * 333);
                measure("ordinary queries, all accepted", graph, part, all(true));
                measure("ordinary queries, a random 10% accepted", graph, part, VectorMeasurements.random(data.count, 10));
                VectorFloat<?> centre = untouched[sample];
                VectorFloat<?>[] near = data.near(centre, some);
                int[] nearest = byDistance(untouched, centre);
                FixedBitSet accepted = all(true);
                for (int i = 0; i < 1000; i++)
                    accepted.clear(nearest[i]);
                measure("the nearest 1,000 rejected, no copies", graph, near, accepted);
                accepted = all(false);
                Random random = new Random(sample);
                for (int i = data.count / 5; i < data.count; i++)
                {
                    if (random.nextInt(8) == 0)
                        accepted.set(nearest[i]);
                }
                measure("90% rejected, the nearest 20% among them", graph, near, accepted);
            }
        }
        for (int sample = 0; sample < SAMPLES; sample++)
        {
            for (Group kind : new Group[]{ Group.COPIES, Group.FIRST_COPIES, Group.NEAR })
            {
                VectorFloat<?>[] vectors = untouched.clone();
                VectorFloat<?> centre = vectors[sample];
                FixedBitSet group = group(vectors, sample, kind);
                FixedBitSet accepted = all(true);
                for (int i = 0; i < data.count; i++)
                {
                    if (group.get(i))
                        accepted.clear(i);
                }
                VectorFloat<?>[] near = data.near(centre, some);
                try (Graph graph = new Graph(vectors))
                {
                    measure(kind.description + ", rejected", graph, near, accepted);
                }
                if (kind != Group.COPIES)
                    continue;
                // as if a node had the ids of all the copies
                List<VectorFloat<?>> distinct = new ArrayList<>();
                distinct.add(centre);
                for (int i = 0; i < data.count; i++)
                {
                    if (!group.get(i))
                        distinct.add(vectors[i]);
                }
                try (Graph graph = new Graph(distinct.toArray(new VectorFloat<?>[0])))
                {
                    FixedBitSet others = new FixedBitSet(distinct.size());
                    others.set(1, distinct.size());
                    measure("1,000 copies with one node, rejected", graph, near, others);
                }
            }
        }
        report();
    }

    /**
     * Whether it matters when the copies are inserted, and whether an order of insertion that is not that of the ordinals
     * helps. Searches without a limit.
     */
    void placements() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        int[] inOrder = IntStream.range(0, data.count).toArray();
        int[] shuffled = new Random(3).ints(0, data.count).distinct().limit(data.count).toArray();
        for (Group kind : new Group[]{ Group.COPIES, Group.FIRST_COPIES, Group.CONSECUTIVE_COPIES })
        {
            for (int way = 0; way < (kind == Group.COPIES ? 1 : 2); way++)
            {
                print(" %s, inserted %s", kind.description, way == 0 ? "in order" : "in any order");
                for (int sample = 0; sample < SAMPLES; sample++)
                {
                    VectorFloat<?>[] vectors = untouched.clone();
                    VectorFloat<?>[] near = data.near(vectors[sample], some);
                    FixedBitSet group = group(vectors, sample, kind);
                    try (Graph graph = new Graph(vectors, way == 0 ? inOrder : shuffled, group))
                    {
                        FixedBitSet accepted = all(true);
                        for (int i = 0; i < data.count; i++)
                        {
                            if (group.get(i))
                                accepted.clear(i);
                        }
                        recalls(graph, "ordinary queries, all accepted", queries, all(true));
                        recalls(graph, "near the copies, all accepted", near, all(true));
                        recalls(graph, "near the copies, copies rejected", near, accepted);
                    }
                }
            }
        }
    }

    /** How many vectors at the beginning of a segment are enough to spoil its graph. */
    void firstVectors() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] untouched = data.base(data.count);
        for (Group kind : new Group[]{ Group.FIRST_COPIES, Group.FIRST_NEAR })
        {
            for (int size : new int[]{ 10, 33, 100, 300, 1000 })
            {
                if (kind == Group.FIRST_NEAR && size < 300)
                    continue;
                print(" the first %d vectors are %s", size, kind == Group.FIRST_COPIES ? "copies" : "near one another");
                VectorFloat<?>[] vectors = untouched.clone();
                FixedBitSet group = group(vectors, 0, kind, size);
                try (Graph graph = new Graph(vectors, IntStream.range(0, data.count).toArray(), group))
                {
                    recalls(graph, "ordinary queries, all accepted", queries, all(true));
                }
            }
        }
    }

    /** Whether it is enough that the first vector inserted, where every walk begins, is not a copy. */
    void entryNodes() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        int other = data.count / 2;
        int[] order = swapped(0, other);
        for (int size : new int[]{ 100, 1000 })
        {
            for (int sample = 0; sample < SAMPLES; sample++)
            {
                print(" the first %d vectors are copies, another one is inserted before them", size);
                VectorFloat<?>[] vectors = untouched.clone();
                VectorFloat<?>[] near = data.near(vectors[sample], some);
                FixedBitSet group = group(vectors, sample, Group.FIRST_COPIES, size);
                FixedBitSet accepted = all(true);
                for (int i = 0; i < size; i++)
                    accepted.clear(i);
                try (Graph graph = new Graph(vectors, order, group))
                {
                    recalls(graph, "ordinary queries, all accepted", queries, all(true));
                    recalls(graph, "near the copies, copies rejected", near, accepted);
                }
            }
        }
    }

    /**
     * The first vectors of a segment are copies: one node for each, one node for all, upper levels, another node to begin
     * at, and the same with vectors near one another.
     */
    void copiesFirst() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        int[] inOrder = IntStream.range(0, data.count).toArray();
        FixedBitSet none = new FixedBitSet(data.count);
        for (int levels = 0; levels < 3; levels++)
        {
            String name = "no copies, " + (levels == 0 ? "one level" : levels == 1 ? "upper levels" : "upper levels, refined");
            print(" %s", name);
            try (Graph graph = new Graph(untouched, inOrder, none, levels > 0, levels > 1))
            {
                for (int sample = 0; sample < SAMPLES; sample++)
                    measure(name + ", ordinary, all accepted", graph, ordinary(queries, sample), all(true), Rule.PROPOSED, BEAM,
                            GRAPH_ENTRY);
            }
        }
        for (int size : new int[]{ 100, 1000, 10_000 })
        {
            for (int sample = 0; sample < SAMPLES; sample++)
            {
                VectorFloat<?>[] vectors = untouched.clone();
                VectorFloat<?>[] near = data.near(vectors[sample], some);
                VectorFloat<?>[] ordinary = ordinary(queries, sample);
                FixedBitSet group = group(vectors, sample, Group.FIRST_COPIES, size);
                FixedBitSet rejected = all(true);
                rejected.clear(0, size);
                FixedBitSet one = all(true);
                one.clear(0, size);
                one.set(size / 2);
                int medoid = byDistance(vectors, mean(vectors))[0];
                int other = size + new Random(sample).nextInt(data.count - size);
                String copies = String.format("%,d copies first", size);
                print(" %s, sample %d, the medoid is %d", copies, sample, medoid);
                try (Graph graph = new Graph(vectors, inOrder, group))
                {
                    states(copies + ", a node for each", graph, ordinary, near, rejected, one, GRAPH_ENTRY);
                    states(copies + ", a node for each, from the medoid", graph, ordinary, near, rejected, one, medoid);
                    states(copies + ", a node for each, from any node", graph, ordinary, near, rejected, one, other);
                }
                int[] distinct = IntStream.range(0, data.count).filter(i -> i == 0 || i >= size).toArray();
                try (Graph graph = new Graph(vectors, distinct, group))
                {
                    // the node is accepted when one of its ids is
                    FixedBitSet accepted = all(true);
                    accepted.clear(1, size);
                    states(copies + ", one node", graph, ordinary, near, rejected, accepted, GRAPH_ENTRY);
                }
                try (Graph graph = new Graph(vectors, swapped(0, medoid), group))
                {
                    states(copies + ", a node for each, the medoid before", graph, ordinary, near, rejected, one, GRAPH_ENTRY);
                }
                for (boolean isRefined : new boolean[]{ false, true })
                {
                    try (Graph graph = new Graph(vectors, inOrder, group, true, isRefined))
                    {
                        states(copies + (isRefined ? ", upper levels, refined" : ", upper levels"), graph, ordinary, near, rejected,
                               one, GRAPH_ENTRY);
                    }
                }
                if (size == 100)
                    continue;
                vectors = untouched.clone();
                group = group(vectors, sample, Group.FIRST_NEAR, size);
                Rule[] rules = { Rule.EXPECTED, Rule.MAXIMUM, Rule.SCAN };
                for (boolean isHierarchical : new boolean[]{ false, true })
                {
                    String name = String.format("%,d near one another first%s", size, isHierarchical ? ", upper levels" : "");
                    try (Graph graph = new Graph(vectors, inOrder, group, isHierarchical, false))
                    {
                        measure(name + ", ordinary, all accepted", graph, ordinary, all(true), rules, BEAM, GRAPH_ENTRY);
                        measure(name + ", near, all accepted", graph, near, all(true), rules, BEAM, GRAPH_ENTRY);
                        measure(name + ", ordinary, rejected", graph, ordinary, rejected, rules, BEAM, GRAPH_ENTRY);
                        measure(name + ", near, rejected", graph, near, rejected, rules, BEAM, GRAPH_ENTRY);
                    }
                }
            }
            // what there is so far
            report();
        }
    }

    /** Vectors near one another, which are not copies: what their place, and the order of insertion, change. */
    void nearOneAnother() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        int[] inOrder = IntStream.range(0, data.count).toArray();
        int[] shuffled = new Random(3).ints(0, data.count).distinct().limit(data.count).toArray();
        Rule[] rules = { Rule.MAXIMUM, Rule.ONLY_SCAN };
        for (int size : new int[]{ 1000, 10_000 })
        {
            for (int sample = 0; sample < SAMPLES; sample++)
            {
                for (int way = 0; way < 3; way++)
                {
                    VectorFloat<?>[] vectors = untouched.clone();
                    VectorFloat<?>[] near = data.near(vectors[sample], some);
                    FixedBitSet group = group(vectors, sample, way == 0 ? Group.NEAR : Group.FIRST_NEAR, size);
                    FixedBitSet rejected = all(true);
                    for (int i = 0; i < data.count; i++)
                    {
                        if (group.get(i))
                            rejected.clear(i);
                    }
                    String name = String.format("%,d near one another, %s", size, way == 0 ? "spread" : way == 1 ? "first"
                                                                                  : "first, inserted in any order");
                    try (Graph graph = new Graph(vectors, way == 2 ? shuffled : inOrder, group))
                    {
                        measure(name + ", near, all accepted", graph, near, all(true), rules, BEAM, GRAPH_ENTRY);
                        measure(name + ", near, all accepted, beam 256", graph, near, all(true), rules, 4 * BEAM, GRAPH_ENTRY);
                        measure(name + ", near, rejected", graph, near, rejected, rules, BEAM, GRAPH_ENTRY);
                        measure(name + ", near, rejected, beam 256", graph, near, rejected, rules, 4 * BEAM, GRAPH_ENTRY);
                    }
                }
            }
        }
        report();
    }

    /**
     * The first vectors are all but equal, as when a model gives the same text not quite the same vector twice: their hashes
     * differ, their codes may not. One node for each, or one for each code; graphs built by codes, or by the vectors as the
     * recent ones are.
     */
    void almostEqual() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] some = Arrays.copyOf(queries, 200);
        VectorFloat<?>[] untouched = data.base(data.count);
        int[] inOrder = IntStream.range(0, data.count).toArray();
        for (float share : new float[]{ 0.05f, 0.01f, 0.001f })
        {
            for (int sample = 0; sample < SAMPLES; sample++)
            {
                VectorFloat<?>[] vectors = untouched.clone();
                VectorFloat<?>[] near = data.near(vectors[sample], some);
                VectorFloat<?>[] ordinary = ordinary(queries, sample);
                FixedBitSet group = group(vectors, sample, Group.FIRST_NEAR, 1000, share);
                for (int way = 0; way < 4; way++)
                {
                    boolean isByCode = way % 2 == 1;
                    boolean isExact = way >= 2;
                    String name = "1,000 almost equal first, share " + share + (isByCode ? ", a node for each code" : "")
                                  + (isExact ? ", built by vectors" : "");
                    try (Graph graph = new Graph(vectors, isByCode ? null : inOrder, group, false, false, isExact))
                    {
                        FixedBitSet rejected = graph.nodes.clone();
                        rejected.clear(0, 1000);
                        measure(name + ", ordinary, live", graph, ordinary, graph.nodes, Rule.PROPOSED, BEAM, GRAPH_ENTRY);
                        measure(name + ", ordinary, rejected", graph, ordinary, rejected, Rule.PROPOSED, BEAM, GRAPH_ENTRY);
                        measure(name + ", near, rejected", graph, near, rejected, Rule.PROPOSED, BEAM, GRAPH_ENTRY);
                    }
                }
            }
        }
        report();
    }

    /** @param one the copies are rejected but for one of them */
    private void states(String name, Graph graph, VectorFloat<?>[] ordinary, VectorFloat<?>[] near, FixedBitSet rejected,
                        FixedBitSet one, int entry) throws IOException
    {
        // one node for the copies: it is accepted when one of them is
        FixedBitSet live = graph.nodes.cardinality() < data.count ? one : all(true);
        for (boolean isNear : new boolean[]{ false, true })
        {
            VectorFloat<?>[] queries = isNear ? near : ordinary;
            String where = name + (isNear ? ", near" : ", ordinary");
            measure(where + ", live", graph, queries, live, Rule.PROPOSED, BEAM, entry);
            measure(where + ", rejected", graph, queries, rejected, Rule.PROPOSED, BEAM, entry);
            if (live != one)
                measure(where + ", one live", graph, queries, one, Rule.PROPOSED, BEAM, entry);
        }
    }

    private static VectorFloat<?>[] ordinary(VectorFloat<?>[] queries, int sample)
    {
        return Arrays.copyOfRange(queries, sample * 333, (sample + 1) * 333);
    }

    private int[] swapped(int one, int other)
    {
        int[] order = IntStream.range(0, data.count).toArray();
        order[one] = other;
        order[other] = one;
        return order;
    }

    private VectorFloat<?> mean(VectorFloat<?>[] vectors)
    {
        float[] mean = new float[data.dimension];
        for (VectorFloat<?> vector : vectors)
        {
            for (int d = 0; d < mean.length; d++)
                mean[d] += vector.get(d);
        }
        return VectorData.unit(mean);
    }

    /** The nearest 1,000 are rejected, and are not copies: how wide a beam must be, and what a scan costs. */
    void nearestRejected() throws Exception
    {
        VectorFloat<?>[] queries = data.queries();
        VectorFloat<?>[] untouched = data.base(data.count);
        try (Graph graph = new Graph(untouched))
        {
            for (int beam : new int[]{ 64, 128, 256, 512 })
            {
                for (int sample = 0; sample < SAMPLES; sample++)
                {
                    VectorFloat<?> centre = untouched[sample];
                    int[] nearest = byDistance(untouched, centre);
                    FixedBitSet accepted = all(true);
                    for (int i = 0; i < 1000; i++)
                        accepted.clear(nearest[i]);
                    Rule[] rules = { Rule.MAXIMUM, Rule.SCAN, Rule.ONLY_SCAN };
                    measure("the nearest 1,000 rejected, beam " + beam, graph, data.near(centre, Arrays.copyOf(queries, 200)),
                            accepted, rules, beam, GRAPH_ENTRY);
                    measure("ordinary queries, beam " + beam, graph, ordinary(queries, sample), all(true), rules, beam,
                            GRAPH_ENTRY);
                }
            }
        }
        report();
    }

    /** What it costs to find that a vector is a copy: by its hash as it arrives, by its code when a segment is built. */
    void findCopies() throws Exception
    {
        int rounds = 5;
        VectorFloat<?>[] vectors = data.base(data.count);
        float[][] values = new float[data.count][data.dimension];
        for (int i = 0; i < data.count; i++)
        {
            for (int d = 0; d < data.dimension; d++)
                values[i][d] = vectors[i].get(d);
        }
        long[] hashes = new long[data.count];
        for (int round = 0; round < rounds; round++)
        {
            long start = System.nanoTime();
            for (int i = 0; i < data.count; i++)
                hashes[i] = Encodings.vectorHash(values[i]);
            long hashed = System.nanoTime();
            ConcurrentHashMap<Long, Integer> nodes = new ConcurrentHashMap<>();
            int copies = 0;
            for (int i = 0; i < data.count; i++)
                copies += nodes.putIfAbsent(hashes[i], i) != null ? 1 : 0;
            long added = System.nanoTime();
            int equal = 0;
            for (int i = 0; i < data.count; i++)
            {
                int j = (int) (i * 7919L % data.count);
                // an array of its own, as that of the vector that arrives
                equal += Arrays.equals(values[nodes.get(hashes[j])], values[j].clone()) ? 1 : 0;
            }
            long found = System.nanoTime();
            print(" round %d: hash of a vector %.0f ns; a new one in the map %.0f ns (%d were there); a copy found, copied and"
                  + " compared %.0f ns (%d equal)", round, (hashed - start) / (double) data.count,
                  (added - hashed) / (double) data.count, copies, (found - added) / (double) data.count, equal);
        }
        for (Group kind : new Group[]{ null, Group.COPIES, Group.NEAR })
        {
            VectorFloat<?>[] some = vectors.clone();
            if (kind != null)
                group(some, 0, kind);
            ProductQuantization pq = data.trainPq(some, data.dimension / 4);
            PQVectors encoded = pq.encodeAll(VectorData.values(some), data.pool);
            try (FileChannel file = data.create("codes-copies"))
            {
                CodeFiles.write(encoded, file);
                MappedCodes codes = CodeFiles.cosine(pq, data.directory.resolve("codes-copies"));
                for (int round = 0; round < rounds; round++)
                {
                    long start = System.nanoTime();
                    Map<Long, Integer> first = new HashMap<>();
                    int sameCode = 0;
                    int sameVector = 0;
                    for (int i = 0; i < data.count; i++)
                    {
                        Integer node = first.putIfAbsent(CodeFiles.hash(codes, i), i);
                        if (node == null)
                            continue;
                        sameCode++;
                        sameVector += some[node].equals(some[i]) ? 1 : 0;
                    }
                    print(" %s: %d have the code of an earlier one, %d are equal to it; %.0f ns a vector",
                          kind == null ? "no copies" : kind.description, sameCode, sameVector,
                          (System.nanoTime() - start) / (double) data.count);
                }
            }
        }
    }

    /**
     * What the lists of ids cost when only the vectors with copies have one, and every id keeps its ordinal and its bit: to
     * tell whether a node stays live when one of its ids dies, and to bring the matches of a filter to their nodes.
     */
    void listsOfIds()
    {
        int rounds = 7;
        Random random = new Random(9);
        for (int size : new int[]{ 10, 1000, 100_000 })
        {
            int segment = Math.max(data.count, 2 * size);
            int[] ids = random.ints(0, segment).distinct().limit(size).sorted().toArray();
            // the worst case: only the last one is live
            Bits live = LiveVersion.empty(segment).with(new long[0], new long[]{ LiveVersion.position(0, ids[size - 1]) }).bits(0);
            int asked = 20_000_000 / size;
            for (int round = 0; round < rounds; round++)
            {
                long start = System.nanoTime();
                int found = 0;
                for (int i = 0; i < asked; i++)
                {
                    int id = 0;
                    while (id < size && !live.get(ids[id]))
                        id++;
                    found += id < size ? 1 : 0;
                }
                if (round == rounds - 1)
                    print(" a node of %d ids, the last one live: %.0f ns to tell (%d)", size,
                          (System.nanoTime() - start) / (double) asked, found);
            }
        }
        // a hundredth and a tenth of the ordinals are copies
        for (int percent : new int[]{ 1, 10 })
        {
            int[] copies = random.ints(0, data.count).distinct().limit(data.count / 100 * percent).sorted().toArray();
            for (int round = 0; round < rounds; round++)
            {
                long start = System.nanoTime();
                FixedBitSet nodes = new FixedBitSet(data.count);
                for (int i = 0; i < data.count; i++)
                {
                    int copy = Arrays.binarySearch(copies, i);
                    // the first ordinal stands for that of the first id of the list
                    nodes.set(copy < 0 ? i : copies[0]);
                }
                if (round == rounds - 1)
                    print(" %d%% copies: %.0f ns to find the node of a match, %d nodes", percent,
                          (System.nanoTime() - start) / (double) data.count, nodes.cardinality());
            }
        }
    }

    private void recalls(Graph graph, String name, VectorFloat<?>[] queries, FixedBitSet accepted) throws IOException
    {
        float[] kth = VectorData.kthSimilarities(graph.vectors, queries, K, accepted, data.pool);
        for (Rule rule : new Rule[]{ Rule.MAXIMUM, Rule.MAXIMUM_FEW_COPIES })
        {
            try (Searches searches = new Searches(graph, graph.file, rule, BEAM, GRAPH_ENTRY))
            {
                int found = 0;
                long expanded = 0;
                for (int q = 0; q < queries.length; q++)
                {
                    found += searches.search(queries[q], kth[q], accepted, data.count);
                    expanded += searches.expanded;
                }
                print("    %-34s %-24s recall@10 %.3f, %d expanded", name, rule.description, found / (double) (K * queries.length),
                      expanded / queries.length);
            }
        }
    }

    private void report()
    {
        for (Map.Entry<String, Map<Rule, Total>> each : cases.entrySet())
        {
            print(" %s", each.getKey());
            for (Map.Entry<Rule, Total> rule : each.getValue().entrySet())
            {
                Total total = rule.getValue();
                print("  %-36s recall@10 %.3f (worst %.3f), %6.0f expanded, %3.0f%% stopped, %3.0f%% scanned, %7.0f us,"
                      + " %8.0f us with reads from the disk", rule.getKey().description, total.recall, total.worstRecall,
                      total.expanded, total.stopped * 100, total.scanned * 100, total.micros, total.diskMicros);
            }
        }
    }

    private FixedBitSet all(boolean value)
    {
        FixedBitSet bits = new FixedBitSet(data.count);
        if (value)
            bits.set(0, data.count);
        return bits;
    }

    private static int[] byDistance(VectorFloat<?>[] vectors, VectorFloat<?> centre)
    {
        float[] similarities = new float[vectors.length];
        Integer[] order = new Integer[vectors.length];
        for (int i = 0; i < vectors.length; i++)
        {
            order[i] = i;
            similarities[i] = COSINE.compare(centre, vectors[i]);
        }
        Arrays.sort(order, (a, b) -> Float.compare(similarities[b], similarities[a]));
        return Arrays.stream(order).mapToInt(i -> i).toArray();
    }

    /**
     * Replaces 1,000 vectors by copies of one, or by vectors near it, as those of texts of which a few words differ.
     */
    private FixedBitSet group(VectorFloat<?>[] vectors, int centre, Group kind)
    {
        return group(vectors, centre, kind, 1000);
    }

    private FixedBitSet group(VectorFloat<?>[] vectors, int centre, Group kind, int count)
    {
        return group(vectors, centre, kind, count, 0.15f);
    }

    /**
     * @param share of another vector in each of those near one another
     */
    private FixedBitSet group(VectorFloat<?>[] vectors, int centre, Group kind, int count, float share)
    {
        boolean copies = kind != Group.NEAR && kind != Group.FIRST_NEAR;
        Random random = new Random(41 + centre);
        FixedBitSet group = new FixedBitSet(data.count);
        VectorFloat<?> same = vectors[centre];
        int first = kind == Group.CONSECUTIVE_COPIES ? data.count / 2 : 0;
        boolean isSpread = kind == Group.COPIES || kind == Group.NEAR;
        if (!isSpread)
            centre = first;
        group.set(centre);
        vectors[centre] = same;
        double similarity = 0;
        for (int size = 1; size < count; )
        {
            int i = isSpread ? SAMPLES + random.nextInt(data.count - SAMPLES) : first + size;
            if (group.getAndSet(i))
                continue;
            size++;
            if (copies)
            {
                vectors[i] = same;
                continue;
            }
            VectorFloat<?> other = vectors[random.nextInt(data.count)];
            float[] values = new float[data.dimension];
            for (int d = 0; d < data.dimension; d++)
                values[d] = (1 - share) * same.get(d) + share * other.get(d);
            vectors[i] = VectorData.unit(values);
            similarity += 2 * COSINE.compare(same, vectors[i]) - 1;
        }
        if (!copies)
            print(" group %d: mean cosine to its centre %.6f", centre, similarity / (count - 1));
        return group;
    }

    private void measure(String name, Graph graph, VectorFloat<?>[] queries, FixedBitSet accepted) throws IOException
    {
        measure(name, graph, queries, accepted, Rule.WALKS, BEAM, GRAPH_ENTRY);
    }

    /**
     * @param entry the node where the walks begin, or {@link #GRAPH_ENTRY}
     */
    private void measure(String name, Graph graph, VectorFloat<?>[] queries, FixedBitSet accepted, Rule[] rules, int beam,
                         int entry) throws IOException
    {
        float[] kth = VectorData.kthSimilarities(graph.vectors, queries, K, accepted, data.pool);
        int matches = accepted.cardinality();
        for (Rule rule : rules)
        {
            int found = 0;
            long expanded = 0;
            int stopped = 0;
            int scanned = 0;
            double[] micros = new double[4];
            try (Searches searches = new Searches(graph, graph.file, rule, beam, entry))
            {
                // the first one warms up
                for (int round = 0; round < micros.length; round++)
                {
                    found = stopped = scanned = 0;
                    expanded = 0;
                    long start = System.nanoTime();
                    for (int q = 0; q < queries.length; q++)
                    {
                        found += searches.search(queries[q], kth[q], accepted, matches);
                        expanded += searches.expanded;
                        stopped += searches.isStopped ? 1 : 0;
                        scanned += searches.isScanned ? 1 : 0;
                    }
                    micros[round] = (System.nanoTime() - start) / 1e3 / queries.length;
                }
            }
            double diskMicros;
            try (Searches searches = new Searches(graph, graph.uncached, rule, beam, entry))
            {
                long start = System.nanoTime();
                for (int q = 0; q < DISK_QUERIES; q++)
                    searches.search(queries[q], kth[q], accepted, matches);
                diskMicros = (System.nanoTime() - start) / 1e3 / DISK_QUERIES;
            }
            Arrays.sort(micros, 1, micros.length);
            double n = queries.length;
            cases.computeIfAbsent(name, key -> new LinkedHashMap<>())
                 .computeIfAbsent(rule, key -> new Total())
                 .add(found / (K * n), expanded / n, stopped / n, scanned / n, micros[2], diskMicros);
        }
    }

    /** A segment with its codes. */
    private final class Graph implements AutoCloseable
    {
        final VectorFloat<?>[] vectors;
        /** The ordinals that have a node. */
        final FixedBitSet nodes;
        final MappedCodes codes;
        final GraphFile file;
        final GraphFile uncached;
        private final FileChannel codesFile;

        Graph(VectorFloat<?>[] vectors) throws Exception
        {
            this(vectors, IntStream.range(0, vectors.length).toArray(), new FixedBitSet(vectors.length));
        }

        /**
         * @param group the copies, of which the edges are counted
         */
        Graph(VectorFloat<?>[] vectors, int[] order, FixedBitSet group) throws Exception
        {
            this(vectors, order, group, false, false);
        }

        Graph(VectorFloat<?>[] vectors, int[] order, FixedBitSet group, boolean isHierarchical, boolean isRefined)
        throws Exception
        {
            this(vectors, order, group, isHierarchical, isRefined, false);
        }

        /**
         * @param inserted the ordinals that get a node, in the order of insertion; null for the first one of each code
         * @param isExact whether the graph is built by the scores of the vectors, and not of their codes
         */
        Graph(VectorFloat<?>[] vectors, int[] inserted, FixedBitSet group, boolean isHierarchical, boolean isRefined,
              boolean isExact)
        throws Exception
        {
            this.vectors = vectors;
            ProductQuantization pq = data.trainPq(vectors, data.dimension / 4);
            PQVectors encoded = pq.encodeAll(VectorData.values(vectors), data.pool);
            codesFile = data.create("codes-limits");
            CodeFiles.write(encoded, codesFile);
            codes = CodeFiles.cosine(pq, data.directory.resolve("codes-limits"));
            Set<Long> seen = new HashSet<>();
            int[] order = inserted != null ? inserted
                                           : IntStream.range(0, vectors.length).filter(i -> seen.add(CodeFiles.hash(codes, i))).toArray();
            nodes = new FixedBitSet(vectors.length);
            for (int ordinal : order)
                nodes.set(ordinal);
            BuildScoreProvider scores = isExact
                                        ? BuildScoreProvider.randomAccessScoreProvider(VectorData.values(vectors), COSINE)
                                        : BuildScoreProvider.pqBuildScoreProvider(COSINE, encoded);
            ImmutableGraphIndex graph = VectorMeasurements.timed("graph", order.length, () ->
                VectorData.build(scores, VectorData.values(vectors), data.pool, order, isHierarchical, isRefined));
            VectorMeasurements.reachable(graph, group);
            Path path = data.directory.resolve("graph-limits");
            Files.deleteIfExists(path);
            GraphFile.write(path, graph, VectorData.values(vectors));
            try (FileChannel written = FileChannel.open(path, StandardOpenOption.WRITE))
            {
                // a read without the page cache would write the pages first
                written.force(true);
            }
            file = new GraphFile(path);
            uncached = new GraphFile(path, true);
            print("  %d nodes, %d levels, file %.1f MB, of which records %.1f MB; open on heap %d bytes; being built %.1f MB",
                  order.length, graph.getMaxLevel() + 1, Files.size(path) / 1e6,
                  (file.layout.start(vectors.length) - file.layout.start(0)) / 1e6, file.graph.ramBytesUsed(),
                  graph.ramBytesUsed() / 1e6);
        }

        @Override
        public void close() throws IOException
        {
            file.close();
            uncached.close();
            codesFile.close();
        }
    }

    /** The searches of a graph with one rule. */
    private static final class Searches implements AutoCloseable
    {
        private final Graph graph;
        private final Rule rule;
        private final int beam;
        private final GraphFile.Searcher searcher;
        private final FullVectors full;
        private final int[] batch = new int[VectorData.DEGREE];
        private final float[] scores = new float[VectorData.DEGREE];

        int expanded;
        boolean isStopped;
        boolean isScanned;

        Searches(Graph graph, GraphFile file, Rule rule, int beam, int entry) throws IOException
        {
            this.graph = graph;
            this.rule = rule;
            this.beam = beam;
            searcher = file.new Searcher(beam);
            if (entry != GRAPH_ENTRY)
                searcher.view.enterAt(entry);
            full = graph.file.fullVectors();
            if (rule.fewCopies)
                searcher.view.limitCopies(node -> CodeFiles.hash(graph.codes, node), MAX_COPIES);
        }

        /** @return how many of the nearest are found */
        int search(VectorFloat<?> query, float kth, Bits accepted, int matches) throws IOException
        {
            ScoreFunction codes = graph.codes.scoreFunction(query);
            int size = graph.vectors.length;
            SearchResult.NodeScore[] nodes = {};
            isScanned = rule == Rule.ONLY_SCAN;
            if (!isScanned)
            {
                int limit = rule.limit(beam, matches, size);
                nodes = searcher.search(query, codes, beam, accepted, limit, System.nanoTime() + NEVER).getNodes();
                expanded = searcher.view.expanded();
                isStopped = searcher.view.isStopped();
                isScanned = rule.scans(isStopped, nodes.length, beam);
            }
            int found = 0;
            if (isScanned)
            {
                NodeQueue best = scan(codes, accepted, size);
                while (best.size() > 0)
                    found += isNear(query, best.pop(), kth);
            }
            else
            {
                for (SearchResult.NodeScore node : nodes)
                    found += isNear(query, node.node, kth);
            }
            return Math.min(K, found);
        }

        private int isNear(VectorFloat<?> query, int node, float kth) throws IOException
        {
            return COSINE.compare(query, full.read(node)) >= kth ? 1 : 0;
        }

        private NodeQueue scan(ScoreFunction codes, Bits accepted, int size)
        {
            NodeQueue best = new NodeQueue(new BoundedLongHeap(beam), NodeQueue.Order.MIN_HEAP);
            int count = 0;
            for (int node = 0; node < size; node++)
            {
                if (accepted.get(node))
                    batch[count++] = node;
                if (count == batch.length || node == size - 1)
                {
                    codes.similarityTo(batch, count, scores);
                    for (int i = 0; i < count; i++)
                        best.push(batch[i], scores[i]);
                    count = 0;
                }
            }
            return best;
        }

        @Override
        public void close() throws IOException
        {
            searcher.close();
        }
    }
}
