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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.ForkJoinPool;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.vector.StoreTester.Source;
import org.apache.cassandra.index.json.vector.VectorFileHeader.Kind;

import static org.apache.cassandra.index.json.vector.StoreTester.NVQ_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.SMALL_DIMENSION;
import static org.apache.cassandra.index.json.vector.StoreTester.assertHolds;
import static org.apache.cassandra.index.json.vector.StoreTester.graph;
import static org.apache.cassandra.index.json.vector.StoreTester.options;
import static org.apache.cassandra.index.json.vector.StoreTester.quantization;
import static org.apache.cassandra.index.json.vector.StoreTester.source;
import static org.apache.cassandra.index.json.vector.VectorData.COSINE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Stored vectors that go from one file of a store to the next: their bytes stay what they were at the first.
 */
public class VectorCopiesTest
{
    private static final int VECTORS = 300;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final ForkJoinPool pool = new ForkJoinPool(1);
    private final RecentSpace space = new RecentSpace(1 << 30);
    private VectorStoreFiles store;

    @Before
    public void startEmpty() throws IOException
    {
        create(NVQ_DIMENSION);
    }

    private void create(int dimension) throws IOException
    {
        store = VectorStoreFiles.create(folder.newFolder().toPath(), options(dimension), 1);
    }

    @After
    public void close()
    {
        store.close();
        pool.shutdown();
        assertThat(store.nativeBytes()).isZero();
        assertThat(space.used()).isZero();
    }

    private Path file(Kind kind, long number)
    {
        return store.directory().resolve(kind.name().toLowerCase() + '-' + number);
    }

    private VectorLog log(VectorLog.Kind kind) throws IOException
    {
        VectorLog log = store.newLog(kind);
        store.change().add(log).commit();
        return log;
    }

    private RecentGraph recent(VectorLog log, int dimension)
    {
        return new RecentGraph(log, dimension, COSINE, space, pool);
    }

    private static void assertSameVectors(VectorSegment segment, VectorSegment first) throws IOException
    {
        StoredVectorReader actual = segment.newVectorReader();
        StoredVectorReader expected = first.newVectorReader();
        assertThat(segment.size()).isEqualTo(first.size());
        for (int i = 0; i < first.size(); i++)
        {
            assertThat(actual.read(i)).isEqualTo(expected.read(i));
            assertThat(segment.ids().checksum(i)).isEqualTo(first.ids().checksum(i));
        }
    }

    @Test
    public void testSegmentsMadeOneFromTheOther() throws IOException
    {
        for (int dimension : new int[]{ SMALL_DIMENSION, NVQ_DIMENSION })
        {
            store.close();
            create(dimension);
            Source source = source(VECTORS, dimension, 1);
            VectorSegment first = StoreTester.write(store, source);
            VectorSegment last = first;
            for (int i = 0; i < 4; i++)
            {
                VectorSegment next = store.newSegment(last.newSource(), last.graph()).write();
                assertHolds(next, source);
                assertSameVectors(next, first);
                assertThat(next.areUnitLength()).isTrue();
                // the whole file is the same, but for its header
                byte[] content = Files.readAllBytes(file(Kind.GRAPH, next.number()));
                byte[] before = Files.readAllBytes(file(Kind.GRAPH, last.number()));
                assertThat(Arrays.copyOfRange(content, VectorFileHeader.BYTES, content.length))
                .isEqualTo(Arrays.copyOfRange(before, VectorFileHeader.BYTES, before.length));
                if (last != first)
                    last.release();
                last = next;
            }
            last.release();
            first.release();
        }
    }

    /** From a segment to a recent log, as a vector that is live again, and through its graph to the next segment. */
    @Test
    public void testThroughARecentLog() throws IOException
    {
        for (int dimension : new int[]{ SMALL_DIMENSION, NVQ_DIMENSION })
        {
            store.close();
            create(dimension);
            Source source = source(60, dimension, 1);
            source.vectors[7].set(0, 9);
            VectorSegment first = StoreTester.write(store, source);
            StoredVectorReader vectors = first.newVectorReader();
            VectorLog log = log(VectorLog.Kind.RECENT);
            RecentGraph graph = recent(log, dimension);
            for (int i = 0; i < 60; i++)
            {
                boolean isUnitLength = i != 7;
                // every third one is a new vector, and comes in full
                boolean isStored = i % 3 != 0;
                long record = isStored ? log.append(source.ids[i], source.tokens[i], source.keys[i], vectors.read(i), isUnitLength)
                                       : log.append(source.ids[i], source.tokens[i], source.keys[i], source.vectors[i]);
                graph.add(source.ids[i], source.tokens[i], source.keys[i], isStored, isUnitLength, record);
                assertThat(log.read(record).isUnitLength).isEqualTo(isUnitLength);
                assertThat(log.read(record).stored != null).isEqualTo(isStored);
            }
            // some are needed by a search before they are inserted
            for (int i = 0; i < 10; i++)
                assertThat(graph.stored(i)).isEqualTo(source.stored(i));
            long queued = store.nativeBytes();
            assertThat(queued).isPositive();
            for (int position = graph.takeQueued(); position >= 0; position = graph.takeQueued())
                graph.insert(position);
            assertThat(store.nativeBytes()).isEqualTo(queued);
            StoredVectors encoding = new StoredVectors(dimension);
            for (int i = 0; i < 60; i++)
            {
                assertThat(graph.stored(i)).isEqualTo(source.stored(i));
                assertThat(graph.vector(i)).isEqualTo(i % 3 == 0 ? source.vectors[i] : encoding.decode(source.stored(i)));
            }

            BitSet without = new BitSet();
            FrozenVectors frozen = new FrozenVectors(graph, without, () -> false);
            assertThat(frozen.areUnitLength()).isFalse();
            VectorSegment second = store.newSegment(frozen, graph.finished(without)).nodes(frozen).write();
            assertHolds(second, source);
            assertSameVectors(second, first);
            assertThat(second.areUnitLength()).isFalse();
            // the one that is not of unit length stays out
            without.set(7);
            FrozenVectors others = new FrozenVectors(graph, without, () -> false);
            VectorSegment third = store.newSegment(others, graph.finished(without)).nodes(others).write();
            assertThat(third.areUnitLength()).isTrue();
            third.release();
            second.release();
            first.release();
            graph.release();
            assertThat(store.nativeBytes()).isZero();
        }
    }

    /** A bulk log has stored vectors only, and a replay gives them back. */
    @Test
    public void testThroughABulkLog() throws IOException
    {
        Source source = source(40, NVQ_DIMENSION, 1);
        source.vectors[3].set(0, 9);
        VectorLog log = log(VectorLog.Kind.BULK);
        assertThatThrownBy(() -> log.append(1, 1, source.keys[0], source.vectors[0])).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> log.append(1, 1, source.keys[0], ByteBuffer.allocate(NVQ_DIMENSION * 4), true))
        .isInstanceOf(IllegalArgumentException.class);
        StoreTester.append(log, source);
        List<VectorLog.Record> records = new ArrayList<>();
        log.scan(log.length(), (record, position) -> records.add(record));
        assertThat(records).hasSize(40);
        for (int i = 0; i < 40; i++)
        {
            assertThat(records.get(i).vector).isNull();
            StoreTester.assertIs(records.get(i), source, i);
        }
        // without the full vector of any
        assertThat(log.length()).isLessThan(VectorFileHeader.BYTES + 40L * (NVQ_DIMENSION * 4 + VectorLog.HEAD_BYTES));
    }

    /** The codes that a compaction made, and those made again of its output. */
    @Test
    public void testCodesMadeAgain() throws IOException
    {
        Source source = source(VECTORS, NVQ_DIMENSION, 1);
        VectorSegment input = StoreTester.write(store, source);
        Codebook codebook = store.newCodebook(quantization(source, false), 1, VECTORS);
        PQVectors codes = codebook.encodeAll(input.newSource());
        VectorSegment output = store.newSegment(input.newSource(), input.graph()).codes(codebook, codes::get).write();
        store.change().add(codebook).add(output).commit();
        byte[] first = Files.readAllBytes(file(Kind.CODES, output.number()));
        byte[] graph = Files.readAllBytes(file(Kind.GRAPH, output.number()));
        VectorSegment again = store.newCodes(output, codebook);
        byte[] second = Files.readAllBytes(file(Kind.CODES, again.entry.codesNumber));
        assertThat(again.entry.codesNumber).isNotEqualTo(output.entry.codesNumber);
        assertThat(Arrays.copyOfRange(second, VectorFileHeader.BYTES, second.length))
        .isEqualTo(Arrays.copyOfRange(first, VectorFileHeader.BYTES, first.length));
        store.change().remove(output.number()).add(again).commit();
        assertThat(Files.readAllBytes(file(Kind.GRAPH, output.number()))).isEqualTo(graph);
        input.release();
    }

    /** The same vector in a queue, a graph, a log, and two segments, one of which has no node for it. */
    @Test
    public void testEqualVectorsHaveEqualSimilarities() throws IOException
    {
        for (int dimension : new int[]{ SMALL_DIMENSION, NVQ_DIMENSION })
        {
            store.close();
            create(dimension);
            Source source = source(VECTORS, dimension, 1);
            StoreTester.makeCopies(source, 2);
            VectorFloat<?> query = source.vectors[9];
            StoredSimilarity similarity = new StoredSimilarity(query, COSINE);
            float expected = similarity.similarityTo(source.stored(0));

            VectorLog log = log(VectorLog.Kind.RECENT);
            RecentGraph graph = recent(log, dimension);
            long record = log.append(1, 1, source.keys[0], source.vectors[0]);
            graph.add(1, 1, source.keys[0], false, true, record);
            long second = log.append(2, 1, source.keys[0], source.stored(0), true);
            graph.add(2, 1, source.keys[0], true, true, second);
            assertThat(similarity.similarityTo(graph.stored(0))).isEqualTo(expected);
            graph.insert(graph.takeQueued());
            assertThat(similarity.similarityTo(graph.stored(0))).isEqualTo(expected);
            assertThat(similarity.similarityTo(graph.stored(1))).isEqualTo(expected);
            assertThat(similarity.similarityTo(log.newReader().stored(second))).isEqualTo(expected);
            graph.release();

            SharedNodeLists lists = new SharedNodeLists();
            lists.startList(1);
            lists.add(0, true);
            lists.add(1, false);
            int[] nodes = new int[VECTORS - 1];
            Arrays.setAll(nodes, i -> i + 1);
            Codebook codebook = store.newCodebook(quantization(source, false), 1, VECTORS);
            PQVectors codes = codebook.encodeAll(source);
            for (SegmentWriter writer : List.of(store.newSegment(source, graph(source)),
                                                store.newSegment(source, graph(source, COSINE, nodes)).sharedNodes(lists),
                                                store.newSegment(source, graph(source, COSINE, nodes)).sharedNodes(lists)
                                                     .codesInRecords(codebook, codes::get)))
            {
                VectorSegment segment = writer.write();
                StoredVectorReader vectors = segment.newVectorReader();
                try (RecordReader reader = segment.newRecordReader(3))
                {
                    for (int ordinal = 0; ordinal < 2; ordinal++)
                    {
                        assertThat(similarity.similarityTo(vectors.read(ordinal))).isEqualTo(expected);
                        assertThat(similarity.similarityTo(reader.storedVector(ordinal))).isEqualTo(expected);
                    }
                    assertThat(store.nativeBytes()).isPositive();
                }
                assertThat(store.nativeBytes()).isZero();
                segment.release();
            }
            codebook.release();
        }
    }

    /** One byte for each dimension, and no full vector anywhere. */
    @Test
    public void testBytesOnDisk() throws IOException
    {
        int dimension = 1536;
        int count = 40;
        store.close();
        create(dimension);
        Source source = source(count, dimension, 1);
        VectorSegment segment = StoreTester.write(store, source);
        // two records in a page, and the header of the features twice
        long records = count / 2 * 4096;
        assertThat(Files.size(file(Kind.GRAPH, segment.number()))).isBetween(records, records + 5 * 4096);
        for (Path ids : List.of(file(Kind.IDS, segment.number()), store.directory().resolve("ids-" + segment.number() + ".copy")))
            assertThat(Files.size(ids)).isEqualTo(VectorFileHeader.BYTES + 12 * count);
        assertThat(Files.size(file(Kind.TOKENS, segment.number()))).isEqualTo(VectorFileHeader.BYTES + 8 * count);
        long all = 0;
        for (Path path : segment.paths())
            all += Files.size(path);
        assertThat(all / count).isLessThan(dimension * 2);
        segment.release();
    }
}
