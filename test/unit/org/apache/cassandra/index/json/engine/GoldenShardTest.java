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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.document.GoldenDocumentsTest;
import org.apache.cassandra.index.json.shard.GoldenCommit;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.utils.Hex;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.CheckIndex;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The golden shard of format 1.0: a shard committed by this engine, kept in {@code test/data/json-index/shard-1.0}
 * with its dump in {@code shard-1.0.txt} beside it. It holds the documents of {@code documents-1.0.txt}, each under a
 * key of its own, documents for the structures of Lucene that take several blocks, keys replaced and removed in the
 * same batch, and a commit with every entry of the commit data of a shard that names a vector index. All of it comes
 * from that file and from constants of the tests, never from the document builder, so that a later change of the
 * builder or of the list of golden documents does not change what the shard is expected to hold.
 * <p>
 * Three checks:
 * <ul>
 * <li>the stored shard is its stored dump: this one holds for as long as format 1.0 is supported;</li>
 * <li>the engine opens the stored shard, which passes {@link CheckIndex}, finds every key, and no other, with the
 * values that can be read, and answers the queries of every value of every field that can be queried, exact and open
 * ranges, with the documents and the counts that the documents give; the open ranges of the sort keys check their
 * order;</li>
 * <li>a shard that this build writes from the same batch has the same dump. The first two read only the stored
 * shard, so a change of the writer is caught by this one alone. A writer that writes under the label 1.0 must still be
 * read by a release of format 1.0, since going back to it with the index keeps the format: this check is adapted only
 * to a change whose shard passes the first two checks when they read it in place of the stored one; any other change
 * is a new format, with a shard of its own.</li>
 * </ul>
 * What the dump pins:
 * <ul>
 * <li>the commit ({@code segments_N}): the codec and version of its header, its user data, the Lucene major version
 * of the commit and the one that created the index, and per segment the codec, the documents, the deletes and the
 * generations of updates;</li>
 * <li>the files of the segments: their extensions and per-field format suffixes, and the codec name, version and
 * suffix of the header of each one;</li>
 * <li>the bytes of each of these files without its footer, by SHA-256, with the id of the segment cleared, but those
 * of the segment info ({@code .si});</li>
 * <li>the segment info: the codec, the Lucene major version, the attributes and the index sort;</li>
 * <li>the field infos: number, index options, doc values type, norms, points, vectors, attributes such as the names
 * of the per-field formats, and the soft-deletes field;</li>
 * <li>the content of each document: terms with their frequencies and positions, doc values, points and norms, and
 * whether it is live.</li>
 * </ul>
 * What may differ between two writes and is left out: the segment and commit ids, which are random and are in every
 * header, in the headers that some files copy, and so in the footer checksums (which {@link CheckIndex} verifies); the
 * diagnostics of a segment (time, operating system, Java version) and the minor and bugfix Lucene versions; the names
 * of segments, replaced by their order, and the generation of the commit. Merge timing is excluded by writing one
 * batch and refusing every merge: the shard is one segment.
 * <p>
 * The bits per key and the number of hashes of the bloom filter of the keys are not part of the format: the file
 * holds them, and a reader takes them from it. The digest of the {@code .pkb} file pins what this build writes, not the
 * format, and a change of them changes the third check only.
 * <p>
 * Until the format is frozen the golden shard can be written again: each run of the third check leaves the shard that
 * this build writes and its dump in {@code build/test/json-index}, to replace the directory {@code shard-1.0} and
 * the lines of {@code shard-1.0.txt} that are not comments, in {@code test/data/json-index}. After the freeze they
 * never change: a later format gets a shard, a dump and a test of its own.
 */
public class GoldenShardTest
{
    private static final String FORMAT = "1.0";
    private static final Path DATA = Paths.get("test/data/json-index");
    private static final Path BUILD = Paths.get("build/test/json-index");
    private static final Path GOLDEN = DATA.resolve("shard-" + FORMAT);
    private static final Path GOLDEN_DUMP = DATA.resolve("shard-" + FORMAT + ".txt");
    private static final Path WRITTEN = BUILD.resolve("shard-" + FORMAT);
    private static final Path WRITTEN_DUMP = BUILD.resolve("shard-" + FORMAT + ".txt");

    /**
     * Written through the engine, not through the shard of the index, which names no vector index in this release:
     * the commit of a release that maintains one is part of the format all the same.
     */
    private static final CommitData COMMIT = GoldenCommit.DATA.toCommitData(Murmur3Partitioner.instance,
                                                                            Set.of(GoldenDocumentsTest.VECTOR));

    /** Each is written with the values of {@link #EARLIER}, then replaced: one key with a whole term, one hashed. */
    private static final List<String> REPLACED = List.of("dedicated paths", "key of 1,025 bytes");
    private static final String EARLIER = "late, to recheck";

    /**
     * Documents beyond those of the file, for terms of more than 128 documents and sorted doc values of more than one
     * block. Those of positions {@link #REMOVED_EVERY} apart are written and then removed, those of positions
     * {@link #REWRITTEN_EVERY} apart written twice, so that deleted documents are spread over the segment. Numeric doc
     * values stay in one block: Lucene splits them only beyond 16,384 values, too many for this shard.
     */
    private static final int FILLERS = 220;
    private static final int REMOVED_EVERY = 20;
    private static final int REWRITTEN_EVERY = 50;
    /** The numbers of one document in each of three fields of points: more than the 512 points of a leaf. */
    private static final int MANY_NUMBERS = 600;
    /** The tokens of one text: one of them more than 128 times. */
    private static final int TOKENS = 200;

    /**
     * The kinds of queries that the engine does not translate yet, among them the ranges of terms that check the order
     * of the sort keys. The test runs every kind for every value, and fails when this list does not name exactly the
     * kinds that the engine refuses, or when it accepts a kind for some values and refuses it for others. A change that
     * translates a kind removes it from the list, and nothing else: its expectations come from the committed files.
     */
    private static final Set<String> NOT_SUPPORTED_YET = Set.of("DoubleRange DOUBLE",
                                                                "Doubles DOUBLE",
                                                                "LongRange INT",
                                                                "LongRange LONG",
                                                                "Longs INT",
                                                                "Longs LONG",
                                                                "PointRange BYTES_POINT",
                                                                "TermRange BOOLEAN",
                                                                "TermRange KEYWORD",
                                                                "TermRange SORT_KEY",
                                                                "TermRange TERMS",
                                                                "TermRange TEXT",
                                                                "TermRange TEXT_WITHOUT_NORMS");

    private static final String SORT_NONCE = "202122232425262728292a2b2c2d2e2f";
    private static final String ANALYZER = "000102030405060708090a0b0c0d0e0f";
    private static final FieldDescription DOCUMENT = FieldDescription.of("_doc", FieldType.MARK);
    private static final FieldDescription EXISTS = FieldDescription.of("_exists", FieldType.TERMS);
    private static final FieldDescription FILLER_STRING = FieldDescription.of("s:filler", FieldType.KEYWORD);
    private static final FieldDescription FILLER_NUMBER = FieldDescription.of("d:filler", FieldType.DOUBLE);
    private static final FieldDescription FILLER_SORT_KEY = FieldDescription.of("o:" + SORT_NONCE + ":filler",
                                                                                FieldType.SORT_KEY);
    private static final FieldDescription MANY = FieldDescription.of("d:many", FieldType.DOUBLE);
    private static final FieldDescription MANY_INTEGERS = FieldDescription.of("n:many", FieldType.INT);
    private static final FieldDescription CATCH_ALL_POINTS = FieldDescription.of("_anyn", FieldType.BYTES_POINT);
    private static final FieldDescription TEXT = FieldDescription.of("x:" + ANALYZER, FieldType.TEXT);
    private static final FieldDescription TEXT_BY_PATH = FieldDescription.of("xp:" + ANALYZER,
                                                                             FieldType.TEXT_WITHOUT_NORMS);

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void initialize()
    {
        // for the errors that the engine inspects
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testStoredShardIsItsDump() throws Exception
    {
        assertThat(dump(GOLDEN)).isEqualTo(storedDump());
    }

    @Test
    public void testEngineReadsTheGoldenShard() throws Exception
    {
        Path copy = copyOfGolden();
        checkIndex(copy);
        Batch batch = new Batch();
        ShardEngine.Factory shards = shards();
        assertThat(shards.readLastCommit(copy)).isEqualTo(COMMIT);
        try (ShardEngine shard = shards.open(copy, ShardRole.SERVING);
             ShardReader reader = shard.acquireReader())
        {
            assertThat(shard.openedCommit()).isEqualTo(COMMIT);
            assertThat(shard.openedCommit().maintainedVectorIndexes()).containsExactly(GoldenDocumentsTest.VECTOR);
            for (DocumentDescription document : batch.documents.values())
            {
                DocumentKey key = document.key();
                StoredDocument stored = reader.lookup(key);
                assertThat(stored).as(key.toString()).isNotNull();
                assertThat(stored.token()).isEqualTo(key.token());
                assertThat(stored.key()).isEqualTo(key.key());
                assertThat(stored.isTombstone()).isEqualTo(document.isTombstone());
                for (FieldValue value : document.values())
                    assertReadBack(stored, value);
            }
            for (DocumentKey key : batch.removed)
                assertThat(reader.lookup(key)).as(key.toString()).isNull();
            for (DocumentKey key : absentKeys(batch))
                assertThat(reader.lookup(key)).as(key.toString()).isNull();
            assertThat(assertQueries(reader, batch.documents.values()))
            .as("the kinds of queries that the engine refuses: remove from NOT_SUPPORTED_YET each kind that it now "
                + "translates, the queries of that kind then run on every golden value")
            .isEqualTo(NOT_SUPPORTED_YET);
        }
    }

    @Test
    public void testGoldenShardIsWhatThisBuildWrites() throws Exception
    {
        delete(WRITTEN);
        Files.deleteIfExists(WRITTEN_DUMP);
        write(WRITTEN);
        List<String> written = dump(WRITTEN);
        // for a diff when they differ
        Files.write(WRITTEN_DUMP, written, StandardCharsets.UTF_8);
        assertThat(written).isEqualTo(storedDump());
    }

    /**
     * @return the lines of the stored dump but its comments
     */
    private static List<String> storedDump() throws IOException
    {
        List<String> lines = new ArrayList<>();
        for (String line : Files.readAllLines(GOLDEN_DUMP, StandardCharsets.UTF_8))
        {
            if (!line.startsWith("#"))
                lines.add(line);
        }
        return lines;
    }

    @Test
    public void testGoldenShardHasEveryKindOfField() throws Exception
    {
        Set<String> names = new TreeSet<>();
        try (Directory directory = FSDirectory.open(GOLDEN);
             DirectoryReader reader = DirectoryReader.open(directory))
        {
            for (LeafReaderContext leaf : reader.leaves())
            {
                for (FieldInfo field : leaf.reader().getFieldInfos())
                    names.add(field.name.contains(":") ? field.name.substring(0, field.name.indexOf(':') + 1)
                                                       : field.name);
            }
        }
        assertThat(names).containsAll(List.of("_pk", "_token", "_ver", "_ldt", "_pb", "_epoch", "_vord:", "_vvh:",
                                              "_dead", "_doc", "_recheck", "_reindex", "_late", "_exists", "_null",
                                              "_trunc", "_any", "_anyn", "s:", "d:", "l:", "t:", "b:", "c:", "h:",
                                              "n:", "o:", "an:", "at:", "as:", "x:", "xp:"));
    }

    private static void assertReadBack(StoredDocument stored, FieldValue value) throws IOException
    {
        FieldDescription field = value.field();
        if (!field.type().isReadable())
            return;
        assertThat(stored.hasValue(field)).as(field.name()).isTrue();
        switch (field.type())
        {
            case INDEXED_LONG_VALUE:
            case LONG_VALUE:
                assertThat(stored.longValue(field)).as(field.name()).isEqualTo(value.longValue());
                break;
            case VERSION:
            case SORT_KEY:
                assertThat(stored.bytesValue(field)).as(field.name()).isEqualTo(value.bytesValue());
                break;
            default:
                break;
        }
    }

    /**
     * Keys that no document has: a whole term and a hashed one that no key has, and the hashed term of a key with
     * other bytes.
     */
    private static List<DocumentKey> absentKeys(Batch batch)
    {
        DocumentKey whole = batch.titled.get("key of 1,024 bytes").key();
        DocumentKey hashed = batch.titled.get("key of 1,025 bytes").key();
        assertThat(whole.isTermHashed()).isFalse();
        assertThat(hashed.isTermHashed()).isTrue();
        return List.of(DocumentKey.of(flipLast(whole.term()), flipLast(whole.key()), whole.token()),
                       DocumentKey.withHashedTerm(flipLast(hashed.term()), flipLast(hashed.key()), hashed.token()),
                       DocumentKey.withHashedTerm(hashed.term(), flipLast(hashed.key()), hashed.token()));
    }

    private static Bytes flipLast(Bytes bytes)
    {
        byte[] flipped = bytes.array().clone();
        flipped[flipped.length - 1] ^= 1;
        return Bytes.wrap(flipped);
    }

    /**
     * For each value of each field that can be queried: the query of that value and the query of the values from it
     * up, by count and by search, with and without tombstones; and for each filler, the conjunction of its string and
     * of the documents, which reads the skip data of the postings of the documents.
     *
     * @return the kinds of the queries that the engine does not support yet, as {@link #kind} gives them
     */
    private static Set<String> assertQueries(ShardReader reader, Collection<DocumentDescription> documents)
    throws IOException
    {
        // the documents of each value of each field, the token as a field of its own
        Map<FieldDescription, NavigableMap<Object, Set<DocumentDescription>>> fields = new LinkedHashMap<>();
        for (DocumentDescription document : documents)
        {
            add(fields, FieldDescription.TOKEN, document.key().token(), document);
            for (FieldValue value : document.values())
            {
                switch (value.field().type())
                {
                    case MARK:
                    case TERMS:
                    case KEYWORD:
                    case BOOLEAN:
                    case SORT_KEY:
                    case BYTES_POINT:
                        add(fields, value.field(), value.bytesValue(), document);
                        break;
                    case TEXT:
                    case TEXT_WITHOUT_NORMS:
                        for (TextToken token : value.tokens())
                            add(fields, value.field(), token.term(), document);
                        break;
                    case LONG:
                    case INT:
                    case INDEXED_LONG_VALUE:
                        add(fields, value.field(), value.longValue(), document);
                        break;
                    case DOUBLE:
                        add(fields, value.field(), value.doubleValue(), document);
                        break;
                    default:
                        // not indexed: pinned by the dump only
                        break;
                }
            }
        }

        Kinds kinds = new Kinds();
        int queries = 0;
        for (Map.Entry<FieldDescription, NavigableMap<Object, Set<DocumentDescription>>> entry : fields.entrySet())
        {
            FieldDescription field = entry.getKey();
            NavigableMap<Object, Set<DocumentDescription>> values = entry.getValue();
            for (Map.Entry<Object, Set<DocumentDescription>> value : values.entrySet())
            {
                Set<DocumentDescription> fromIt = new HashSet<>();
                for (Set<DocumentDescription> matching : values.tailMap(value.getKey(), true).values())
                    fromIt.addAll(matching);
                for (QueryDescription query : exactQueries(field, value.getKey()))
                    assertMatches(reader, field, query, value.getKey(), value.getValue(), kinds);
                assertMatches(reader, field, fromQuery(field, value.getKey()), value.getKey(), fromIt, kinds);
                queries++;
            }
        }
        assertThat(queries).isGreaterThan(2_000);

        int fillers = 0;
        for (DocumentDescription document : documents)
        {
            for (FieldValue value : document.values())
            {
                if (!value.field().equals(FILLER_STRING))
                    continue;
                QueryDescription query = QueryDescription.and(List.of(QueryDescription.marked(DOCUMENT),
                                                                      QueryDescription.term(FILLER_STRING,
                                                                                            value.bytesValue())));
                assertMatches(reader, FILLER_STRING, query, value.bytesValue(), Set.of(document), kinds);
                fillers++;
            }
        }
        assertThat(fillers).isGreaterThan(128);
        return kinds.refused.keySet();
    }

    /** The first query of each kind that the engine accepts, and of each kind that it refuses, with its value. */
    private static final class Kinds
    {
        private final Map<String, String> accepted = new TreeMap<>();
        private final Map<String, String> refused = new TreeMap<>();
    }

    /**
     * @return the class of the query and the type of the field
     */
    private static String kind(QueryDescription query, FieldDescription field)
    {
        return query.getClass().getSimpleName() + ' ' + field.type();
    }

    private static void add(Map<FieldDescription, NavigableMap<Object, Set<DocumentDescription>>> fields,
                            FieldDescription field,
                            Object value,
                            DocumentDescription document)
    {
        fields.computeIfAbsent(field, f -> new TreeMap<>()).computeIfAbsent(value, v -> new HashSet<>()).add(document);
    }

    private static List<QueryDescription> exactQueries(FieldDescription field, Object value)
    {
        switch (field.type())
        {
            case MARK:
                return List.of(QueryDescription.marked(field));
            case BYTES_POINT:
                return List.of(QueryDescription.pointRange(field, (Bytes) value, (Bytes) value));
            case LONG:
            case INT:
            case INDEXED_LONG_VALUE:
                return List.of(QueryDescription.longs(field, List.of((Long) value)),
                               QueryDescription.longRange(field, (Long) value, (Long) value));
            case DOUBLE:
                return List.of(QueryDescription.doubles(field, List.of((Double) value)),
                               QueryDescription.doubleRange(field, (Double) value, (Double) value));
            default:
                return List.of(QueryDescription.term(field, (Bytes) value),
                               QueryDescription.termRange(field, (Bytes) value, true, (Bytes) value, true));
        }
    }

    /**
     * @return the query of the values from this one up
     */
    private static QueryDescription fromQuery(FieldDescription field, Object value)
    {
        switch (field.type())
        {
            case MARK:
                return QueryDescription.marked(field);
            case BYTES_POINT:
                byte[] highest = new byte[FieldType.POINT_LENGTH];
                Arrays.fill(highest, (byte) 0xff);
                return QueryDescription.pointRange(field, (Bytes) value, Bytes.wrap(highest));
            case INT:
                return QueryDescription.longRange(field, (Long) value, Integer.MAX_VALUE);
            case LONG:
            case INDEXED_LONG_VALUE:
                return QueryDescription.longRange(field, (Long) value, Long.MAX_VALUE);
            case DOUBLE:
                return QueryDescription.doubleRange(field, (Double) value, Double.POSITIVE_INFINITY);
            default:
                return QueryDescription.termRange(field, (Bytes) value, true, null, false);
        }
    }

    private static void assertMatches(ShardReader reader,
                                      FieldDescription field,
                                      QueryDescription query,
                                      Object value,
                                      Set<DocumentDescription> documents,
                                      Kinds kinds)
    throws IOException
    {
        Set<Bytes> live = new HashSet<>();
        Set<Bytes> all = new HashSet<>();
        for (DocumentDescription document : documents)
        {
            all.add(document.key().key());
            if (!document.isTombstone())
                live.add(document.key().key());
        }
        String kind = kind(query, field);
        String queryOfValue = query + " of the value " + value;
        Set<Bytes> found;
        try
        {
            found = search(reader, query, false);
        }
        catch (UnsupportedOperationException e)
        {
            assertThat(kinds.accepted.get(kind)).as("the engine refuses %s, and accepts the kind %s for other values",
                                                    queryOfValue, kind)
                                                .isNull();
            kinds.refused.putIfAbsent(kind, queryOfValue);
            return;
        }
        assertThat(kinds.refused.get(kind)).as("the engine accepts %s, and refuses the kind %s for other values",
                                               queryOfValue, kind)
                                           .isNull();
        kinds.accepted.putIfAbsent(kind, queryOfValue);
        assertThat(found).as(query.toString()).isEqualTo(live);
        assertThat(search(reader, query, true)).as(query + " with tombstones").isEqualTo(all);
        assertThat(reader.count(query, TokenIntervals.ALL, () -> false)).as(query.toString()).isEqualTo(live.size());
    }

    private static Set<Bytes> search(ShardReader reader, QueryDescription query, boolean withTombstones)
    throws IOException
    {
        SearchRequest.Builder request = SearchRequest.builder(query, TokenIntervals.ALL, 1_000);
        if (withTombstones)
            request.withTombstones();
        Set<Bytes> keys = new HashSet<>();
        try (SearchCursor cursor = reader.search(request.build()))
        {
            while (cursor.next())
                assertThat(keys.add(cursor.key())).as(query.toString()).isTrue();
            assertThat(cursor.isExhausted()).isTrue();
        }
        return keys;
    }

    private static void checkIndex(Path path) throws IOException
    {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (Directory directory = FSDirectory.open(path);
             CheckIndex check = new CheckIndex(directory))
        {
            check.setInfoStream(new PrintStream(output, true, StandardCharsets.UTF_8));
            CheckIndex.Status status = check.checkIndex();
            assertThat(status.clean).as(output.toString(StandardCharsets.UTF_8)).isTrue();
        }
        // the lock that the check took is not part of the shard
        Files.deleteIfExists(path.resolve(IndexWriter.WRITE_LOCK_NAME));
    }

    private Path copyOfGolden() throws IOException
    {
        Path copy = folder.getRoot().toPath().resolve("golden");
        Files.createDirectories(copy);
        try (Stream<Path> files = Files.list(GOLDEN))
        {
            for (Path file : (Iterable<Path>) files::iterator)
                Files.copy(file, copy.resolve(file.getFileName()));
        }
        return copy;
    }

    private static ShardEngine.Factory shards()
    {
        // no merge runs, so the shard is the segment of its one batch
        MergeGuard refuseAll = new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return false;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        };
        return new LuceneShards(new Settings(), directory -> {}, new InMemoryMergeExecutor(refuseAll));
    }

    /**
     * The batch that writes the shard, and the documents that it leaves.
     */
    private static final class Batch
    {
        private final List<DocumentUpdate> updates = new ArrayList<>();
        /** The documents of the file under their keys in the shard, by title. */
        private final Map<String, DocumentDescription> titled;
        /** The documents that the batch leaves, by key. */
        private final Map<Bytes, DocumentDescription> documents = new LinkedHashMap<>();
        private final List<DocumentKey> removed = new ArrayList<>();

        private Batch() throws IOException
        {
            titled = withKeysOfTheirOwn(GoldenDocumentsTest.read(FORMAT));
            List<FieldValue> earlier = titled.get(EARLIER).values();
            for (String title : REPLACED)
                write(DocumentDescription.document(titled.get(title).key(), earlier));
            for (DocumentDescription document : titled.values())
                write(document);
            for (int i = 0; i < FILLERS; i++)
            {
                if (i % REWRITTEN_EVERY == REWRITTEN_EVERY / 4)
                    write(filler(i, "earlier "));
                write(filler(i, "filler "));
            }
            write(manyNumbers());
            write(longText());
            for (int i = REMOVED_EVERY / 3; i < FILLERS; i += REMOVED_EVERY)
                remove(fillerKey(i));
        }

        private void write(DocumentDescription document)
        {
            updates.add(DocumentUpdate.replace(document));
            documents.put(document.key().key(), document);
        }

        private void remove(DocumentKey key)
        {
            updates.add(DocumentUpdate.remove(key));
            assertThat(documents.remove(key.key())).isNotNull();
            removed.add(key);
        }
    }

    /**
     * @return the documents with keys of their own: a document with fields of its key keeps it; another one whose
     * key is taken gets its key followed by its position in the file
     */
    private static Map<String, DocumentDescription> withKeysOfTheirOwn(Map<String, DocumentDescription> file)
    {
        Set<Bytes> keys = new HashSet<>();
        for (DocumentDescription document : file.values())
        {
            if (hasFieldsOfItsKey(document))
                assertThat(keys.add(document.key().key())).isTrue();
        }
        Map<String, DocumentDescription> documents = new LinkedHashMap<>();
        int position = 0;
        for (Map.Entry<String, DocumentDescription> entry : file.entrySet())
        {
            DocumentDescription document = entry.getValue();
            DocumentKey key = document.key();
            if (!hasFieldsOfItsKey(document) && !keys.add(key.key()))
            {
                // the whole term of a key is a byte before the key: both take the same suffix
                assertThat(key.isTermHashed()).isFalse();
                byte[] suffix = ByteBuffer.allocate(Integer.BYTES).putInt(position).array();
                key = DocumentKey.of(concat(key.term(), suffix), concat(key.key(), suffix), key.token());
                assertThat(keys.add(key.key())).isTrue();
                document = document.isTombstone() ? DocumentDescription.tombstone(key, document.values())
                                                  : DocumentDescription.document(key, document.values());
            }
            documents.put(entry.getKey(), document);
            position++;
        }
        return documents;
    }

    private static Bytes concat(Bytes bytes, byte[] suffix)
    {
        byte[] concatenated = Arrays.copyOf(bytes.array(), bytes.length() + suffix.length);
        System.arraycopy(suffix, 0, concatenated, bytes.length(), suffix.length);
        return Bytes.wrap(concatenated);
    }

    private static boolean hasFieldsOfItsKey(DocumentDescription document)
    {
        for (FieldValue value : document.values())
        {
            if (value.field().name().endsWith(":_id"))
                return true;
        }
        return false;
    }

    /**
     * @return a key of format 1.0 whose term is whole: a zero byte, then the key
     */
    private static DocumentKey key(String key, long token)
    {
        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] term = new byte[1 + bytes.length];
        System.arraycopy(bytes, 0, term, 1, bytes.length);
        return DocumentKey.of(Bytes.wrap(term), Bytes.wrap(bytes), token);
    }

    private static DocumentKey fillerKey(int i)
    {
        // spread over the tokens of the shard, around those of the file
        return key(String.format("filler %03d", i), (i - FILLERS / 2) * 1_000L + 1);
    }

    private static DocumentDescription filler(int i, String prefix)
    {
        Bytes text = Bytes.wrap(String.format("%s%03d", prefix, i).getBytes(StandardCharsets.UTF_8));
        return DocumentDescription.document(fillerKey(i),
                                            List.of(FieldValue.mark(DOCUMENT),
                                                    FieldValue.ofBytes(EXISTS, Bytes.wrap((byte) 'f')),
                                                    FieldValue.ofBytes(FILLER_STRING, text),
                                                    FieldValue.ofDouble(FILLER_NUMBER, prefix.length() + i),
                                                    FieldValue.ofBytes(FILLER_SORT_KEY, text)));
    }

    private static DocumentDescription manyNumbers()
    {
        List<FieldValue> values = new ArrayList<>();
        values.add(FieldValue.mark(DOCUMENT));
        for (int i = 0; i < MANY_NUMBERS; i++)
        {
            values.add(FieldValue.ofDouble(MANY, (i - MANY_NUMBERS / 2) * 0.25));
            values.add(FieldValue.ofLong(MANY_INTEGERS, i - MANY_NUMBERS / 2));
            // a path of eight bytes, then a number of eight
            byte[] point = ByteBuffer.allocate(FieldType.POINT_LENGTH).putLong(0x0102030405060708L).putLong(i).array();
            values.add(FieldValue.ofBytes(CATCH_ALL_POINTS, Bytes.wrap(point)));
        }
        return DocumentDescription.document(key("many numbers", 3), values);
    }

    /**
     * @return a document with a text of {@link #TOKENS} tokens, three of four the same, in both text fields: so
     * many positions of one term that they take a block
     */
    private static DocumentDescription longText()
    {
        List<TextToken> tokens = new ArrayList<>();
        List<TextToken> tokensByPath = new ArrayList<>();
        for (int i = 0; i < TOKENS; i++)
        {
            byte[] token = (i % 4 == 3 ? "dog" : "cat").getBytes(StandardCharsets.UTF_8);
            tokens.add(new TextToken(Bytes.wrap(token), 1));
            // the position of the path, on two bytes, before the token: 0 for one token, 1 for the other
            byte[] byPath = new byte[2 + token.length];
            byPath[1] = (byte) (i % 4 == 3 ? 1 : 0);
            System.arraycopy(token, 0, byPath, 2, token.length);
            tokensByPath.add(new TextToken(Bytes.wrap(byPath), 1));
        }
        return DocumentDescription.document(key("long text", 5),
                                            List.of(FieldValue.mark(DOCUMENT),
                                                    FieldValue.ofTokens(TEXT, tokens),
                                                    FieldValue.ofTokens(TEXT_BY_PATH, tokensByPath)));
    }

    private static void delete(Path directory) throws IOException
    {
        if (!Files.exists(directory))
            return;
        try (Stream<Path> files = Files.list(directory))
        {
            for (Path file : (Iterable<Path>) files::iterator)
                Files.delete(file);
        }
        Files.delete(directory);
    }

    private static void write(Path directory) throws IOException
    {
        try (ShardEngine shard = shards().create(directory, COMMIT, ShardRole.SERVING))
        {
            assertThat(shard.apply(new Batch().updates).rejections()).isEmpty();
            shard.commit(() -> COMMIT);
        }
        // the lock of the Lucene directory is not part of the shard
        Files.deleteIfExists(directory.resolve(IndexWriter.WRITE_LOCK_NAME));
    }

    /**
     * @return what is pinned of the shard, one item by line
     */
    private static List<String> dump(Path path) throws Exception
    {
        List<String> lines = new ArrayList<>();
        try (Directory directory = FSDirectory.open(path))
        {
            SegmentInfos commit = SegmentInfos.readLatestCommit(directory);
            lines.add("commit " + new TreeMap<>(commit.getUserData()) + " Lucene "
                      + commit.getCommitLuceneVersion().major + " created by Lucene "
                      + commit.getIndexCreatedVersionMajor() + " segments " + commit.size());
            try (IndexInput input = directory.openInput(commit.getSegmentsFileName(), IOContext.READONCE))
            {
                // the suffix is the generation, left out
                assertThat(CodecUtil.readBEInt(input)).isEqualTo(CodecUtil.CODEC_MAGIC);
                lines.add("file segments header " + input.readString() + ' ' + CodecUtil.readBEInt(input));
            }
            Map<String, String> names = new HashMap<>();
            Map<String, byte[]> ids = new HashMap<>();
            for (SegmentCommitInfo segment : commit)
            {
                names.put(segment.info.name, "_S" + names.size());
                ids.put(segment.info.name, segment.info.getId());
                lines.addAll(segment(segment, names));
            }

            for (String file : new TreeSet<>(Arrays.asList(directory.listAll())))
            {
                if (file.startsWith(IndexFileNames.SEGMENTS))
                    assertThat(file).isEqualTo(commit.getSegmentsFileName());
                else if (!file.equals(IndexWriter.WRITE_LOCK_NAME))
                    lines.add(file(directory, file, names, ids));
            }

            try (DirectoryReader reader = DirectoryReader.open(directory))
            {
                for (LeafReaderContext leaf : reader.leaves())
                    lines.addAll(documents(leaf.reader()));
            }
        }
        return lines;
    }

    private static List<String> segment(SegmentCommitInfo segment, Map<String, String> names)
    {
        SegmentInfo info = segment.info;
        List<String> lines = new ArrayList<>();
        lines.add("segment " + names.get(info.name) + " codec " + info.getCodec().getName()
                  + " Lucene " + info.getVersion().major + " documents " + info.maxDoc()
                  + " compound " + info.getUseCompoundFile() + " sort " + info.getIndexSort()
                  + " attributes " + new TreeMap<>(info.getAttributes()));
        lines.add("deletes " + segment.getDelCount() + " soft " + segment.getSoftDelCount()
                  + " generations " + segment.getDelGen() + ' ' + segment.getFieldInfosGen() + ' '
                  + segment.getDocValuesGen());
        return lines;
    }

    /**
     * @return the name of a file of a segment with the segment replaced by its order, its header, and the digest of
     * its bytes without the footer and with the id of the segment cleared wherever it occurs
     */
    private static String file(Directory directory, String file, Map<String, String> names, Map<String, byte[]> ids)
    throws Exception
    {
        String segment = IndexFileNames.parseSegmentName(file);
        assertThat(names).as(file).containsKey(segment);
        String name = names.get(segment) + file.substring(segment.length());
        try (IndexInput input = directory.openInput(file, IOContext.READONCE))
        {
            assertThat(CodecUtil.readBEInt(input)).as(file).isEqualTo(CodecUtil.CODEC_MAGIC);
            String codec = input.readString();
            int version = CodecUtil.readBEInt(input);
            input.skipBytes(StringHelper.ID_LENGTH);
            byte[] suffix = new byte[input.readByte() & 0xFF];
            input.readBytes(suffix, 0, suffix.length);
            StringBuilder line = new StringBuilder("file ").append(name)
                                                         .append(" header ").append(codec).append(' ').append(version)
                                                         .append(" suffix ")
                                                         .append(new String(suffix, StandardCharsets.UTF_8));
            // the segment info holds times, the Java and Lucene versions and the operating system: pinned above
            if (IndexFileNames.matchesExtension(file, "si"))
                return line.toString();
            input.seek(0);
            byte[] bytes = new byte[(int) (input.length() - CodecUtil.footerLength())];
            input.readBytes(bytes, 0, bytes.length);
            clear(bytes, ids.get(segment));
            return line.append(" bytes ").append(bytes.length).append(" sha256 ")
                       .append(Hex.bytesToHex(MessageDigest.getInstance("SHA-256").digest(bytes))).toString();
        }
    }

    /**
     * Clears the id wherever it occurs: in the header, and in the headers that some files copy into their own.
     */
    private static void clear(byte[] bytes, byte[] id)
    {
        for (int i = 0; i + id.length <= bytes.length; i++)
        {
            if (Arrays.equals(bytes, i, i + id.length, id, 0, id.length))
                Arrays.fill(bytes, i, i + id.length, (byte) 0);
        }
    }

    private static List<String> documents(LeafReader reader) throws IOException
    {
        List<List<String>> documents = new ArrayList<>();
        for (int document = 0; document < reader.maxDoc(); document++)
            documents.add(new ArrayList<>());
        List<String> lines = new ArrayList<>();
        for (FieldInfo field : reader.getFieldInfos())
        {
            lines.add("field " + printable(field.name) + " number " + field.number + " index " + field.getIndexOptions()
                      + " docvalues " + field.getDocValuesType() + " norms " + field.hasNorms()
                      + " omitnorms " + field.omitsNorms() + " termvectors " + field.hasVectors()
                      + " points " + field.getPointDimensionCount() + '/' + field.getPointIndexDimensionCount() + '/'
                      + field.getPointNumBytes() + " vectors " + field.getVectorDimension()
                      + " softdeletes " + field.isSoftDeletesField() + " attributes "
                      + new TreeMap<>(field.attributes()));
            terms(reader, field, documents);
            docValues(reader, field, documents);
            points(reader, field, documents);
            norms(reader, field, documents);
        }
        Bits live = reader.getLiveDocs();
        for (int document = 0; document < documents.size(); document++)
        {
            lines.add("document " + document + " live " + (live == null || live.get(document)));
            lines.addAll(documents.get(document));
        }
        return lines;
    }

    private static void terms(LeafReader reader, FieldInfo field, List<List<String>> documents) throws IOException
    {
        Terms terms = reader.terms(field.name);
        if (terms == null)
            return;
        boolean positions = field.getIndexOptions().compareTo(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS) >= 0;
        TermsEnum term = terms.iterator();
        for (BytesRef next = term.next(); next != null; next = term.next())
        {
            String text = printable(field.name) + " term " + hex(next);
            PostingsEnum postings = term.postings(null, positions ? PostingsEnum.ALL : PostingsEnum.FREQS);
            for (int document = postings.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS;
                 document = postings.nextDoc())
            {
                StringBuilder line = new StringBuilder(text);
                if (field.getIndexOptions().compareTo(IndexOptions.DOCS_AND_FREQS) >= 0)
                    line.append(" freq ").append(postings.freq());
                if (positions)
                {
                    for (int i = 0; i < postings.freq(); i++)
                        line.append(" @").append(postings.nextPosition());
                }
                documents.get(document).add(line.toString());
            }
        }
    }

    private static void docValues(LeafReader reader, FieldInfo field, List<List<String>> documents)
    throws IOException
    {
        String name = printable(field.name);
        switch (field.getDocValuesType())
        {
            case NUMERIC:
            {
                NumericDocValues values = reader.getNumericDocValues(field.name);
                for (int document = values.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS;
                     document = values.nextDoc())
                    documents.get(document).add(name + " numeric " + values.longValue());
                break;
            }
            case BINARY:
            {
                BinaryDocValues values = reader.getBinaryDocValues(field.name);
                for (int document = values.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS;
                     document = values.nextDoc())
                    documents.get(document).add(name + " binary " + hex(values.binaryValue()));
                break;
            }
            case SORTED:
            {
                SortedDocValues values = reader.getSortedDocValues(field.name);
                for (int document = values.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS;
                     document = values.nextDoc())
                    documents.get(document).add(name + " sorted " + hex(values.lookupOrd(values.ordValue())));
                break;
            }
            case SORTED_SET:
            {
                SortedSetDocValues values = reader.getSortedSetDocValues(field.name);
                for (int document = values.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS;
                     document = values.nextDoc())
                {
                    for (int i = 0; i < values.docValueCount(); i++)
                        documents.get(document).add(name + " sortedset " + hex(values.lookupOrd(values.nextOrd())));
                }
                break;
            }
            case SORTED_NUMERIC:
            {
                SortedNumericDocValues values = reader.getSortedNumericDocValues(field.name);
                for (int document = values.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS;
                     document = values.nextDoc())
                {
                    for (int i = 0; i < values.docValueCount(); i++)
                        documents.get(document).add(name + " sortednumeric " + values.nextValue());
                }
                break;
            }
            default:
                break;
        }
    }

    private static void points(LeafReader reader, FieldInfo field, List<List<String>> documents) throws IOException
    {
        PointValues points = reader.getPointValues(field.name);
        if (points == null)
            return;
        points.intersect(new PointValues.IntersectVisitor()
        {
            @Override
            public void visit(int document)
            {
                throw new AssertionError("every point is visited with its value");
            }

            @Override
            public void visit(int document, byte[] packed)
            {
                documents.get(document).add(printable(field.name) + " point " + Hex.bytesToHex(packed));
            }

            @Override
            public PointValues.Relation compare(byte[] minPacked, byte[] maxPacked)
            {
                return PointValues.Relation.CELL_CROSSES_QUERY;
            }
        });
    }

    private static void norms(LeafReader reader, FieldInfo field, List<List<String>> documents) throws IOException
    {
        if (!field.hasNorms())
            return;
        NumericDocValues norms = reader.getNormValues(field.name);
        for (int document = norms.nextDoc(); document != DocIdSetIterator.NO_MORE_DOCS; document = norms.nextDoc())
            documents.get(document).add(printable(field.name) + " norm " + norms.longValue());
    }

    /**
     * @return the name with each backslash doubled and each control character as a backslash, a {@code u} and four
     * hexadecimal digits, so that the dump stays text
     */
    private static String printable(String name)
    {
        StringBuilder printable = new StringBuilder();
        for (char c : name.toCharArray())
        {
            if (c == '\\')
                printable.append("\\\\");
            else if (Character.isISOControl(c))
                printable.append(String.format("\\u%04x", (int) c));
            else
                printable.append(c);
        }
        return printable.toString();
    }

    private static String hex(BytesRef bytes)
    {
        return Hex.bytesToHex(bytes.bytes, bytes.offset, bytes.length);
    }

    private static class Settings implements EngineSettings
    {
        @Override
        public String tableName()
        {
            return "ks.golden";
        }

        @Override
        public long maxSegmentBytes()
        {
            return 1L << 30;
        }

        @Override
        public int deletesPercentAllowed()
        {
            return 20;
        }

        @Override
        public int purgeMergeThresholdPercent()
        {
            return 20;
        }

        @Override
        public long maxBufferedBytes()
        {
            return 64L << 20;
        }
    }

    @Test
    public void testStoredCommitData() throws IOException
    {
        CommitData stored = shards().readLastCommit(GOLDEN);
        GoldenCommit.assertRead(ShardCommitData.read(stored, Murmur3Partitioner.instance));
        assertThat(stored.maintainedVectorIndexes()).containsExactly("101112131415161718191a1b1c1d1e1f");
    }
}
