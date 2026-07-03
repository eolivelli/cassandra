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

package org.apache.cassandra.index.sai.disk.v1;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.google.common.base.MoreObjects;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.AutomatonTermsExceededException;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.postings.IntersectingPostingList;
import org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.BM25Utils.EagerDocTF;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowIdWithByteComparable;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.index.sai.disk.PostingList.END_OF_STREAM;
import static org.apache.cassandra.index.sai.disk.v1.SegmentMetadata.INVALID_TOTAL_TERM_COUNT;

/**
 * Executes {@link Expression}s against the trie-based terms dictionary for an individual index segment.
 */
public class InvertedIndexSearcher extends IndexSearcher
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private final TermsReader reader;
    private final QueryEventListener.TrieIndexEventListener perColumnEventListener;
    private final Version version;
    private final boolean filterRangeResults;
    private final SSTableReader sstable;
    private final SegmentMetadata.ComponentMetadata docLengthsMeta;
    private final FileHandle docLengths;
    private final long segmentRowIdOffset;
    private final boolean hasElementOrdinals;

    protected InvertedIndexSearcher(SSTableContext sstableContext,
                                    PerIndexFiles perIndexFiles,
                                    SegmentMetadata segmentMetadata,
                                    IndexContext indexContext,
                                    Version version,
                                    boolean filterRangeResults) throws IOException
    {
        super(sstableContext.primaryKeyMapFactory(), perIndexFiles, segmentMetadata, indexContext);
        this.sstable = sstableContext.sstable;

        long root = metadata.getIndexRoot(IndexComponentType.TERMS_DATA);
        assert root >= 0;

        this.version = version;
        this.filterRangeResults = filterRangeResults;
        perColumnEventListener = (QueryEventListener.TrieIndexEventListener)indexContext.getColumnQueryMetrics();
        this.segmentRowIdOffset = segmentMetadata.segmentRowIdOffset;
        // The DOC_LENGTHS component only exists for indexes that store term frequencies (and on BM25-capable
        // versions). Besides the segment metadata, also check that the component is actually part of the build:
        // an index whose options expect no doc lengths must not fail to load because of a leftover metadata entry.
        SegmentMetadata.ComponentMetadata docLengthsMeta = segmentMetadata.componentMetadatas.getOptional(IndexComponentType.DOC_LENGTHS);
        if (docLengthsMeta != null && perIndexFiles.usedPerIndexComponents().has(IndexComponentType.DOC_LENGTHS))
        {
            this.docLengthsMeta = docLengthsMeta;
            this.docLengths = indexFiles.docLengths();
        }
        else
        {
            this.docLengthsMeta = null;
            this.docLengths = null;
        }

        Map<String,String> map = metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA).attributes;
        String footerPointerString = map.get(SAICodecUtils.FOOTER_POINTER);
        long footerPointer = footerPointerString == null ? -1 : Long.parseLong(footerPointerString);

        // Whether the postings of this segment interleave term frequencies is a per-segment property: it is
        // recorded in the segment metadata by InvertedIndexWriter. Segments written before that attribute existed
        // fall back to the historical rule (analyzed index on a BM25-capable version implies frequencies).
        SegmentMetadata.ComponentMetadata postingListsMeta = metadata.componentMetadatas.getOptional(IndexComponentType.POSTING_LISTS);
        String hasFrequenciesAttribute = postingListsMeta == null
                                         ? null
                                         : postingListsMeta.attributes.get(InvertedIndexWriter.HAS_TERM_FREQUENCIES);
        boolean hasFrequencies = hasFrequenciesAttribute != null
                                 ? Boolean.parseBoolean(hasFrequenciesAttribute)
                                 : indexContext.isAnalyzed() && version.onOrAfter(Version.BM25_EARLIEST);

        // Whether the postings of this segment interleave element ordinals (values(col).field indexes over
        // non-frozen collections of frozen UDT elements written at Version NESTED_EARLIEST+, nested-data stage
        // N3.2) is likewise per-segment. Segments written before the attribute existed never carry ordinals,
        // so no fallback rule is needed: absence simply means "no ordinals" and the per-element intersection
        // of CONTAINS ELEMENT groups degrades to the row-level AND for the sstables owning such segments.
        String hasOrdinalsAttribute = postingListsMeta == null
                                      ? null
                                      : postingListsMeta.attributes.get(InvertedIndexWriter.HAS_ORDINALS);
        this.hasElementOrdinals = hasOrdinalsAttribute != null && Boolean.parseBoolean(hasOrdinalsAttribute);

        var perIndexComponents = perIndexFiles.usedPerIndexComponents();
        reader = new TermsReader(indexContext,
                                 indexFiles.termsData(),
                                 perIndexComponents.byteComparableVersionFor(IndexComponentType.TERMS_DATA),
                                 indexFiles.postingLists(),
                                 root,
                                 footerPointer,
                                 version,
                                 hasFrequencies,
                                 hasElementOrdinals);
    }

    @Override
    public long indexFileCacheSize()
    {
        // trie has no pre-allocated memory.
        // TODO: Is this still the case now the trie isn't using the chunk cache?
        return 0;
    }

    @SuppressWarnings("resource")
    public KeyRangeIterator search(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context, boolean defer) throws IOException
    {
        PostingList postingList = searchPosting(exp, context);
        return toPrimaryKeyIterator(postingList, context);
    }

    /**
     * Returns an iterator over all the terms of this segment in ascending term order, giving access to the postings
     * of each term. Used by the partial-aggregate pushdown group scan (see
     * {@code org.apache.cassandra.index.sai.aggregation.GroupScanExecutor}) to enumerate the per-term row counts of
     * the segment without materializing any row. The caller is responsible for closing the returned iterator.
     */
    public TermsIterator allTerms()
    {
        return reader.allTerms(true);
    }

    /**
     * @return whether the postings of this segment interleave element ordinals (nested-data stage N3.2,
     * opensearch-catchup W2-N3b; see {@link InvertedIndexWriter#HAS_ORDINALS}).
     */
    public boolean hasElementOrdinals()
    {
        return hasElementOrdinals;
    }

    /**
     * Ordinal-aware entry point for the per-element intersection of {@code CONTAINS ELEMENT} sub-predicates
     * (nested-data stage N3.2, opensearch-catchup W2-N3b): returns the raw ordinal-bearing postings of the given
     * equality/contains sub-predicate within this segment. The returned postings use segment-local row ids and
     * may repeat a row id (once per matching element, ascending ordinals within a row); each posting implements
     * {@link org.apache.cassandra.index.sai.disk.PostingListWithOrdinals}.
     *
     * @return the postings (possibly {@link PostingList#EMPTY} when the term does not occur in this segment), or
     * {@code null} when this segment does not carry ordinals (pre-{@code GA} builds — the caller then falls back
     * to the row-level AND for the whole sstable) or the expression shape is not an exact term match.
     */
    @javax.annotation.Nullable
    public PostingList searchElementOrdinalPostings(Expression exp, QueryContext context)
    {
        if (!hasElementOrdinals)
            return null;
        if (exp.lower == null || !(exp.getOp().isEquality() || exp.getOp() == Expression.Op.MATCH))
            return null;

        ByteComparable term = version.onDiskFormat().encodeForTrie(exp.lower.value.encoded, indexContext.getValidator());
        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        PostingList postings = reader.exactMatch(term, listener, context);
        return postings == null ? PostingList.EMPTY : postings;
    }

    private PostingList searchPosting(Expression exp, QueryContext context)
    {
        if (logger.isTraceEnabled())
            logger.trace(indexContext.logMessage("Searching on expression '{}'..."), exp);

        // We use the version to encode the search boundaries for the trie to ensure we use version appropriate bounds.
        if (exp.getOp().isEquality() || exp.getOp() == Expression.Op.MATCH)
        {
            // Value is encoded in non-byte-comparable-version-specific fixed-length format.
            final ByteComparable term = version.onDiskFormat().encodeForTrie(exp.lower.value.encoded, indexContext.getValidator());
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            return reader.exactMatch(term, listener, context);
        }
        else if (exp.getOp() == Expression.Op.RANGE)
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            var lower = exp.getEncodedLowerBoundByteComparable(version);
            var upper = exp.getEncodedUpperBoundByteComparable(version);
            // The trie range scan admits an exact match of the start bound and its end bound is always
            // inclusive. Non-composite literal types store raw term bytes in the trie without terminators,
            // so bound exclusivity cannot be encoded into the scan bounds and exclusive bounds require
            // post-filtering of the matched terms.
            boolean filterResults = filterRangeResults || literalRangeRequiresFiltering(exp);
            if (indexContext.isLiteral() && !TypeUtil.isComposite(indexContext.getValidator()))
            {
                // Empty bounds need special handling because they cannot be expressed as trie scan bounds:
                if (exp.upper != null && !exp.upper.value.encoded.hasRemaining())
                {
                    // nothing sorts strictly before the empty term
                    if (!exp.upper.inclusive)
                        return PostingList.EMPTY;
                    // only the empty term sorts at or before an inclusive empty upper bound
                    if (exp.lower != null && exp.lower.value.encoded.hasRemaining())
                        return PostingList.EMPTY;
                }
                // An empty lower bound is equivalent to an unbounded lower bound: every term sorts at or after
                // it. If the bound is exclusive, the empty term is dropped by the post-filter enabled above.
                if (exp.lower != null && !exp.lower.value.encoded.hasRemaining())
                    lower = null;
            }
            return reader.rangeMatch(filterResults ? exp : null, lower, upper, listener, context);
        }
        else if (exp.getOp() == Expression.Op.PREFIX)
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            // A prefix query is a bounded scan over the trie: [enc(prefix), nextOf(enc(prefix))), computed on the
            // unterminated byte-comparable. Because the end bound of the trie scan is inclusive, a term exactly
            // equal to nextOf(enc(prefix)) would be wrongly included.
            var lower = version.onDiskFormat().encodeForTrie(exp.lower.value.encoded, indexContext.getValidator());
            var upper = exp.getPrefixUpperBoundByteComparable(version);
            // On order-preserving formats (DB and later) the scan bounds otherwise delimit exactly the terms
            // starting with the prefix, so that single boundary term is the only possible over-match: exclude it
            // at the reader level instead of collecting and post-filtering (re-analyzing) every matched term.
            // Pre-DB segments may store terms in a non-order-preserving encoding, so they keep the unconditional
            // per-term post-filter by the expression.
            if (!filterRangeResults && version.onOrAfter(Version.DB))
                return reader.rangeMatchExcludingUpperBoundTerm(lower, upper, listener, context);
            return reader.rangeMatch(exp, lower, upper, listener, context);
        }
        else if (exp.getOp() == Expression.Op.PHRASE)
        {
            return searchPhrasePostings(exp, context);
        }
        else if (exp.getOp() == Expression.Op.AUTOMATON)
        {
            // Automaton-served pattern matching (non-prefix LIKE variants and the fuzzy/regexp/wildcard
            // pseudo-functions, opensearch-catchup W3-T8): intersect the segment's terms dictionary with the
            // expression's compiled automaton and union the posting lists of the accepted terms. Only supported
            // on non-composite literal indexes (guarded by IndexContext#supports at the CQL layer). The
            // visited-terms budget is the query's shared one: the expansions cap is a per-query total across all
            // segments and memtable shards, not a per-segment allowance.
            try
            {
                return searchAutomatonPostings(exp.getAutomaton(), context.automatonExpansionsBudget(), context);
            }
            catch (AutomatonTermsExceededException e)
            {
                // re-throw with full query context; clients see the SAI_AUTOMATON_EXPANSIONS_EXCEEDED failure
                // reason, this detailed message lands in the logs
                throw new AutomatonTermsExceededException(String.format(AutomatonQueries.EXPANSIONS_EXCEEDED_MESSAGE,
                                                                        exp.getPatternOperator(),
                                                                        indexContext.getColumnName(),
                                                                        e.maxVisitedTerms()),
                                                          e.maxVisitedTerms());
            }
        }
        throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression: " + exp));
    }

    /**
     * Serves an {@link Expression.Op#PHRASE} expression (opensearch-catchup W3-phrase, text-queries Area 2)
     * against this segment.
     * <p>
     * When the segment stores token positions ({@link PositionsReader#hasPositions}, i.e. it was written by a
     * compaction/full build of a {@code 'index_positions': 'true'} index at a phrase-capable format version),
     * the result is the exact positions-verified phrase intersection ({@link PhrasePostingList}): the distinct
     * phrase terms' posting lists are walked in lockstep with their sequential positions cursors and only rowIds
     * passing the token-adjacency check are produced.
     * <p>
     * When the segment does not store positions (memtable-flushed segments of a positions-enabled index, or
     * segments from pre-GA versions/option-off builds), the query is NOT failed: the segment gracefully degrades
     * to the plain intersection of the per-token posting lists, whose over-matches are rejected by the
     * {@code FilterTree} row post-filter ({@code Expression#isSatisfiedBy} re-analyzes the actual stored value
     * with positions) — the same correctness backstop the exact path is covered by.
     */
    private PostingList searchPhrasePostings(Expression exp, QueryContext context)
    {
        List<Expression.Value> tokens = exp.getPhraseTokens();
        int[] offsets = exp.getPhraseOffsets();
        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);

        // A single-token phrase is a plain exact token match: adjacency trivially holds wherever the token
        // occurs, so no positions are needed (this also keeps phrase('x') equivalent to `: 'x'`).
        if (tokens.size() == 1)
        {
            ByteComparable term = version.onDiskFormat().encodeForTrie(tokens.get(0).encoded, indexContext.getValidator());
            PostingList postings = reader.exactMatch(term, listener, context);
            return postings == null ? PostingList.EMPTY : postings;
        }

        // map the query tokens onto distinct terms (repeated phrase tokens share one posting/positions walk)
        Map<ByteBuffer, Integer> ordinalByTerm = new LinkedHashMap<>();
        int[] tokenTermOrdinals = new int[tokens.size()];
        for (int i = 0; i < tokens.size(); i++)
            tokenTermOrdinals[i] = ordinalByTerm.computeIfAbsent(tokens.get(i).encoded, k -> ordinalByTerm.size());
        int distinctTerms = ordinalByTerm.size();

        PositionsReader positionsReader = null;
        PostingList[] postingsPerTerm = new PostingList[distinctTerms];
        long[] postingsOffsets = new long[distinctTerms];
        try
        {
            positionsReader = PositionsReader.open(indexFiles, metadata);

            int ordinal = 0;
            for (ByteBuffer termBytes : ordinalByTerm.keySet())
            {
                ByteComparable term = version.onDiskFormat().encodeForTrie(termBytes, indexContext.getValidator());
                TermsReader.TermMatch match = reader.exactMatchWithOffset(term, listener, context);
                if (match == null)
                {
                    // a missing term makes the whole phrase unmatchable in this segment
                    FileUtils.closeQuietly(positionsReader);
                    for (PostingList opened : postingsPerTerm)
                        FileUtils.closeQuietly(opened);
                    return PostingList.EMPTY;
                }
                postingsPerTerm[ordinal] = match.postings;
                postingsOffsets[ordinal] = match.postingsOffset;
                ordinal++;
            }

            if (positionsReader == null)
            {
                // graceful per-segment fallback: token intersection only, the row post-filter verifies adjacency
                Map<ByteBuffer, PostingList> postingsByTerm = new LinkedHashMap<>();
                for (Map.Entry<ByteBuffer, Integer> entry : ordinalByTerm.entrySet())
                    postingsByTerm.put(entry.getKey(), postingsPerTerm[entry.getValue()]);
                return IntersectingPostingList.intersect(postingsByTerm);
            }

            PhrasePostingList.TermCursor[] cursors = new PhrasePostingList.TermCursor[distinctTerms];
            for (int i = 0; i < distinctTerms; i++)
                cursors[i] = new PhrasePostingList.TermCursor(postingsPerTerm[i], positionsReader.positionsForTerm(postingsOffsets[i]));
            return new PhrasePostingList(positionsReader, cursors, tokenTermOrdinals, offsets);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(positionsReader);
            for (PostingList opened : postingsPerTerm)
                FileUtils.closeQuietly(opened);
            throw Throwables.cleaned(t);
        }
    }

    /**
     * Automaton-driven term matching entry point (wildcard/regexp/fuzzy, see
     * {@link org.apache.cassandra.index.sai.utils.AutomatonQueries}): intersects the segment's terms dictionary
     * with the given byte-level automaton and returns the primary keys of the union of the posting lists of all
     * matching terms, using a fresh per-call budget of {@link AutomatonQueries#DEFAULT_MAX_VISITED_TERMS} visited
     * terms.
     * <p>
     * The CQL surface (non-prefix LIKE variants and the fuzzy/regexp/wildcard pseudo-functions,
     * opensearch-catchup W3-T8) reaches this engine through the {@code Expression.Op.AUTOMATON} branch of
     * {@code searchPosting}, which instead consumes the query's shared per-query budget
     * ({@code QueryContext#automatonExpansionsBudget()}, initialized from the configurable
     * {@link AutomatonQueries#maxAutomatonExpansions()} cap).
     *
     * @throws org.apache.cassandra.index.sai.utils.AutomatonTermsExceededException if the dictionary scan visits
     *         more terms than the cap
     */
    public KeyRangeIterator searchAutomaton(CompiledAutomaton automaton, QueryContext context) throws IOException
    {
        return searchAutomaton(automaton, AutomatonQueries.DEFAULT_MAX_VISITED_TERMS, context);
    }

    /**
     * Same as {@link #searchAutomaton(CompiledAutomaton, QueryContext)} with an explicit per-call cap on the
     * number of dictionary terms the intersection may visit.
     */
    public KeyRangeIterator searchAutomaton(CompiledAutomaton automaton, int maxVisitedTerms, QueryContext context) throws IOException
    {
        return toPrimaryKeyIterator(searchAutomatonPostings(automaton, new AutomatonQueries.ExpansionsBudget(maxVisitedTerms), context), context);
    }

    /**
     * Posting-list-level variant of {@link #searchAutomaton(CompiledAutomaton, QueryContext)}, returning the union
     * of the posting lists of all terms in this segment matching the automaton (consistent with what
     * {@code searchPosting} returns for {@code Expression.Op.RANGE}). The scan consumes the given visited-terms
     * budget; the CQL query path passes the query's shared budget ({@code QueryContext#automatonExpansionsBudget()}),
     * so the configured expansions cap bounds the whole query, not each segment.
     */
    public PostingList searchAutomatonPostings(CompiledAutomaton automaton, AutomatonQueries.ExpansionsBudget budget, QueryContext context)
    {
        // Automaton intersection runs directly over the stored term bytes, which only line up with the raw value
        // bytes for non-composite literal types (see OnDiskFormat#encodeForTrie).
        if (!indexContext.isLiteral() || TypeUtil.isComposite(indexContext.getValidator()))
            throw new IllegalStateException(indexContext.logMessage("Automaton matching is only supported on non-composite literal indexes"));

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        return reader.intersect(automaton, budget, listener, context);
    }

    /**
     * @return true if the given range expression on a non-composite literal index has at least one exclusive
     * bound, in which case the terms matched by the trie scan must be post-filtered by the expression.
     */
    private boolean literalRangeRequiresFiltering(Expression exp)
    {
        return indexContext.isLiteral()
               && !TypeUtil.isComposite(indexContext.getValidator())
               && (exp.lower != null && !exp.lower.inclusive || exp.upper != null && !exp.upper.inclusive);
    }

    private Cell<?> readColumn(SSTableReader sstable, PrimaryKey primaryKey)
    {
        var dk = primaryKey.partitionKey();
        var slices = Slices.with(indexContext.comparator(), Slice.make(primaryKey.clustering()));
        try (var rowIterator = sstable.rowIterator(dk, slices, columnFilter, false, SSTableReadsListener.NOOP_LISTENER))
        {
            // primaryKey might not belong to this sstable, thus the iterator will be empty
            if (rowIterator.isEmpty())
                return null;
            var unfiltered = rowIterator.next();
            assert unfiltered.isRow() : unfiltered;
            Row row = (Row) unfiltered;
            return row.getCell(indexContext.getDefinition());
        }
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, int limit) throws IOException
    {
        if (!orderer.isBM25())
        {
            var iter = new RowIdWithTermsIterator(reader.allTerms(orderer.isAscending()));
            return toMetaSortedIterator(iter, queryContext);
        }
        if (docLengthsMeta == null)
        {
            throw new FeatureNeedsIndexRebuildException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      indexContext.getIndexName()));
        }

        // find documents that match each term
        var queryTerms = orderer.getQueryTerms();
        var postingLists = queryTerms.stream()
                                     .collect(Collectors.toMap(Function.identity(), term ->
        {
            var encodedTerm = version.onDiskFormat().encodeForTrie(term, indexContext.getValidator());
            var listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
            var postings = reader.exactMatch(encodedTerm, listener, queryContext);
            return postings == null ? PostingList.EMPTY : postings;
        }));

        var pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
        var merged = IntersectingPostingList.intersect(postingLists);
        var docLengthsReader = new DocLengthsReader(docLengths, docLengthsMeta, version);

        // Wrap the iterator with resource management
        var it = new AbstractIterator<BM25Utils.DocTF>() { // Anonymous class extends AbstractIterator
            private boolean closed;

            @Override
            protected BM25Utils.DocTF computeNext()
            {
                try
                {
                    int rowId = merged.nextPosting();
                    if (rowId == PostingList.END_OF_STREAM)
                        return endOfData();
                    // Reads from disk.
                    int docLength = docLengthsReader.get(rowId); // segment-local rowid
                    // We defer creating the primary key because it reads the token from disk, which is only needed
                    // for the top rows just before they are materialized from disk, so we wait until after scoring
                    // and sorting to read the token.
                    return new LazyDocTF(pkm, segmentRowIdOffset + rowId, docLength, merged.frequencies());
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public void close()
            {
                if (closed) return;
                closed = true;
                FileUtils.closeQuietly(pkm, merged, docLengthsReader);
            }
        };
        return BM25Utils.computeScores(it,
                                       queryTerms,
                                       orderer.bm25stats,
                                       indexContext,
                                       sstable.descriptor.id,
                                       metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT);
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader reader, QueryContext queryContext, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        if (!orderer.isBM25())
            return super.orderResultsBy(reader, queryContext, keys, orderer, limit);
        
        if (docLengthsMeta == null)
        {
            throw new InvalidRequestException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                            indexContext.getIndexName()));
        }

        var queryTerms = orderer.getQueryTerms();
        var analyzer = indexContext.getAnalyzerFactory().create();
        var it = keys.stream()
                     .map(pk -> EagerDocTF.createFromDocument(pk, readColumn(sstable, pk), analyzer, queryTerms))
                     .filter(Objects::nonNull)
                     .iterator();
        return BM25Utils.computeScores(CloseableIterator.wrap(it),
                                       queryTerms,
                                       orderer.bm25stats,
                                       indexContext,
                                       sstable.descriptor.id,
                                       metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT);
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("indexContext", indexContext)
                          .toString();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(reader, docLengths);
    }

    /**
     * An iterator that iterates over a source
     */
    private static class RowIdWithTermsIterator extends AbstractIterator<RowIdWithByteComparable>
    {
        private final TermsIterator source;
        private PostingList currentPostingList = PostingList.EMPTY;
        private ByteComparable currentTerm = null;

        RowIdWithTermsIterator(TermsIterator source)
        {
            this.source = source;
        }

        @Override
        protected RowIdWithByteComparable computeNext()
        {
            try
            {
                while (true)
                {
                    long nextPosting = currentPostingList.nextPosting();
                    if (nextPosting != END_OF_STREAM)
                        return new RowIdWithByteComparable(Math.toIntExact(nextPosting), currentTerm);

                    if (!source.hasNext())
                        return endOfData();

                    currentTerm = source.next();
                    FileUtils.closeQuietly(currentPostingList);
                    currentPostingList = source.postings();
                }
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(source, currentPostingList);
        }
    }

    /**
     * A {@link BM25Utils.DocTF} that is lazy in that it does not create the {@link PrimaryKey} until it is required.
     */
    private static class LazyDocTF implements BM25Utils.DocTF
    {
        private final PrimaryKeyMap pkm;
        private final long sstableRowId;
        private final int docLength;
        private final Map<ByteBuffer, Integer> frequencies;

        LazyDocTF(PrimaryKeyMap pkm, long sstableRowId, int docLength, Map<ByteBuffer, Integer> frequencies)
        {
            this.pkm = pkm;
            this.sstableRowId = sstableRowId;
            this.docLength = docLength;
            this.frequencies = frequencies;
        }

        @Override
        public int getTermFrequency(ByteBuffer term)
        {
            return frequencies.getOrDefault(term, 0);
        }

        @Override
        public int termCount()
        {
            return docLength;
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, Memtable source, float score)
        {
            // Only sstables use this class, so this should never be called
            throw new UnsupportedOperationException();
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, SSTableId<?> source, float score)
        {
            // We can eagerly get the token now, even though it might not technically be required until we know
            // we have the best score. (Perhaps this should be lazy too?)
            // BM25 scores are exact.
            return new PrimaryKeyWithScore(context, source, pkm.primaryKeyFromRowId(sstableRowId), score, false);
        }
    }
}
