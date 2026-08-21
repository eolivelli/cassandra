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

package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.LuceneClassNameAndArgs;
import org.apache.cassandra.index.sai.analyzer.LuceneCustomAnalyzerConfig;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Planner-level rewrite of infix pattern matching over an n-gram sibling index (opensearch-catchup PERF-FU6,
 * PERF-FOLLOWUPS.md FU-6; no on-disk format change).
 * <p>
 * A leading-wildcard pattern ({@code LIKE '%x%'}, {@code LIKE 'a%b'}, {@code col : wildcard('*x*')}) compiles to
 * an automaton whose dictionary intersection cannot skip anything (a leading {@code .*} never rejects a prefix),
 * so even with the FU-1 seek-skipping walk the scan is linear in the terms dictionary. When the same column ALSO
 * carries a queryable SAI index whose {@code index_analyzer} is an {@code ngram} tokenizer, the pattern's literal
 * runs (the segments between wildcards) can instead be analyzed <em>with the sibling index's own analyzer</em>
 * (gram length and normalization match the stored grams by construction) and the gram postings intersected as
 * the candidate set - OpenSearch's {@code wildcard} field type strategy, expressed over an ordinary sibling
 * index. The pattern expression itself stays in the query as the row post-filter
 * ({@link Expression.Routing#FILTER_ONLY}), so the correctness backbone is unchanged: gram candidates are a
 * superset of the true matches, and {@code Operator#isSatisfiedBy} / the {@link FilterTree} automaton
 * re-evaluation removes the false positives.
 *
 * <h2>Why false negatives are impossible (the safety argument)</h2>
 * A false negative would be a row whose value matches the pattern but is missing from the gram-intersection
 * candidate set. The rewrite only fires under the {@link #eligibleSibling} restrictions, under which:
 * <ol>
 *   <li><b>Every required gram of a matching value is stored.</b> A value matching the pattern contains every
 *       literal run as a contiguous substring. The sibling's tokenizer is required to be the pure {@code ngram}
 *       tokenizer with no char filters, which emits every window of {@code minGramSize..maxGramSize} code points
 *       of the whole value, so every gram of every literal run (the query-side analysis of the run with the very
 *       same analyzer) is also emitted for the value. Token filters are restricted to stateless per-token
 *       mappings ({@code lowercase}, {@code asciifolding}): applied to the identical gram content on both sides
 *       they produce the identical result, so a query-side gram that survives the filter chain is exactly a
 *       stored gram of the value (and a gram the chain drops is dropped from the query side too, merely weakening
 *       the candidate filter). Stateful or cross-token filters (e.g. {@code ngram}-as-filter over another
 *       tokenizer, {@code shingle}, token-count limits, {@code edgengram} which drops interior grams) are not
 *       whitelisted, as they break this per-token symmetry.</li>
 *   <li><b>The sibling cannot have silently dropped the grams of an indexed row.</b> The analyzed write path is
 *       all-or-nothing ({@code ByteLimitedMaterializer}: when the cumulative gram bytes of one value reach the
 *       sibling's {@code max_term_size}, the value contributes NO grams), and while regular writes are rejected
 *       up front ({@code IndexContext#validate}), initial builds and streamed data materialize silently - so a
 *       value could be present in the primary index yet absent from every gram posting. The rewrite therefore
 *       requires {@code sibling.maxTermSize > 4 * primary.maxTermSize * sum(minGramSize..maxGramSize)}: a value
 *       the primary indexed has at most {@code primary.maxTermSize} bytes, each of its bytes appears in at most
 *       {@code g} grams of size {@code g}, and the whitelisted per-code-point filters can grow a gram by at most
 *       4x in UTF-8 bytes, so the cumulative gram bytes provably stay under the sibling's cap and no drop can
 *       have occurred. Values too large for the <em>primary</em> index are invisible to the automaton path,
 *       while their (small, per-gram-validated) grams may still be indexed by the sibling: for such oversize
 *       values the gram path can return strictly MORE true matches than the automaton path it replaces - a
 *       superset of the automaton path's results and a subset of the ground truth, never a false negative
 *       relative to either.</li>
 *   <li><b>Normalization cannot hide matches.</b> The rewrite requires the primary index to be non-analyzed
 *       (raw, case-sensitive pattern semantics; {@code wildcard()} only exists on non-analyzed indexes, and LIKE
 *       on a normalizing index has case-insensitive semantics that a differently-normalized sibling could break,
 *       so those keep the automaton path). If the sibling lowercases, the literal runs are lowercased by the
 *       same analyzer, and lowercasing both the value's grams and the query's grams preserves the containment of
 *       (1) - candidates can only grow (values differing in case share grams), and the case-sensitive post-filter
 *       removes them.</li>
 *   <li><b>Visibility matches the primary path.</b> The sibling must be queryable on this node (its initial
 *       build completed, so every sstable of the queried view carries it), its memtable index receives the same
 *       writes as the primary's, and stale gram postings (overwrites/deletes) only ever ADD candidates, which the
 *       reconciled-row post-filter rejects.</li>
 * </ol>
 * Anything outside these restrictions (no sibling, unqueryable sibling, excluded by index hints, non-whitelisted
 * analyzer shape, insufficient {@code max_term_size} headroom, no literal run long enough to produce a gram)
 * falls back to the untouched FU-1 automaton path. {@code fuzzy}/{@code regexp} are out of scope (their
 * automatons are not substring-decomposable).
 */
public final class NgramSiblingRewrite
{
    /**
     * Leading-literal length (in chars) at or above which an anchored LIKE pattern is left to the automaton
     * seek-skipping path instead of the ngram sibling rewrite (see {@link #tryRewrite}). Heuristic, pending a
     * cost model based on prefix selectivity.
     */
    static final int MIN_AUTOMATON_PRUNING_PREFIX_CHARS = 4;

    /** Token filters that are provably safe per-token content mappings (see the class javadoc, point 1). */
    private static final Set<String> SAFE_TOKEN_FILTERS = Set.of("lowercase", "asciifolding");

    /**
     * Worst-case growth factor of a gram's UTF-8 byte length through the whitelisted per-code-point token
     * filters (a 1-byte code point can lowercase/fold to at most a handful of ASCII/2-byte code points; 4x is a
     * safe over-approximation used by the {@code max_term_size} headroom check).
     */
    private static final int FILTER_BYTE_GROWTH_FACTOR = 4;

    private NgramSiblingRewrite()
    {
    }

    /**
     * Whether the operator is a pattern shape the rewrite may serve: the automaton-scan pattern operators whose
     * dictionary intersection degenerates to a linear scan. {@code LIKE_PREFIX} keeps its bounded trie range,
     * {@code LIKE_SUFFIX} keeps the automaton path (kept minimal on purpose; it is an easy follow-up), and
     * {@code fuzzy}/{@code regexp} are out of scope.
     */
    public static boolean applies(Operator operator)
    {
        return operator == Operator.LIKE_CONTAINS
               || operator == Operator.LIKE_MATCHES
               || operator == Operator.WILDCARD;
    }

    /**
     * Attempts the rewrite of the given pattern expression: resolves an eligible ngram sibling index of the
     * column, extracts the pattern's literal runs, analyzes them with the sibling's own index analyzer and
     * returns one {@link Expression.Routing#PLAN_ONLY} gram-match expression per (deduplicated) gram, to be
     * intersected by the enclosing AND (exactly like the multi-token {@code :} match machinery).
     *
     * @return the gram expressions, or {@code null} when the rewrite is not eligible (the caller keeps the
     *         untouched automaton path)
     */
    @Nullable
    public static List<Expression> tryRewrite(QueryController controller, RowFilter.Expression e, IndexContext primary)
    {
        if (!applies(e.operator()))
            return null;

        // The primary must be a real, non-analyzed index: wildcard() only exists on non-analyzed indexes, and
        // LIKE on a normalizing (e.g. case-insensitive) index has normalized match semantics that a
        // differently-normalized sibling cannot be proven to preserve (see the class javadoc, point 3).
        if (primary == null || !primary.isIndexed() || primary.isAnalyzed())
            return null;

        String pattern;
        try
        {
            pattern = StandardCharsets.UTF_8.newDecoder().decode(e.getIndexValue().duplicate()).toString();
        }
        catch (Exception ex)
        {
            return null; // not valid UTF-8: leave it to the automaton path's own validation
        }

        // Only fire where the automaton scan cannot skip. LIKE_CONTAINS is always any-string-leading. A
        // wildcard() pattern without a leading wildcard keeps the FU-1 seek-skipping path, which prunes by
        // prefix. LIKE_MATCHES patterns are NEVER any-string-leading (LikeRestriction#makeSpecific classifies
        // the %-anchored shapes as PREFIX/SUFFIX/CONTAINS), so their automaton always starts with a literal
        // segment the seek-skipping walk prunes by: rewrite only when that leading segment is too short to
        // prune effectively, and never for fully literal patterns (an exact-term probe). The length cutoff is
        // a heuristic pending cost-based selection: short shared prefixes (e.g. a 'sku' catalog prefix on
        // every row) prune poorly, while a longer prefix typically narrows the dictionary walk to a handful
        // of terms that beat a multi-gram postings intersection.
        if (e.operator() == Operator.WILDCARD
            && !(pattern.startsWith("*") || pattern.startsWith("?")))
            return null;
        if (e.operator() == Operator.LIKE_MATCHES)
        {
            int firstWildcard = pattern.indexOf('%');
            if (firstWildcard < 0)
                return null; // fully literal: the automaton path is an exact-term probe
            if (firstWildcard >= MIN_AUTOMATON_PRUNING_PREFIX_CHARS)
                return null; // selective leading prefix: the seek-skipping walk wins
        }

        IndexContext sibling = controller.ngramSiblingContextFor(e.column(), primary);
        if (sibling == null)
            return null;

        // Analyze every literal run with the sibling's own INDEX analyzer (not its query_analyzer: the stored
        // grams were produced by the index analyzer, and ngram indexes typically configure a non-tokenizing
        // query_analyzer for ':' matches). Runs shorter than minGramSize produce no grams; per run only the
        // longest produced grams are kept (any subset of the produced grams is a sound candidate filter, and the
        // longest grams are the most selective), then deduplicated across runs.
        LinkedHashSet<ByteBuffer> grams = new LinkedHashSet<>();
        for (String run : literalRuns(e.operator(), pattern))
        {
            List<ByteBuffer> tokens = new ArrayList<>();
            AbstractAnalyzer analyzer = sibling.getAnalyzerFactory().create();
            try
            {
                analyzer.reset(ByteBuffer.wrap(run.getBytes(StandardCharsets.UTF_8)));
                while (analyzer.hasNext())
                    tokens.add(ByteBufferUtil.clone(analyzer.next()));
            }
            finally
            {
                analyzer.end();
            }
            grams.addAll(longestOf(tokens));
        }

        if (grams.isEmpty())
            return null; // no literal run long enough for a single gram: fall back to the automaton path

        List<Expression> expressions = new ArrayList<>(grams.size());
        for (ByteBuffer gram : grams)
            expressions.add(new Expression(sibling).add(Operator.ANALYZER_MATCHES, gram)
                                                   .routing(Expression.Routing.PLAN_ONLY));
        return expressions;
    }

    /**
     * Whether the given analyzed index is an eligible gram candidate generator for values the primary index can
     * hold: the pure {@code ngram} tokenizer with no char filters and only whitelisted token filters, with enough
     * {@code max_term_size} headroom that the grams of a primary-indexed value can never have been dropped by the
     * all-or-nothing analyzed write path (see the class javadoc, points 1 and 2).
     */
    static boolean eligibleSibling(IndexContext primary, IndexContext sibling)
    {
        LuceneCustomAnalyzerConfig config = sibling.getAnalyzerFactory().luceneAnalyzerConfig();
        if (config == null || !config.getCharFilters().isEmpty())
            return false;

        LuceneClassNameAndArgs tokenizer = config.getTokenizer();
        if (tokenizer == null || tokenizer.getName() == null || !"ngram".equalsIgnoreCase(tokenizer.getName()))
            return false;

        for (LuceneClassNameAndArgs filter : config.getFilters())
        {
            if (filter.getName() == null || !SAFE_TOKEN_FILTERS.contains(filter.getName().toLowerCase(Locale.ROOT)))
                return false;
        }

        // JSONAnalyzerParser fills the branch defaults (3/7) into the args at parse time and (since PERF-FU6's
        // review round) passes Lucene DEFENSIVE COPIES of the args - Lucene factory constructors consume their
        // maps, which used to leave the parsed model's args empty here. FAIL CLOSED if the sizes are not
        // observable: assuming any gram shape would corrupt the headroom bound below, and an unknown bound is an
        // unknown false-negative risk.
        Map<String, String> args = tokenizer.getArgs();
        if (!args.containsKey("minGramSize") || !args.containsKey("maxGramSize"))
            return false;
        long minGram, maxGram;
        try
        {
            minGram = Long.parseLong(args.get("minGramSize"));
            maxGram = Long.parseLong(args.get("maxGramSize"));
        }
        catch (NumberFormatException ex)
        {
            return false;
        }
        if (minGram <= 0 || maxGram < minGram)
            return false;

        // Headroom check: cumulative gram bytes of a value of B bytes are at most B * sum(minGram..maxGram)
        // before token filters (each byte is covered by at most g grams of size g), times the filters' bounded
        // UTF-8 growth. If that provably stays under the sibling's cap for every value the primary can hold
        // (B <= primary.maxTermSize), ByteLimitedMaterializer can never have returned the all-or-nothing EMPTY
        // for an indexed row. Computed overflow-checked and FAIL CLOSED: absurd-but-creatable gram configs
        // (e.g. maxGramSize in the tens of millions) push the product past Long.MAX_VALUE, and a silent
        // wrap-around to negative would grant eligibility to a sibling that provably CAN have dropped grams -
        // exactly the false-negative risk this bound exists to rule out. A bound too large to represent is a
        // fortiori larger than any real max_term_size, so overflow means ineligible.
        try
        {
            long gramSizeSum = Math.multiplyExact(Math.addExact(minGram, maxGram),
                                                  Math.addExact(Math.subtractExact(maxGram, minGram), 1)) / 2;
            long worstCumulativeGramBytes = Math.multiplyExact(Math.multiplyExact((long) FILTER_BYTE_GROWTH_FACTOR,
                                                                                  primary.getMaxTermSize()),
                                                               gramSizeSum);
            return sibling.getMaxTermSize() > worstCumulativeGramBytes;
        }
        catch (ArithmeticException overflow)
        {
            return false;
        }
    }

    /**
     * Extracts the pattern's literal runs: the maximal wildcard-free segments, in pattern order.
     * <ul>
     *   <li>{@code LIKE_CONTAINS}: the value is the already-trimmed infix and is entirely literal (embedded
     *       {@code %} and {@code _} are literal characters in the trimmed value, see
     *       {@code AutomatonQueries#containsAutomaton});</li>
     *   <li>{@code LIKE_MATCHES}: the value is the whole pattern; {@code %} is the only wildcard and {@code _}
     *       is literal (see {@code AutomatonQueries#fromLikePattern});</li>
     *   <li>{@code WILDCARD}: Lucene wildcard syntax; {@code *} and {@code ?} are wildcards and {@code \}
     *       escapes the next character. A run boundary at {@code ?} is safe: the runs around it are still all
     *       required substrings of any match.</li>
     * </ul>
     */
    static List<String> literalRuns(Operator operator, String pattern)
    {
        List<String> runs = new ArrayList<>();
        switch (operator)
        {
            case LIKE_CONTAINS:
                if (!pattern.isEmpty())
                    runs.add(pattern);
                break;
            case LIKE_MATCHES:
                for (String segment : pattern.split("%", -1))
                    if (!segment.isEmpty())
                        runs.add(segment);
                break;
            case WILDCARD:
                StringBuilder run = new StringBuilder();
                for (int i = 0; i < pattern.length(); )
                {
                    int cp = pattern.codePointAt(i);
                    i += Character.charCount(cp);
                    if (cp == '*' || cp == '?')
                    {
                        if (run.length() > 0)
                            runs.add(run.toString());
                        run.setLength(0);
                    }
                    else if (cp == '\\' && i < pattern.length())
                    {
                        int escaped = pattern.codePointAt(i);
                        i += Character.charCount(escaped);
                        run.appendCodePoint(escaped);
                    }
                    else
                    {
                        run.appendCodePoint(cp);
                    }
                }
                if (run.length() > 0)
                    runs.add(run.toString());
                break;
            default:
                throw new AssertionError("Not a rewritable pattern operator: " + operator);
        }
        return runs;
    }

    /**
     * Keeps only the tokens of the greatest code point length: the ngram analyzer emits every gram size in
     * {@code minGramSize..maxGramSize}, the shorter sizes are implied by the longer ones, and any subset of the
     * produced grams is a sound candidate filter (see {@link #tryRewrite}).
     */
    private static List<ByteBuffer> longestOf(List<ByteBuffer> tokens)
    {
        int maxLength = 0;
        int[] lengths = new int[tokens.size()];
        for (int i = 0; i < tokens.size(); i++)
        {
            String token = StandardCharsets.UTF_8.decode(tokens.get(i).duplicate()).toString();
            lengths[i] = token.codePointCount(0, token.length());
            maxLength = Math.max(maxLength, lengths[i]);
        }
        List<ByteBuffer> longest = new ArrayList<>();
        for (int i = 0; i < tokens.size(); i++)
            if (lengths[i] == maxLength)
                longest.add(tokens.get(i));
        return longest;
    }
}
