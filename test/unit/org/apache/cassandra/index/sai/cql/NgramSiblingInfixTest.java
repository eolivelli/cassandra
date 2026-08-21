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

package org.apache.cassandra.index.sai.cql;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.plan.NgramSiblingRewrite;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Tests the ngram-sibling-accelerated infix pattern matching (opensearch-catchup PERF-FU6,
 * {@link NgramSiblingRewrite}): with an ngram-analyzed sibling SAI index on the same column, infix
 * {@code LIKE}/{@code wildcard()} queries must return exactly the same rows as without the sibling (and as
 * client-side brute force ≡ {@code ALLOW FILTERING}) while the primary index's terms dictionary is no longer
 * range-scanned; ineligible configurations must transparently keep the automaton path.
 */
public class NgramSiblingInfixTest extends SAITester
{
    private static final long SEED = System.nanoTime();
    private final Random random = new Random(SEED);

    /**
     * Trigram sibling with enough max_term_size headroom for the rewrite's no-dropped-grams guarantee
     * (primary cap 8KiB x sum(3..3) x 4 = 96KiB &lt; 200KiB), the shape FU-6 targets.
     */
    private static final String ELIGIBLE_SIBLING_OPTIONS =
        "{'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\",\"args\":{\"minGramSize\":\"3\",\"maxGramSize\":\"3\"}}}', " +
        "'max_term_size': '200KiB'}";

    // ---------------------------------------------------------------------------------------------------------
    // Ground truth, independent of both the index paths and the Operator post-filters.
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Reference implementation of CQL LIKE semantics as classified by {@code LikeRestriction#makeSpecific}:
     * a leading/trailing {@code %} selects suffix/prefix/contains matching with the trimmed remainder taken
     * LITERALLY (embedded {@code %} included), while a pattern with neither becomes {@code LIKE_MATCHES} where
     * every {@code %} is an any-string wildcard. {@code _} is always a literal character.
     */
    private static boolean cqlLikeMatches(String value, String pattern)
    {
        boolean starts = pattern.startsWith("%");
        boolean ends = pattern.endsWith("%");
        if (starts && ends)
            return value.contains(pattern.substring(1, pattern.length() - 1));
        if (ends)
            return value.startsWith(pattern.substring(0, pattern.length() - 1));
        if (starts)
            return value.endsWith(pattern.substring(1));
        String[] segments = pattern.split("%", -1);
        StringBuilder regex = new StringBuilder();
        for (int i = 0; i < segments.length; i++)
        {
            if (i > 0)
                regex.append(".*");
            regex.append(Pattern.quote(segments[i]));
        }
        return Pattern.compile(regex.toString(), Pattern.DOTALL).matcher(value).matches();
    }

    /** Reference implementation of Lucene wildcard semantics: '*' any string, '?' single code point. */
    private static boolean wildcardMatches(String value, String pattern)
    {
        StringBuilder regex = new StringBuilder();
        StringBuilder literal = new StringBuilder();
        for (int i = 0; i < pattern.length(); )
        {
            int cp = pattern.codePointAt(i);
            if (cp == '*' || cp == '?')
            {
                if (literal.length() > 0)
                {
                    regex.append(Pattern.quote(literal.toString()));
                    literal.setLength(0);
                }
                regex.append(cp == '*' ? ".*" : ".");
            }
            else
            {
                literal.appendCodePoint(cp);
            }
            i += Character.charCount(cp);
        }
        if (literal.length() > 0)
            regex.append(Pattern.quote(literal.toString()));
        return Pattern.compile(regex.toString(), Pattern.DOTALL).matcher(value).matches();
    }

    private Set<Integer> keysOf(UntypedResultSet result)
    {
        Set<Integer> keys = new TreeSet<>();
        for (UntypedResultSet.Row row : result)
            keys.add(row.getInt("pk"));
        return keys;
    }

    private static Set<Integer> expected(Map<Integer, String> rows, Predicate<String> predicate)
    {
        Set<Integer> keys = new TreeSet<>();
        for (Map.Entry<Integer, String> entry : rows.entrySet())
            if (predicate.test(entry.getValue()))
                keys.add(entry.getKey());
        return keys;
    }

    // ---------------------------------------------------------------------------------------------------------
    // Equivalence with and without the sibling, across the memtable/flushed/compacted matrix.
    // ---------------------------------------------------------------------------------------------------------

    /**
     * The core FU-6 acceptance: a randomized sku-like corpus with overwrites and deletes, exercised over
     * memtable-only, flushed, multi-sstable and compacted layouts. Every infix/mixed LIKE and wildcard shape
     * must return the ground-truth rows both before the ngram sibling exists (automaton path) and after it is
     * created (gram-intersection path), i.e. the sibling must be invisible in the results.
     */
    @Test
    public void testEquivalenceWithAndWithoutSibling() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        Map<Integer, String> rows = new HashMap<>();
        int pk = 0;
        // first sstable/memtable generation
        for (; pk < 120; pk++)
            insert(rows, pk, randomSku(pk));
        flush();
        // second generation with overwrites of the first
        for (int i = 0; i < 40; i++)
        {
            int target = random.nextInt(120);
            insert(rows, target, randomSku(1000 + target));
        }
        // deletes across generations
        for (int i = 0; i < 20; i++)
        {
            int target = random.nextInt(120);
            execute("DELETE FROM %s WHERE pk = ?", target);
            rows.remove(target);
        }
        flush();
        // memtable-only tail
        for (; pk < 160; pk++)
            insert(rows, pk, randomSku(pk));

        String[] likePatterns = { "%c042-%", "%c04%", "%-x%", "sku%042-%x", "sku-c%2-x%9", "%zzz-nope%", "%-x-9" };
        String[] wildcardPatterns = { "*c042-*", "*c04*", "*-x*9*", "?ku-c042*", "*zzz-nope*" };

        // 1) no sibling: automaton path is the baseline
        Map<String, Set<Integer>> withoutSibling = runAll(likePatterns, wildcardPatterns);
        assertGroundTruth(rows, likePatterns, wildcardPatterns, withoutSibling, "without sibling");

        // 2) with the sibling (memtable + flushed + compacted layouts): identical results either way
        createIndex("CREATE CUSTOM INDEX ngram_sibling ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    ELIGIBLE_SIBLING_OPTIONS);

        Map<String, Set<Integer>> withSibling = runAll(likePatterns, wildcardPatterns);
        assertEquals("with vs without sibling (mixed memtable/sstables), seed=" + SEED, withoutSibling, withSibling);

        flush();
        assertEquals("with vs without sibling (flushed), seed=" + SEED,
                     withoutSibling, runAll(likePatterns, wildcardPatterns));

        compact();
        assertEquals("with vs without sibling (compacted), seed=" + SEED,
                     withoutSibling, runAll(likePatterns, wildcardPatterns));

        // 3) further writes after both indexes exist (both memtable indexes populated), incl. overwrite+delete
        insert(rows, 500, "sku-c042-fresh");
        insert(rows, 501, "sku-c999-fresh");
        insert(rows, 501, "sku-c042-overwritten");
        execute("DELETE FROM %s WHERE pk = ?", 500);
        rows.remove(500);
        assertGroundTruth(rows, likePatterns, wildcardPatterns, runAll(likePatterns, wildcardPatterns),
                          "after post-sibling writes");
    }

    private void insert(Map<Integer, String> rows, int pk, String value)
    {
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, value);
        rows.put(pk, value);
    }

    private String randomSku(int i)
    {
        return String.format("sku-c%03d-x%s-%d", i % 200, random.nextInt(10) == 0 ? "c042-" : "y", random.nextInt(1000));
    }

    private Map<String, Set<Integer>> runAll(String[] likePatterns, String[] wildcardPatterns)
    {
        Map<String, Set<Integer>> results = new HashMap<>();
        for (String pattern : likePatterns)
            results.put("LIKE " + pattern, keysOf(execute("SELECT pk FROM %s WHERE v LIKE ?", pattern)));
        for (String pattern : wildcardPatterns)
            results.put("wildcard " + pattern, keysOf(execute("SELECT pk FROM %s WHERE v : wildcard(?)", pattern)));
        return results;
    }

    private void assertGroundTruth(Map<Integer, String> rows,
                                   String[] likePatterns,
                                   String[] wildcardPatterns,
                                   Map<String, Set<Integer>> actual,
                                   String label)
    {
        for (String pattern : likePatterns)
            assertEquals(label + ": LIKE '" + pattern + "', seed=" + SEED,
                         expected(rows, v -> cqlLikeMatches(v, pattern)), actual.get("LIKE " + pattern));
        for (String pattern : wildcardPatterns)
            assertEquals(label + ": wildcard('" + pattern + "'), seed=" + SEED,
                         expected(rows, v -> wildcardMatches(v, pattern)), actual.get("wildcard " + pattern));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Pinning: with the sibling, the primary terms dictionary is NOT range-scanned.
    // ---------------------------------------------------------------------------------------------------------

    /**
     * The automaton expansions budget counts every term the primary dictionary scan visits, and a
     * leading-wildcard pattern visits all of them. With the budget clamped below the term count, the automaton
     * path MUST fail - so a success with correct rows proves the candidate generation came from the sibling's
     * gram postings and the primary dictionary was never scanned (visited terms ~ 0). Ineligible shapes (no
     * gram-producing literal run) must keep failing, pinning the fallback.
     */
    /**
     * Regression test (review round 2, n12): the FILTER_ONLY pattern post-filter of a rewritten infix query
     * contributes no index scan, so it must not count towards the sai_sstable_indexes_per_query guardrail —
     * with a fail threshold equal to the sibling's sstable count (1), the rewritten query must pass (counting
     * the unscanned primary too would make it 2 and abort).
     */
    @Test
    public void testRewrittenQueryCountsOnlyScannedIndexes()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ngram_guardrail_pin ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    ELIGIBLE_SIBLING_OPTIONS);
        for (int pk = 0; pk < 8; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("sku-c%03d-x", pk));
        flush();

        int warnBefore = Guardrails.instance.getSaiSSTableIndexesPerQueryWarnThreshold();
        int failBefore = Guardrails.instance.getSaiSSTableIndexesPerQueryFailThreshold();
        Guardrails.instance.setSaiSSTableIndexesPerQueryThreshold(1, 1);
        try
        {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c004-%%'"), row(4));
        }
        finally
        {
            Guardrails.instance.setSaiSSTableIndexesPerQueryThreshold(warnBefore, failBefore);
        }
    }

    @Test
    public void testPrimaryDictionaryNotScannedWithSibling()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        for (int pk = 0; pk < 64; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("sku-c%03d-x", pk));
        flush();

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("4");
        try
        {
            // baseline: without the sibling, the infix scan visits every term and trips the tiny budget
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v : wildcard('*c042-*')"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());

            createIndex("CREATE CUSTOM INDEX ngram_pin ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                        ELIGIBLE_SIBLING_OPTIONS);

            // with the sibling the same queries succeed with the exact rows: the primary dictionary was not
            // scanned (or the 4-term budget would have tripped), across sstable and memtable content
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"), row(42));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('*c042-*')"), row(42));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'sku%%c042%%x'"), row(42));
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 500, "memtable-c042-row");
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"), row(42), row(500));

            // fallback pin: a literal run shorter than the min gram size (3) produces no gram, so the rewrite
            // must decline and the automaton path (and its budget failure) must be back
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%-x%%'"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());

            // fuzzy/regexp are out of scope: still automaton-served
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v : regexp('.*c042.*')"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());

            // prefix-only wildcard keeps the (prunable) automaton path: with the tiny budget it still succeeds
            // because the FU-1 seek-skipping prunes by prefix, proving the rewrite correctly did not fire
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('sku-c042-?')"), row(42));

            // Regression tests (review round 2, M18): LIKE_MATCHES is never any-string-leading, so a pattern
            // with a selective leading literal (>= MIN_AUTOMATON_PRUNING_PREFIX_CHARS) must keep the prunable
            // automaton path — succeeding under the tiny budget proves the gram rewrite did not fire and the
            // seek-skipping walk pruned by the prefix
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'sku-c042%%x'"), row(42));
            // ... and a fully literal LIKE (no wildcard at all) is an exact-term probe, never gram-served
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'sku-c042-x'"), row(42));
        }
        finally
        {
            restoreExpansionsCap(previous);
        }
    }

    /**
     * Ineligible sibling configurations must not be used as candidate generators: without the
     * {@code max_term_size} headroom that rules out silently dropped grams, the rewrite must keep the automaton
     * path (pinned by the same clamped-budget failure as above).
     */
    @Test
    public void testSiblingWithoutTermSizeHeadroomIsNotUsed()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        // default max_term_size (8KiB analyzed) cannot rule out all-or-nothing gram drops for values up to the
        // primary's 8KiB cap: ineligible
        createIndex("CREATE CUSTOM INDEX ngram_small ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    "{'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\",\"args\":{\"minGramSize\":\"3\",\"maxGramSize\":\"3\"}}}'}");

        for (int pk = 0; pk < 64; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("sku-c%03d-x", pk));
        flush();

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("4");
        try
        {
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());
        }
        finally
        {
            restoreExpansionsCap(previous);
        }

        // and without the budget clamp the query works (automaton path), sibling or not
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"), row(42));
    }

    /**
     * Headroom math with the branch-default gram sizes (3..7, applied by JSONAnalyzerParser when the ngram args
     * are omitted): sum(3..7) = 25, so the required headroom is 4 x 8KiB (primary cap) x 25 = 800KiB. A 150KiB
     * cap sits between the sum(1..2) = 3 bound (96KiB) that a drained-args bug would compute and the real
     * bound - regression test for the PERF-FU6 review fix (Lucene factory constructors consume the parsed args
     * map; the parser must hand Lucene defensive copies so the gram sizes stay observable, and the eligibility
     * check must fail closed when they are not). The same shape with a 1MiB cap clears the real bound and must
     * be eligible.
     */
    @Test
    public void testDefaultGramSizesHeadroomMath()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 64; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("sku-c%03d-x", pk));
        flush();

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("4");
        try
        {
            // 150KiB < 800KiB: ineligible, automaton path (and its clamped-budget failure) must remain
            createIndex("CREATE CUSTOM INDEX ngram_150 ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                        "{'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\"}}', 'max_term_size': '150KiB'}");
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());

            // 1MiB > 800KiB: eligible, the sibling serves the candidates and the query succeeds
            dropIndex("DROP INDEX %s.ngram_150");
            createIndex("CREATE CUSTOM INDEX ngram_1m ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                        "{'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\"}}', 'max_term_size': '1MiB'}");
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"), row(42));
        }
        finally
        {
            restoreExpansionsCap(previous);
        }
    }

    /**
     * Overflow guard on the headroom bound: with an absurd-but-creatable {@code maxGramSize} the eligibility
     * product {@code 4 x primaryCap x sum(minGram..maxGram)} exceeds {@code Long.MAX_VALUE} (24000000 grams:
     * sum ~ 2.9e14, x 4 x 8KiB ~ 9.4e18), and a silent wrap-around to negative would grant eligibility to a
     * sibling that provably CAN have dropped grams — the false-negative risk the bound exists to rule out. The
     * check must fail closed: the sibling stays ineligible, infix queries keep the automaton path (pinned by
     * the same clamped-budget failure as above) and succeed through it without the clamp — regression test for
     * the PERF-FU6 re-review overflow finding.
     */
    @Test
    public void testHeadroomBoundOverflowFailsClosed()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ngram_huge ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    "{'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\"," +
                    "\"args\":{\"minGramSize\":\"3\",\"maxGramSize\":\"24000000\"}}}', 'max_term_size': '1MiB'}");

        for (int pk = 0; pk < 64; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("sku-c%03d-x", pk));
        flush();

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("4");
        try
        {
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v : wildcard('*c042-*')"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());
        }
        finally
        {
            restoreExpansionsCap(previous);
        }

        // and without the budget clamp the query works (automaton path), the ineligible sibling notwithstanding
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"), row(42));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Normalization matrix.
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Case-sensitive primary + lowercasing ngram sibling: the sibling's candidates are a case-insensitive
     * superset, and the case-sensitive post-filter must trim them to the exact case-sensitive matches.
     */
    @Test
    public void testLowercasingSiblingKeepsCaseSensitiveSemantics()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ngram_lower ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    "{'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\",\"args\":{\"minGramSize\":\"3\",\"maxGramSize\":\"3\"}}," +
                    "\"filters\":[{\"name\":\"lowercase\"}]}', 'max_term_size': '200KiB'}");

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "sku-C042-x");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "sku-c042-x");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "SKU-C042-X");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "sku-c999-x");

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("2");
        try
        {
            for (int i = 0; i < 2; i++)
            {
                // the lowercasing sibling serves the candidates (the clamped budget proves the primary
                // dictionary is not scanned), and the case-SENSITIVE post-filter trims the superset exactly
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"), row(2));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%C042-%%'"), row(1), row(3));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('*C042-*')"), row(1), row(3));
                if (i == 0)
                    flush();
            }
        }
        finally
        {
            restoreExpansionsCap(previous);
        }
    }

    /**
     * Case-insensitive (normalizing, non-tokenizing) primary: LIKE has case-insensitive semantics there, which
     * a differently-normalized sibling cannot be proven to preserve. On this branch the dangerous pairing cannot
     * even be created: at most one analyzed SAI index per column target is allowed, and both the normalizing
     * primary and the ngram sibling count as analyzed - pin that schema-level invariant, and that the rewrite's
     * own primary-must-be-non-analyzed restriction leaves case-insensitive LIKE on the automaton path.
     */
    @Test
    public void testCaseInsensitivePrimaryKeepsAutomatonPath()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    "{'case_sensitive': 'false'}");
        // the case-insensitive primary is itself an analyzed index, so an ngram sibling (also analyzed) is
        // rejected by schema validation: the false-negative-prone combination is unrepresentable
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ngram_cs ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                                             ELIGIBLE_SIBLING_OPTIONS))
            .hasMessageContaining("duplicate storage-attached index");

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "sku-C042-x");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "sku-c042-x");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "sku-c999-x");

        for (int i = 0; i < 2; i++)
        {
            // case-insensitive LIKE semantics of the normalizing index must hold: both case variants match
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%C042-%%'"), row(1), row(2));
            if (i == 0)
                flush();
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Combinations.
    // ---------------------------------------------------------------------------------------------------------

    /** The rewrite under OR must intersect the grams inside each disjunct (its own AND node), not union them. */
    @Test
    public void testDisjunctionsAndConjunctions()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, w int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ngram_or ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    ELIGIBLE_SIBLING_OPTIONS);

        execute("INSERT INTO %s (pk, v, w) VALUES (?, ?, ?)", 1, "sku-c042-x", 10);
        execute("INSERT INTO %s (pk, v, w) VALUES (?, ?, ?)", 2, "sku-c111-x", 10);
        execute("INSERT INTO %s (pk, v, w) VALUES (?, ?, ?)", 3, "sku-c999-x", 20);
        // contains 'c04' and '111' but neither 'c042-' nor 'c111-': must NOT match either disjunct
        execute("INSERT INTO %s (pk, v, w) VALUES (?, ?, ?)", 4, "sku-c041-x111x", 10);

        for (int i = 0; i < 2; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%' OR v LIKE '%%c111-%%'"),
                                    row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%' AND w = 10"), row(1));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%c042-%%' OR w = 20"),
                                    row(1), row(3));
            if (i == 0)
                flush();
        }
    }

    private static void restoreExpansionsCap(String previous)
    {
        if (previous == null)
            System.clearProperty(CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.getKey());
        else
            CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString(previous);
    }
}
