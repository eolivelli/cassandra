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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.AnalyzerFunctionRelation;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Tests the automaton-served SAI text query surface (opensearch-catchup W3-T8, text-queries Area 3):
 * the non-prefix {@code LIKE} variants ({@code LIKE '%x'}, {@code LIKE '%x%'}, {@code LIKE 'a%b'}) and the
 * {@code col : wildcard(...)} / {@code col : regexp(...)} / {@code col : fuzzy(...)} pseudo-functions on
 * non-analyzed literal SAI indexes, across the memtable-only / flushed / multi-sstable / compacted matrix,
 * against client-side brute force, and pins the exact agreement between the index path and the
 * {@link Operator} post-filters used by filtering and replica filtering protection.
 */
public class AutomatonQueryTest extends SAITester
{
    private static final long SEED = System.nanoTime();

    /** Alphabet for randomized corpora: ascii, whitespace, accents, CJK, an astral-plane emoji and '%'. */
    private static final String[] VALUE_ALPHABET = { "a", "b", "c", "ab", "abc", "z", "0", "1", " ", "é", "ß", "日", "本", "😀", "%" };

    /** Alphabet for random pattern segments: no LIKE/wildcard/regexp metacharacters. */
    private static final String[] SEGMENT_ALPHABET = { "a", "b", "c", "ab", "z", "0", "é", "日", "😀" };

    private final Random random = new Random(SEED);

    // ---------------------------------------------------------------------------------------------------------
    // Client-side ground truth, computed independently of both the index and the Operator post-filters.
    // ---------------------------------------------------------------------------------------------------------

    /** Reference implementation of full CQL LIKE semantics: '%' = any string, no escapes, '_' literal. */
    private static boolean likeMatches(String value, String pattern)
    {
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

    /** Reference implementation of Lucene wildcard semantics: '*' any string, '?' single character. */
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
        // '.' must match astral-plane code points too, hence the explicit codePoints comparison via regex on
        // code-point "flattened" strings: Java regex '.' matches a single code point (with DOTALL), which is what
        // the Lucene automaton does. Surrogate pairs are handled correctly by java.util.regex.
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

    /** Evaluates an {@link Operator} post-filter exactly as filtering/replica-filtering-protection would. */
    private static Predicate<String> postFilter(Operator operator, String queriedValue)
    {
        ByteBuffer queried = UTF8Type.instance.decompose(queriedValue);
        return value -> operator.isSatisfiedBy(UTF8Type.instance, UTF8Type.instance.decompose(value), queried);
    }

    private static Predicate<String> fuzzyPostFilter(String term, int maxEdits)
    {
        ByteBuffer queried = AutomatonQueries.encodeFuzzy(UTF8Type.instance.decompose(term), maxEdits);
        return value -> Operator.FUZZY.isSatisfiedBy(UTF8Type.instance, UTF8Type.instance.decompose(value), queried);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Fixed corpora over the memtable/flushed/compacted matrix.
    // ---------------------------------------------------------------------------------------------------------

    private void createTableWithIndex()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testLikeVariantsFixed()
    {
        createTableWithIndex();

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "quick brown fox");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "quick red fox");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "lazy dog");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "fox");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 5, "FOX");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 6, "boxfox");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 7, "日本語のfox");

        for (int i = 0; i < 3; i++)
        {
            // suffix: LIKE '%<term>'
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%fox'"), row(1), row(2), row(4), row(6), row(7));
            // contains: LIKE '%<term>%'
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%fox%%'"), row(1), row(2), row(4), row(6), row(7));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%quick%%'"), row(1), row(2));
            // generic pattern: LIKE '<a>%<b>' — the term equal to the concatenated segments matches too
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'quick%%fox'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'q%%k%%x'"), row(1), row(2));
            // LIKE with no wildcard at all is an exact match
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'fox'"), row(4));
            // case-sensitive by default
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%FOX'"), row(5));
            // unicode
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '日本%%fox'"), row(7));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%語のfox'"), row(7));
            // no matches
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%missing%%'"));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testPseudoFunctionsFixed()
    {
        createTableWithIndex();

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "quick");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "quack");   // d1 from quick (substitution)
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "quirk");   // d1 from quick (substitution)
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "track");   // d3 from quick
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 5, "quick brown");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 6, "😀quick"); // d1 from quick (1-code-point insertion)
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 7, "qxxck");   // d2 from quick (2 substitutions)

        for (int i = 0; i < 3; i++)
        {
            // wildcard: '*' any string, '?' single character; anchored on both ends
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('qu*ck')"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('qu?ck')"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('qu*')"), row(1), row(2), row(3), row(5));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('*quick*')"), row(1), row(5), row(6));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('?quick')"), row(6));

            // regexp: Lucene RegExp, implicitly anchored
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : regexp('qu.ck')"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : regexp('qu(i|a)(c|r)k')"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : regexp('.*ck')"), row(1), row(2), row(4), row(6), row(7));
            // anchored: a bare substring does not match unless it spans the whole term
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : regexp('quick')"), row(1));

            // fuzzy: Damerau-Levenshtein distance, default maxEdits = 2
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : fuzzy('quick', 1)"), row(1), row(2), row(3), row(6));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : fuzzy('quick', 2)"), row(1), row(2), row(3), row(6), row(7));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : fuzzy('quick')"), row(1), row(2), row(3), row(6), row(7));
            // 'quik' -> quick is a single insertion, -> quirk a single insertion too
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : fuzzy('quik', 1)"), row(1), row(3));
            // a transposition counts as a single edit
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : fuzzy('quikc', 1)"), row(1));

            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testFuzzyEditDistances()
    {
        createTableWithIndex();

        // distances from "quick": d0, d1 (substitution), d1 (deletion), d1 (transposition), d2, d3
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 0, "quick");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "quEck");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "quck");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "qucik");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "qEEck");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 5, "qEEEk");

        for (int i = 0; i < 2; i++)
        {
            Set<Integer> d1 = keysOf(execute("SELECT pk FROM %s WHERE v : fuzzy('quick', 1)"));
            Set<Integer> d2 = keysOf(execute("SELECT pk FROM %s WHERE v : fuzzy('quick', 2)"));
            Set<Integer> dDefault = keysOf(execute("SELECT pk FROM %s WHERE v : fuzzy('quick')"));

            assertEquals(Set.of(0, 1, 2, 3), d1);
            assertEquals(Set.of(0, 1, 2, 3, 4), d2);
            // the default maxEdits is 2, like Lucene's FuzzyQuery default
            assertEquals(d2, dDefault);

            if (i == 0)
                flush();
        }
    }

    @Test
    public void testFuzzyMaxEditsValidation()
    {
        createTableWithIndex();

        String invalid = String.format(AnalyzerFunctionRelation.MAX_EDITS_INVALID_ERROR, 'v', "%s");
        assertInvalidMessage(String.format(invalid, 0), "SELECT pk FROM %s WHERE v : fuzzy('quick', 0)");
        assertInvalidMessage(String.format(invalid, 3), "SELECT pk FROM %s WHERE v : fuzzy('quick', 3)");
        assertInvalidMessage("maxEdits", "SELECT pk FROM %s WHERE v : fuzzy('quick', 'two')");
        assertInvalidMessage(String.format(AnalyzerFunctionRelation.WRONG_ARGUMENT_COUNT_ERROR, "fuzzy", 'v', "1 or 2 arguments", 3),
                             "SELECT pk FROM %s WHERE v : fuzzy('quick', 1, 2)");
        assertInvalidMessage(String.format(AnalyzerFunctionRelation.WRONG_ARGUMENT_COUNT_ERROR, "wildcard", 'v', "exactly 1 argument", 2),
                             "SELECT pk FROM %s WHERE v : wildcard('qu*', 1)");
        assertInvalidMessage(String.format(AnalyzerFunctionRelation.WRONG_ARGUMENT_COUNT_ERROR, "regexp", 'v', "exactly 1 argument", 2),
                             "SELECT pk FROM %s WHERE v : regexp('qu.*', 1)");
    }

    @Test
    public void testRegexpComplexityGuard()
    {
        createTableWithIndex();
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "abc");

        // classic exponential NFA-to-DFA blowup: must fail with a clear client error instead of consuming
        // unbounded memory/CPU
        assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v : regexp('(a|b)*a(a|b){2000}')"))
            .hasMessageContaining("Invalid pattern");

        // syntactically broken regexps are also clear client errors
        assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v : regexp('a[')"))
            .hasMessageContaining("Invalid pattern");
    }

    @Test
    public void testNullAndUnsetBindValues()
    {
        createTableWithIndex();
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "quick");

        // The bound pattern is validated BEFORE the FUZZY value framing and the eager automaton compile: a null
        // bind used to NPE (in encodeFuzzy or in the compile-cache key), and an unset fuzzy bind used to lose
        // the unset sentinel to encodeFuzzy's re-allocation and silently execute as fuzzy(''). Both must fail
        // with the same clean invalid-request messages as RowFilter.SimpleExpression#validate().
        for (String query : new String[]{ "SELECT pk FROM %s WHERE v : fuzzy(?)",
                                          "SELECT pk FROM %s WHERE v : fuzzy(?, 1)",
                                          "SELECT pk FROM %s WHERE v : regexp(?)",
                                          "SELECT pk FROM %s WHERE v : wildcard(?)" })
        {
            assertInvalidMessage("Unsupported null value for column v", query, (Object) null);
            assertInvalidMessage("Unsupported unset value for column v", query, unset());
        }
    }

    @Test
    public void testLikeComplexityGuard()
    {
        createTableWithIndex();
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "abc");

        // A generic LIKE pattern ('a%a%a%...a', LIKE_MATCHES) whose NFA-to-DFA determinization exceeds the
        // Lucene work limit: like the regexp/wildcard/fuzzy pseudo-functions (testRegexpComplexityGuard), it
        // must fail at the coordinator with a clear invalid-request "Invalid pattern" error from the eager
        // compile in LikeRestriction#addToRowFilter. Before that eager compile the first compile happened on
        // the replicas, mid-read, and surfaced as a generic read failure with an UNKNOWN failure reason.
        StringBuilder pattern = new StringBuilder();
        for (int i = 0; i < 1000; i++)
            pattern.append("a%");
        pattern.append('a');
        assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE ?", pattern.toString()))
            .hasMessageContaining("Invalid pattern");

        // ... while reasonable generic patterns keep working
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'a%%c'"), row(1));
    }

    @Test
    public void testEmptyLanguageAndSingleTermEstimates() throws Throwable
    {
        createTableWithIndex();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, "term" + pk);

        beforeAndAfterFlush(() -> {
            // '#' is the Lucene RegExp empty-language operator: the compiled automaton has type NONE and the
            // search path short-circuits to an empty iterator, so the cost model must estimate 0 rows. It used
            // to estimate the whole segment/index (the maximum!) because a NONE automaton has no common prefix.
            assertThatPlanFor("SELECT pk FROM %s WHERE v : regexp('#')", 0)
                .hasEstimatedRowsCountBetween(0.0, 0.0);
            // A single-term automaton (a pattern with no operators left after simplification) estimates like an
            // exact match of that term, mirroring the search path's exact lookup.
            assertThatPlanFor("SELECT pk FROM %s WHERE v : regexp('term11')", 1)
                .hasEstimatedRowsCountBetween(0.0, 10.0);
        });
    }

    @Test
    public void testExpansionCapError()
    {
        createTableWithIndex();

        for (int pk = 0; pk < 32; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, "term" + pk + "a");

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("4");
        try
        {
            for (int i = 0; i < 2; i++)
            {
                // '*a' has no common prefix, so the scan visits every term and trips the cap; the failure is
                // reported to the client with the SAI_AUTOMATON_EXPANSIONS_EXCEEDED failure reason (the detailed
                // message, suggesting a more selective pattern, goes to the replica logs)
                assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v : wildcard('*a')"))
                    .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());
                assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%a'"))
                    .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());
                // a selective pattern with a common prefix stays under the cap
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('term1a*')"), row(1));

                if (i == 0)
                    flush();
            }
        }
        finally
        {
            if (previous == null)
                System.clearProperty(CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.getKey());
            else
                CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString(previous);
        }
    }

    /**
     * Regression test (review round 2, m13): the memtable automaton walk is seek-skipping like the sstable
     * one, so a skippable (common-prefix-anchored) pattern over a term count far above the budget gives the
     * SAME guardrail outcome before and after flush. Before the fix the memtable scan visited every subtrie
     * term sequentially, so the identical query failed on unflushed data and succeeded after a flush.
     */
    @Test
    public void testSkippablePatternBudgetIsFlushIndependent()
    {
        createTableWithIndex();
        // 64 terms sharing no useful prefix with the pattern's target ('zz...'): a seek-skipping walk jumps
        // straight past them, a sequential subtrie scan visits them all
        for (int pk = 0; pk < 64; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("term%03da", pk));
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 100, "zzz");

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("8");
        try
        {
            // memtable-only, then flushed: same outcome under the tiny budget
            for (int i = 0; i < 2; i++)
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('zz?')"), row(100));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : regexp('zz.')"), row(100));
                if (i == 0)
                    flush();
            }
        }
        finally
        {
            if (previous == null)
                System.clearProperty(CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.getKey());
            else
                CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString(previous);
        }
    }

    /**
     * The expansions cap is a PER-QUERY budget shared across all sstable segments and memtable shards
     * (docs/sai-parity/text-queries.md Area 3 guardrails: "cap automaton-visited terms per query"), not a
     * per-segment allowance: a query whose every individual segment scan is under the cap must still fail when
     * its aggregate visited-terms count exceeds it. Otherwise the worst case scales with the segment count and
     * the same query on the same data succeeds before compaction and fails after it (or vice versa).
     */
    @Test
    public void testExpansionCapIsPerQueryAcrossSegments()
    {
        createTableWithIndex();

        // 3 flushed sstables with 4 terms each, plus 4 memtable-only terms; '*a' has no common prefix, so every
        // scan visits every term of its segment/shard: 4 per segment, 16 for the whole query.
        int pk = 0;
        for (int sstable = 0; sstable < 3; sstable++)
        {
            for (int i = 0; i < 4; i++, pk++)
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("term%02da", pk));
            flush();
        }
        for (int i = 0; i < 4; i++, pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.format("term%02da", pk));
        int totalRows = pk;

        String previous = CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("8");
        try
        {
            // Every single segment visits only 4 terms - under the cap - but the aggregate exceeds it: with the
            // old per-segment interpretation of the cap this query (wrongly) succeeded.
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v : wildcard('*a')"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());
            assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%a'"))
                .hasMessageContaining(RequestFailureReason.SAI_AUTOMATON_EXPANSIONS_EXCEEDED.name());

            // The mirror case: over the very same many-segment layout, an aggregate within the budget succeeds.
            CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("16");
            Object[][] allRows = new Object[totalRows][];
            for (int k = 0; k < totalRows; k++)
                allRows[k] = row(k);
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('*a')"), allRows);

            // and a selective, prefix-bounded pattern stays well under the budget
            CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString("8");
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('term01a*')"), row(1));
        }
        finally
        {
            if (previous == null)
                System.clearProperty(CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.getKey());
            else
                CassandraRelevantProperties.SAI_MAX_AUTOMATON_EXPANSIONS.setString(previous);
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Applicability matrix and rejections.
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void testFunctionApplicabilityMatrix()
    {
        // non-analyzed index: wildcard/regexp/fuzzy work, any/all (which need an analyzer) error out
        createTableWithIndex();
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "quick");

        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('qu*')"), row(1));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : regexp('qu.*')"), row(1));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : fuzzy('quicc')"), row(1));
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_MATCH_ANY_MESSAGE, 'v'),
                             "SELECT pk FROM %s WHERE v : any('quick')");
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_ANALYZER_MATCHES_MESSAGE, 'v'),
                             "SELECT pk FROM %s WHERE v : all('quick')");
        // phrase (opensearch-catchup W3-phrase) also needs an analyzed index (with positions)
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_PHRASE_MESSAGE, 'v'),
                             "SELECT pk FROM %s WHERE v : phrase('quick fox')");

        // Unknown names no longer reach the pseudo-function alternative at all (review round 2, M14: the
        // grammar gate only fires for registered names), so they keep the pre-existing function-call-term
        // meaning and surface as the standard unknown-function resolution error
        assertInvalidMessage("Unknown function near",
                             "SELECT pk FROM %s WHERE v : near('quick')");
    }

    @Test
    public void testAnalyzedIndexRejections()
    {
        // tokenized (Lucene-analyzed) index: pattern pseudo-functions and LIKE are rejected
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                    "{ 'index_analyzer' : 'standard' }");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "quick brown");

        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_PATTERN_FUNCTION_MESSAGE, 'v', Operator.WILDCARD),
                             "SELECT pk FROM %s WHERE v : wildcard('qu*')");
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_PATTERN_FUNCTION_MESSAGE, 'v', Operator.REGEXP),
                             "SELECT pk FROM %s WHERE v : regexp('qu.*')");
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_PATTERN_FUNCTION_MESSAGE, 'v', Operator.FUZZY),
                             "SELECT pk FROM %s WHERE v : fuzzy('quick')");
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_LIKE_MESSAGE, 'v'),
                             "SELECT pk FROM %s WHERE v LIKE '%%quick%%'");
        // ... while the analyzer functions work
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : any('quick missing')"), row(1));
    }

    @Test
    public void testNormalizedIndexRejectsPatternFunctionsButServesLike()
    {
        // a non-tokenizing normalizer (case_sensitive: false) still is an analyzer: the stored terms differ from
        // the raw values, so the pattern pseudo-functions are rejected, while LIKE (whose patterns survive the
        // normalization) is served with both sides normalized
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = { 'case_sensitive' : 'false' }");

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "Apple");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "apricot");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "APPLE PIE");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "banana");

        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_PATTERN_FUNCTION_MESSAGE, 'v', Operator.WILDCARD),
                             "SELECT pk FROM %s WHERE v : wildcard('ap*')");

        for (int i = 0; i < 2; i++)
        {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%PPLE'"), row(1));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE '%%pple%%'"), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'A%%E'"), row(1), row(3));

            if (i == 0)
                flush();
        }
    }

    @Test
    public void testCollectionRejections()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, l list<text>)");
        createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, l) VALUES (?, ?)", 1, list("abc"));

        // pattern pseudo-functions on collections are rejected by the CQL layer
        assertInvalidMessage("Collection column", "SELECT pk FROM %s WHERE l : wildcard('a*')");
        assertInvalidMessage("Collection column", "SELECT pk FROM %s WHERE l : regexp('a.*')");
        assertInvalidMessage("Collection column", "SELECT pk FROM %s WHERE l : fuzzy('abc')");
        // LIKE on collections is rejected by the CQL layer before even considering the index
        assertInvalidMessage("cannot be restricted by a 'LIKE' relation", "SELECT pk FROM %s WHERE l LIKE '%%a'");
        // collections keep working with their supported operators
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE l CONTAINS 'abc'"), row(1));
    }

    @Test
    public void testNoIndexRejection()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "abc");

        assertInvalidMessage("restriction is only supported on properly indexed columns",
                             "SELECT pk FROM %s WHERE v : wildcard('a*')");
        assertInvalidMessage("restriction is only supported on properly indexed columns",
                             "SELECT pk FROM %s WHERE v : fuzzy('abc') ALLOW FILTERING");
    }

    @Test
    public void testConjunctionsAndCombinations()
    {
        createTableWithIndex();

        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "quick");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "quack");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "track");

        for (int i = 0; i < 2; i++)
        {
            // AND of two pattern functions on the same column intersects them
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('qu*') AND v : regexp('.*ack')"), row(2));
            // OR combinations
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v : wildcard('qui*') OR v : fuzzy('track', 1)"), row(1), row(3));
            // pattern functions cannot be AND-merged with other operators on the same column
            assertInvalidMessage(String.format(SingleColumnRestriction.PatternFunctionRestriction.CANNOT_BE_MERGED_ERROR, 'v'),
                                 "SELECT pk FROM %s WHERE v : wildcard('qu*') AND v = 'quick'");

            if (i == 0)
                flush();
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Randomized comparison against client-side brute force AND the Operator post-filters, over the
    // memtable-only / flushed+memtable / two-sstable / compacted matrix. The post-filter comparison is the
    // "automaton == post-filter" property test: the rows returned through the index must be exactly the rows the
    // RowFilter/RFP post-filter would keep.
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void testRandomizedAgainstBruteForceAndPostFilter()
    {
        createTableWithIndex();

        Map<Integer, String> rows = new HashMap<>();

        insertRandomRows(rows, 0, 100);
        verifyRandomizedPatterns(rows);

        flush();
        insertRandomRows(rows, 100, 200);
        verifyRandomizedPatterns(rows);

        flush();
        verifyRandomizedPatterns(rows);

        compact();
        verifyRandomizedPatterns(rows);

        // Overwrites and deletes: memtable entries shadowing flushed values (the index still lists the old terms
        // in the sstable segments, so the automaton engine must agree with post-filtering under shadowed
        // postings), verified again after flushing the shadows and after compacting them away.
        overwriteAndDeleteRandomRows(rows);
        verifyRandomizedPatterns(rows);

        flush();
        overwriteAndDeleteRandomRows(rows);
        verifyRandomizedPatterns(rows);

        flush();
        verifyRandomizedPatterns(rows);

        compact();
        verifyRandomizedPatterns(rows);
    }

    private void insertRandomRows(Map<Integer, String> rows, int from, int to)
    {
        for (int pk = from; pk < to; pk++)
        {
            String value = randomString(VALUE_ALPHABET, 1, 6);
            rows.put(pk, value);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, value);
        }
    }

    /** Overwrites about a third of the surviving rows with fresh values and deletes about a tenth. */
    private void overwriteAndDeleteRandomRows(Map<Integer, String> rows)
    {
        for (Integer pk : new ArrayList<>(rows.keySet()))
        {
            int action = random.nextInt(10);
            if (action < 3)
            {
                String value = randomString(VALUE_ALPHABET, 1, 6);
                rows.put(pk, value);
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, value);
            }
            else if (action == 9)
            {
                rows.remove(pk);
                execute("DELETE FROM %s WHERE pk = ?", pk);
            }
        }
    }

    private void verifyRandomizedPatterns(Map<Integer, String> rows)
    {
        List<String> values = new ArrayList<>(rows.values());
        for (int i = 0; i < 20; i++)
        {
            String segment = randomSegment(values);

            // LIKE '%x' (suffix; trimmed value is literal, embedded '%' included). A trailing '%' in the
            // segment would change the pattern classification (LikeRestriction#makeSpecific), so it is stripped.
            String suffixSegment = stripTrailingPercent(segment);
            checkQuery(rows, "SELECT pk FROM %s WHERE v LIKE ?", "%" + suffixSegment,
                       value -> value.endsWith(suffixSegment),
                       postFilter(Operator.LIKE_SUFFIX, suffixSegment),
                       "LIKE '%" + suffixSegment + '\'');

            // LIKE '%x%' (contains; trimmed value is literal)
            checkQuery(rows, "SELECT pk FROM %s WHERE v LIKE ?", "%" + segment + "%",
                       value -> value.contains(segment),
                       postFilter(Operator.LIKE_CONTAINS, segment),
                       "LIKE '%" + segment + "%'");

            // LIKE 'a%b' (generic pattern; every '%' is a wildcard)
            String safeA = randomString(SEGMENT_ALPHABET, 1, 3);
            String safeB = randomString(SEGMENT_ALPHABET, 1, 3);
            String pattern = random.nextBoolean() ? safeA + '%' + safeB : safeA + '%' + safeB + '%' + randomString(SEGMENT_ALPHABET, 1, 2);
            checkQuery(rows, "SELECT pk FROM %s WHERE v LIKE ?", pattern,
                       value -> likeMatches(value, pattern),
                       postFilter(Operator.LIKE_MATCHES, pattern),
                       "LIKE '" + pattern + '\'');

            // wildcard()
            String wildcardPattern = randomWildcardPattern();
            checkQuery(rows, "SELECT pk FROM %s WHERE v : wildcard(?)", wildcardPattern,
                       value -> wildcardMatches(value, wildcardPattern),
                       postFilter(Operator.WILDCARD, wildcardPattern),
                       "wildcard('" + wildcardPattern + "')");

            // regexp(): built from safe literal segments and '.*'/'.' operators, mirrored by the Java regex
            String[] regexpParts = { randomString(SEGMENT_ALPHABET, 1, 2), randomString(SEGMENT_ALPHABET, 1, 2) };
            String luceneRegexp = regexpParts[0] + (random.nextBoolean() ? ".*" : ".") + regexpParts[1];
            Pattern javaRegexp = Pattern.compile(Pattern.quote(regexpParts[0])
                                                 + (luceneRegexp.contains(".*") ? ".*" : ".")
                                                 + Pattern.quote(regexpParts[1]), Pattern.DOTALL);
            checkQuery(rows, "SELECT pk FROM %s WHERE v : regexp(?)", luceneRegexp,
                       value -> javaRegexp.matcher(value).matches(),
                       postFilter(Operator.REGEXP, luceneRegexp),
                       "regexp('" + luceneRegexp + "')");

            // fuzzy(): brute force via the post-filter only (the reference semantics are pinned by the fixed
            // tests above); this asserts the index path returns exactly the post-filter rows
            String fuzzyTerm = values.get(random.nextInt(values.size()));
            int maxEdits = 1 + random.nextInt(2);
            checkQuery(rows, "SELECT pk FROM %s WHERE v : fuzzy(?, " + maxEdits + ')', fuzzyTerm,
                       fuzzyPostFilter(fuzzyTerm, maxEdits),
                       fuzzyPostFilter(fuzzyTerm, maxEdits),
                       "fuzzy('" + fuzzyTerm + "', " + maxEdits + ')');
        }
    }

    private void checkQuery(Map<Integer, String> rows,
                            String query,
                            String bindValue,
                            Predicate<String> bruteForce,
                            Predicate<String> postFilter,
                            String description)
    {
        Set<Integer> actual = keysOf(execute(query, bindValue));
        Set<Integer> expectedBruteForce = expected(rows, bruteForce);
        Set<Integer> expectedPostFilter = expected(rows, postFilter);

        assertEquals("Seed: " + SEED + ", index path vs brute force for " + description, expectedBruteForce, actual);
        assertEquals("Seed: " + SEED + ", post-filter vs brute force for " + description, expectedBruteForce, expectedPostFilter);
    }

    private static String stripTrailingPercent(String segment)
    {
        while (segment.endsWith("%"))
            segment = segment.substring(0, segment.length() - 1);
        return segment.isEmpty() ? "a" : segment;
    }

    private String randomSegment(List<String> values)
    {
        if (random.nextBoolean())
        {
            // a random substring (by code points) of an indexed value, so that matches actually happen
            String source = values.get(random.nextInt(values.size()));
            int codePoints = source.codePointCount(0, source.length());
            int from = random.nextInt(codePoints);
            int to = from + 1 + random.nextInt(codePoints - from);
            return source.substring(source.offsetByCodePoints(0, from), source.offsetByCodePoints(0, to));
        }
        return randomString(VALUE_ALPHABET, 1, 3);
    }

    private String randomWildcardPattern()
    {
        StringBuilder sb = new StringBuilder();
        int parts = 1 + random.nextInt(3);
        for (int i = 0; i < parts; i++)
        {
            switch (random.nextInt(3))
            {
                case 0: sb.append('*'); break;
                case 1: sb.append('?'); break;
                default: sb.append(randomString(SEGMENT_ALPHABET, 1, 2)); break;
            }
        }
        return sb.length() == 0 ? "*" : sb.toString();
    }

    private String randomString(String[] alphabet, int minParts, int maxParts)
    {
        int length = minParts + random.nextInt(maxParts - minParts + 1);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < length; i++)
            sb.append(alphabet[random.nextInt(alphabet.length)]);
        return sb.toString();
    }
}
