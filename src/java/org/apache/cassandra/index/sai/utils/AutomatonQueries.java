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

package org.apache.cassandra.index.sai.utils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.LevenshteinAutomata;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;

/**
 * Factory methods building Lucene {@link CompiledAutomaton}s to be intersected with the SAI terms dictionaries
 * (see {@code TermsReader#intersect} and {@code TrieMemoryIndex#automatonMatch}).
 * <p>
 * All automata produced here are defined over Unicode code points and are then compiled into UTF-8 byte automata
 * (via {@code CompiledAutomaton(automaton, null, true, workLimit, false /* not binary *&#47;)}), matching how Lucene
 * itself matches its UTF-8 encoded terms. Non-composite literal SAI terms are stored in the trie dictionaries as
 * their raw, unterminated UTF-8 bytes at every index version (see {@code OnDiskFormat#encodeForTrie}), so the
 * resulting {@link org.apache.lucene.util.automaton.ByteRunAutomaton} can be run directly over the stored term
 * bytes, and the terms are iterated by the dictionaries in exactly the unsigned-byte order the automaton bounds
 * assume.
 * <p>
 * This is engine-level machinery only: it is not reachable from CQL yet.
 */
public final class AutomatonQueries
{
    /**
     * Default cap on the number of dictionary terms an automaton intersection may visit before failing with
     * {@link AutomatonTermsExceededException}.
     */
    public static final int DEFAULT_MAX_VISITED_TERMS = 8192;

    /** Maximum supported fuzzy edit distance, a Lucene {@link LevenshteinAutomata} limit. */
    public static final int MAX_FUZZY_EDIT_DISTANCE = LevenshteinAutomata.MAXIMUM_SUPPORTED_DISTANCE;

    private AutomatonQueries()
    {
    }

    /**
     * Builds a byte-level automaton for a CQL {@code LIKE} pattern.
     * <p>
     * CQL LIKE semantics (see {@code SingleColumnRestriction.LikeRestriction#makeSpecific}): {@code %} is the only
     * wildcard and matches any (possibly empty) character sequence. There is no escape mechanism and {@code _} is a
     * literal character, not a single-character wildcard. This method accepts the full pattern, so it serves
     * {@code x%} (prefix), {@code %x} (suffix), {@code %x%} (contains) and generic {@code a%b} patterns alike.
     *
     * @param pattern the LIKE pattern, with {@code %} wildcards
     * @return the compiled automaton
     */
    public static CompiledAutomaton fromLikePattern(String pattern)
    {
        List<Automaton> parts = new ArrayList<>();
        int segmentStart = 0;
        boolean lastWasWildcard = false;
        for (int i = 0; i < pattern.length(); i++)
        {
            if (pattern.charAt(i) == '%')
            {
                if (i > segmentStart)
                {
                    parts.add(Automata.makeString(pattern.substring(segmentStart, i)));
                    lastWasWildcard = false;
                }
                // Collapse runs of consecutive wildcards into a single any-string.
                if (!lastWasWildcard)
                {
                    parts.add(Automata.makeAnyString());
                    lastWasWildcard = true;
                }
                segmentStart = i + 1;
            }
        }
        if (segmentStart < pattern.length() || parts.isEmpty())
            parts.add(Automata.makeString(pattern.substring(segmentStart)));
        return compile(parts.size() == 1 ? parts.get(0) : Operations.concatenate(parts));
    }

    /**
     * Builds a byte-level automaton for a Lucene {@link WildcardQuery}-style pattern: {@code *} matches any
     * (possibly empty) character sequence, {@code ?} matches exactly one character, and {@code \} escapes the next
     * character.
     *
     * @param pattern the wildcard pattern
     * @return the compiled automaton
     */
    public static CompiledAutomaton fromLuceneWildcard(String pattern)
    {
        return compile(WildcardQuery.toAutomaton(new Term("", pattern)));
    }

    /**
     * Builds a byte-level automaton for a Lucene {@link RegExp} regular expression. The pattern must match the
     * complete term (it is implicitly anchored at both ends, as in Lucene).
     *
     * @param pattern the regular expression
     * @return the compiled automaton
     * @throws org.apache.lucene.util.automaton.TooComplexToDeterminizeException if determinizing the pattern
     *         exceeds {@link Operations#DEFAULT_DETERMINIZE_WORK_LIMIT}
     */
    public static CompiledAutomaton fromRegexp(String pattern)
    {
        return compile(new RegExp(pattern).toAutomaton());
    }

    /**
     * Same as {@link #fuzzy(String, int, int, boolean)} with no required common prefix and transpositions counted
     * as single edits (like Lucene's {@code FuzzyQuery} defaults).
     */
    public static CompiledAutomaton fuzzy(String term, int maxEdits)
    {
        return fuzzy(term, maxEdits, 0, true);
    }

    /**
     * Builds a byte-level automaton accepting all terms within the given Damerau-Levenshtein distance of
     * {@code term}, via {@link LevenshteinAutomata}.
     *
     * @param term the target term
     * @param maxEdits the maximum edit distance, between 0 and {@link #MAX_FUZZY_EDIT_DISTANCE}
     * @param prefixLength the number of initial code points of {@code term} that matching terms must share
     *        verbatim; a non-zero prefix both shrinks the automaton and enables tighter dictionary scan bounds
     *        (the same optimization as Lucene's {@code FuzzyQuery} prefix length)
     * @param transpositions whether a transposition of two adjacent code points counts as a single edit
     * @return the compiled automaton
     */
    public static CompiledAutomaton fuzzy(String term, int maxEdits, int prefixLength, boolean transpositions)
    {
        if (maxEdits < 0 || maxEdits > MAX_FUZZY_EDIT_DISTANCE)
            throw new IllegalArgumentException("maxEdits must be between 0 and " + MAX_FUZZY_EDIT_DISTANCE + ": " + maxEdits);
        if (prefixLength < 0)
            throw new IllegalArgumentException("prefixLength cannot be negative: " + prefixLength);

        if (maxEdits == 0)
            return compile(Automata.makeString(term));

        // Split on code points, not chars, so that a surrogate pair is never split between prefix and suffix.
        int termCodePoints = term.codePointCount(0, term.length());
        int prefixCodePoints = Math.min(prefixLength, termCodePoints);
        int prefixEnd = term.offsetByCodePoints(0, prefixCodePoints);
        String prefix = term.substring(0, prefixEnd);
        String suffix = term.substring(prefixEnd);

        LevenshteinAutomata builder = new LevenshteinAutomata(suffix, transpositions);
        return compile(builder.toAutomaton(maxEdits, prefix));
    }

    /**
     * Compiles a Unicode code point automaton into its UTF-8 byte form, determinizing it within
     * {@link Operations#DEFAULT_DETERMINIZE_WORK_LIMIT}.
     *
     * @param automaton an automaton over Unicode code points
     * @return the compiled byte-level automaton
     * @throws org.apache.lucene.util.automaton.TooComplexToDeterminizeException if determinization is too costly
     */
    public static CompiledAutomaton compile(Automaton automaton)
    {
        return new CompiledAutomaton(automaton, null, true, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, false);
    }

    /**
     * Returns whether the automaton accepts the given term bytes, handling all
     * {@link CompiledAutomaton.AUTOMATON_TYPE}s (the {@code ALL}/{@code NONE}/{@code SINGLE} simplifications have
     * no {@link org.apache.lucene.util.automaton.ByteRunAutomaton}).
     */
    public static boolean accepts(CompiledAutomaton automaton, byte[] termBytes)
    {
        switch (automaton.type)
        {
            case NONE:
                return false;
            case ALL:
                return true;
            case SINGLE:
                return automaton.term.bytesEquals(new BytesRef(termBytes));
            case NORMAL:
                return automaton.runAutomaton.run(termBytes, 0, termBytes.length);
            default:
                throw new AssertionError("Unknown automaton type: " + automaton.type);
        }
    }

    /**
     * Returns the byte prefix shared by all terms accepted by the given compiled automaton, to be used as the
     * inclusive lower bound of a dictionary scan. Returns an empty array when there is no common prefix (or when
     * the automaton matches everything).
     */
    public static byte[] commonPrefixBytes(CompiledAutomaton automaton)
    {
        switch (automaton.type)
        {
            case NONE:
            case ALL:
                return new byte[0];
            case SINGLE:
                return bytesRefToArray(automaton.term);
            case NORMAL:
                // automaton.automaton is the determinized UTF-8 byte automaton for NORMAL compiled automata.
                return bytesRefToArray(Operations.getCommonPrefixBytesRef(automaton.automaton));
            default:
                throw new AssertionError("Unknown automaton type: " + automaton.type);
        }
    }

    /**
     * Returns the smallest byte sequence that sorts after every byte sequence starting with {@code prefix}, i.e.
     * the exclusive upper bound of the scan {@code [prefix, nextOf(prefix))}, or {@code null} if no such bound
     * exists (the prefix is empty or consists solely of {@code 0xFF} bytes). This mirrors
     * {@code Expression#getPrefixUpperBoundByteComparable} and is only meaningful for tries storing raw
     * unterminated term bytes.
     */
    public static byte[] prefixUpperBound(byte[] prefix)
    {
        int last = prefix.length - 1;
        while (last >= 0 && prefix[last] == (byte) 0xFF)
            last--;
        if (last < 0)
            return null;
        byte[] upperBytes = Arrays.copyOf(prefix, last + 1);
        upperBytes[last]++;
        return upperBytes;
    }

    private static byte[] bytesRefToArray(BytesRef ref)
    {
        return Arrays.copyOfRange(ref.bytes, ref.offset, ref.offset + ref.length);
    }
}
