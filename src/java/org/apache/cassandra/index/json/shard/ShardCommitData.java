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

package org.apache.cassandra.index.json.shard;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.document.DedicatedPath;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.journal.FormatVersion;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;

/**
 * What the commits of a shard say of it: enough to know the shard without the journal, which is rebuilt from them when
 * it is lost. The list of the vector indexes that the writer maintains is kept by {@link CommitData} beside it.
 * <p>
 * <b>The names and the encoding of the entries are part of the format of the index</b>: a minor format may add
 * entries, which a reader of an earlier minor ignores; any other change needs a new major format. A reader accepts
 * only the form that the writer writes.
 */
public final class ShardCommitData
{
    static final String NONCE = "nonce";
    static final String FORMAT = "format";
    static final String GENERATION = "generation";
    static final String PATH_INDEXES = "path_indexes";
    static final String SHARD = "shard";
    static final String PARENTS = "parents";
    static final String STATE = "state";
    static final String SLICE = "slice";
    static final String SPLIT_FACTOR = "split_factor";
    static final String DEDICATED_PATHS = "dedicated_paths";
    static final String BOOT_COUNTER = "boot_counter";
    static final String VALUE_PATHS = "value_paths";
    static final String JOURNAL_SEQUENCE = "journal_sequence";

    private static final String BUILDING = "building";
    private static final String SERVING = "serving";
    private static final char LENGTH_END = ':';
    private static final char LIST_SEPARATOR = ',';

    private final String nonce;
    private final FormatVersion format;
    private final long generation;
    private final SortedMap<String, String> pathIndexes;
    private final List<String> valuePaths;
    private final long shard;
    private final List<Long> parents;
    private final ShardRole state;
    private final Range<Token> slice;
    private final int splitFactor;
    private final List<DedicatedPath> dedicatedPaths;
    private final long bootCounter;
    private final long journalSequence;

    /**
     * @param nonce the creation nonce of the document index
     * @param format the format of the files of the shard
     * @param generation the id of the generation of the shard
     * @param pathIndexes the nonce of each path index of the generation, by the name of the index
     * @param valuePaths of the document index, in the escaped form of the expressions
     * @param shard the id of the shard
     * @param parents the ids of the shards that it was made from or will replace
     * @param state whether the shard is being built or serves
     * @param slice the tokens of the shard
     * @param splitFactor in hundredths of the target: the shard splits when it holds the target times this over 100.
     * The writer draws it from 150 to 250; any value that is not negative is read, as the journal does
     * @param dedicatedPaths in the order in which they were added
     * @param bootCounter the boot counter of the node when the commit was made
     * @param journalSequence the last sequence of the journal that was durable when the commit began
     */
    public ShardCommitData(String nonce,
                           FormatVersion format,
                           long generation,
                           Map<String, String> pathIndexes,
                           List<String> valuePaths,
                           long shard,
                           List<Long> parents,
                           ShardRole state,
                           Range<Token> slice,
                           int splitFactor,
                           List<DedicatedPath> dedicatedPaths,
                           long bootCounter,
                           long journalSequence)
    {
        if (!IndexOptions.isNonce(nonce))
            throw new IllegalArgumentException("Not a nonce: " + nonce);
        this.nonce = nonce;
        this.format = Objects.requireNonNull(format);
        this.generation = checkId(GENERATION, generation);
        for (String pathIndexNonce : pathIndexes.values())
        {
            if (!IndexOptions.isNonce(pathIndexNonce))
                throw new IllegalArgumentException("Not a nonce: " + pathIndexNonce);
        }
        this.pathIndexes = Collections.unmodifiableSortedMap(new TreeMap<>(pathIndexes));
        this.valuePaths = List.copyOf(valuePaths);
        this.shard = checkId(SHARD, shard);
        for (long parent : parents)
            checkId(PARENTS, parent);
        this.parents = List.copyOf(parents);
        this.state = Objects.requireNonNull(state);
        this.slice = Objects.requireNonNull(slice);
        this.splitFactor = (int) checkId(SPLIT_FACTOR, splitFactor);
        this.dedicatedPaths = List.copyOf(dedicatedPaths);
        this.bootCounter = checkId(BOOT_COUNTER, bootCounter);
        this.journalSequence = checkId(JOURNAL_SEQUENCE, journalSequence);
    }

    private static long checkId(String name, long value)
    {
        if (value < 0)
            throw new IllegalArgumentException("A negative " + name + ": " + value);
        return value;
    }

    /**
     * @return the data of a later commit of the same shard
     */
    public ShardCommitData next(Map<String, String> pathIndexes,
                                ShardRole state,
                                List<DedicatedPath> dedicatedPaths,
                                long bootCounter,
                                long journalSequence)
    {
        return new ShardCommitData(nonce, format, generation, pathIndexes, valuePaths, shard, parents, state, slice,
                                   splitFactor, dedicatedPaths, bootCounter, journalSequence);
    }

    /**
     * @param maintainedVectorIndexes the nonces of the vector indexes that the writer of the commit maintains: never
     * those of the commit that was opened
     */
    public CommitData toCommitData(IPartitioner partitioner, Set<String> maintainedVectorIndexes)
    {
        Map<String, String> data = new HashMap<>();
        data.put(NONCE, nonce);
        data.put(FORMAT, format.major() + "." + format.minor());
        data.put(GENERATION, Long.toString(generation));
        StringBuilder indexes = new StringBuilder();
        for (Map.Entry<String, String> index : pathIndexes.entrySet())
        {
            appendString(indexes, index.getKey());
            appendString(indexes, index.getValue());
        }
        data.put(PATH_INDEXES, indexes.toString());
        StringBuilder objects = new StringBuilder();
        for (String path : valuePaths)
            appendString(objects, path);
        data.put(VALUE_PATHS, objects.toString());
        data.put(SHARD, Long.toString(shard));
        StringBuilder ids = new StringBuilder();
        for (long parent : parents)
        {
            if (ids.length() > 0)
                ids.append(LIST_SEPARATOR);
            ids.append(parent);
        }
        data.put(PARENTS, ids.toString());
        data.put(STATE, state == ShardRole.SERVING ? SERVING : BUILDING);
        Token.TokenFactory tokens = partitioner.getTokenFactory();
        StringBuilder range = new StringBuilder();
        appendString(range, tokens.toString(slice.left));
        appendString(range, tokens.toString(slice.right));
        data.put(SLICE, range.toString());
        data.put(SPLIT_FACTOR, Integer.toString(splitFactor));
        StringBuilder paths = new StringBuilder();
        for (DedicatedPath path : dedicatedPaths)
        {
            paths.append(marks(path));
            appendString(paths, path.path());
        }
        data.put(DEDICATED_PATHS, paths.toString());
        data.put(BOOT_COUNTER, Long.toString(bootCounter));
        data.put(JOURNAL_SEQUENCE, Long.toString(journalSequence));
        return new CommitData(data, maintainedVectorIndexes);
    }

    /** The marks of a path as one digit: 1 for "declared", 2 for "both". */
    private static char marks(DedicatedPath path)
    {
        return (char) ('0' + (path.isDeclared() ? 1 : 0) + (path.isBoth() ? 2 : 0));
    }

    /** A string as its length in UTF-16 units, a colon and its characters, so that any character can be in it. */
    private static void appendString(StringBuilder to, String value)
    {
        to.append(value.length()).append(LENGTH_END).append(value);
    }

    /**
     * Reads the data of a commit. Entries that this release does not know are ignored: a later minor format adds them.
     *
     * @throws UnsupportedShardFormatException when the commit has a major format that this release cannot read: the
     * shard is not damaged, and must be left as it is
     * @throws IllegalArgumentException when an entry is missing or not in the form that the writer writes: the commit
     * was not written by the index, or is damaged
     */
    public static ShardCommitData read(CommitData commit, IPartitioner partitioner)
    {
        Map<String, String> data = commit.userData();
        FormatVersion format = format(get(data, FORMAT));
        if (!format.isReadable())
            throw new UnsupportedShardFormatException(format);

        Reader indexes = new Reader(PATH_INDEXES, get(data, PATH_INDEXES));
        Map<String, String> pathIndexes = new HashMap<>();
        String previous = null;
        while (!indexes.isAtEnd())
        {
            String name = indexes.string();
            // in the order of the names, as they are written: a name that is there twice is out of order too
            if (previous != null && name.compareTo(previous) <= 0)
                throw malformed(PATH_INDEXES, "the index " + name + " is not after " + previous);
            pathIndexes.put(name, indexes.string());
            previous = name;
        }

        Reader objects = new Reader(VALUE_PATHS, get(data, VALUE_PATHS));
        Set<String> valuePaths = new LinkedHashSet<>();
        while (!objects.isAtEnd())
        {
            String path = objects.string();
            if (!valuePaths.add(path))
                throw malformed(VALUE_PATHS, "the path " + path + " is there twice");
        }

        List<Long> parents = new ArrayList<>();
        String ids = get(data, PARENTS);
        if (!ids.isEmpty())
        {
            for (String id : ids.split(String.valueOf(LIST_SEPARATOR), -1))
                parents.add(number(PARENTS, id));
        }

        ShardRole state;
        String stateName = get(data, STATE);
        if (stateName.equals(SERVING))
            state = ShardRole.SERVING;
        else if (stateName.equals(BUILDING))
            state = ShardRole.BUILDING;
        else
            throw malformed(STATE, stateName);

        Reader range = new Reader(SLICE, get(data, SLICE));
        String left = range.string();
        String right = range.string();
        if (!range.isAtEnd())
            throw malformed(SLICE, "more than two tokens");
        Token.TokenFactory tokens = partitioner.getTokenFactory();
        Range<Token> slice = new Range<>(token(tokens, left), token(tokens, right));

        Reader paths = new Reader(DEDICATED_PATHS, get(data, DEDICATED_PATHS));
        List<DedicatedPath> dedicatedPaths = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        while (!paths.isAtEnd())
        {
            int marks = paths.character() - '0';
            if (marks < 0 || marks > 3)
                throw malformed(DEDICATED_PATHS, "unknown marks");
            String path = paths.string();
            if (!seen.add(path))
                throw malformed(DEDICATED_PATHS, "the path " + path + " is there twice");
            dedicatedPaths.add(new DedicatedPath(path, (marks & 1) != 0, (marks & 2) != 0));
        }

        try
        {
            return new ShardCommitData(get(data, NONCE),
                                       format,
                                       number(GENERATION, get(data, GENERATION)),
                                       pathIndexes,
                                       List.copyOf(valuePaths),
                                       number(SHARD, get(data, SHARD)),
                                       parents,
                                       state,
                                       slice,
                                       Math.toIntExact(number(SPLIT_FACTOR, get(data, SPLIT_FACTOR))),
                                       dedicatedPaths,
                                       number(BOOT_COUNTER, get(data, BOOT_COUNTER)),
                                       number(JOURNAL_SEQUENCE, get(data, JOURNAL_SEQUENCE)));
        }
        catch (ArithmeticException e)
        {
            throw malformed(SPLIT_FACTOR, e.getMessage());
        }
    }

    /** Only the form that the token factory writes. */
    private static Token token(Token.TokenFactory tokens, String text)
    {
        Token token;
        try
        {
            token = tokens.fromString(text);
        }
        catch (RuntimeException e)
        {
            throw new IllegalArgumentException("The entry " + SLICE + " of the commit is malformed: " + e.getMessage(),
                                               e);
        }
        if (!tokens.toString(token).equals(text))
            throw malformed(SLICE, text);
        return token;
    }

    private static String get(Map<String, String> data, String name)
    {
        String value = data.get(name);
        if (value == null)
            throw new IllegalArgumentException("The commit has no entry " + name);
        return value;
    }

    private static FormatVersion format(String value)
    {
        int dot = value.indexOf('.');
        if (dot < 0)
            throw malformed(FORMAT, value);
        try
        {
            long major = number(FORMAT, value.substring(0, dot));
            long minor = number(FORMAT, value.substring(dot + 1));
            return new FormatVersion(Math.toIntExact(major), Math.toIntExact(minor));
        }
        catch (IllegalArgumentException | ArithmeticException e)
        {
            throw malformed(FORMAT, value);
        }
    }

    /** Only the form of {@link Long#toString(long)}: no sign but a minus, no leading zero. */
    private static long number(String name, String value)
    {
        try
        {
            long number = Long.parseLong(value);
            if (Long.toString(number).equals(value))
                return number;
        }
        catch (NumberFormatException e)
        {
            // malformed below
        }
        throw malformed(name, value);
    }

    private static IllegalArgumentException malformed(String name, String detail)
    {
        return new IllegalArgumentException("The entry " + name + " of the commit is malformed: " + detail);
    }

    /** Reads the strings that {@link #appendString} wrote. */
    private static final class Reader
    {
        private final String name;
        private final String value;
        private int position;

        Reader(String name, String value)
        {
            this.name = name;
            this.value = value;
        }

        boolean isAtEnd()
        {
            return position == value.length();
        }

        char character()
        {
            if (isAtEnd())
                throw malformed(name, "it ends early");
            return value.charAt(position++);
        }

        String string()
        {
            int end = value.indexOf(LENGTH_END, position);
            if (end < 0)
                throw malformed(name, "a length without its end");
            long length = number(name, value.substring(position, end));
            if (length < 0 || length > value.length() - end - 1)
                throw malformed(name, "a length of " + length);
            position = end + 1 + (int) length;
            return value.substring(end + 1, position);
        }
    }

    public String nonce()
    {
        return nonce;
    }

    public FormatVersion format()
    {
        return format;
    }

    public long generation()
    {
        return generation;
    }

    /**
     * @return the nonce of each path index of the generation, by the name of the index
     */
    public SortedMap<String, String> pathIndexes()
    {
        return pathIndexes;
    }

    /**
     * @return the value paths of the document index, in the escaped form of the expressions
     */
    public List<String> valuePaths()
    {
        return valuePaths;
    }

    public long shard()
    {
        return shard;
    }

    public List<Long> parents()
    {
        return parents;
    }

    public ShardRole state()
    {
        return state;
    }

    public Range<Token> slice()
    {
        return slice;
    }

    public int splitFactor()
    {
        return splitFactor;
    }

    public List<DedicatedPath> dedicatedPaths()
    {
        return dedicatedPaths;
    }

    public long bootCounter()
    {
        return bootCounter;
    }

    public long journalSequence()
    {
        return journalSequence;
    }

    @Override
    public boolean equals(Object other)
    {
        if (!(other instanceof ShardCommitData))
            return false;
        ShardCommitData that = (ShardCommitData) other;
        return nonce.equals(that.nonce) && format.equals(that.format) && generation == that.generation
               && pathIndexes.equals(that.pathIndexes) && valuePaths.equals(that.valuePaths)
               && shard == that.shard && parents.equals(that.parents)
               && state == that.state && slice.equals(that.slice) && splitFactor == that.splitFactor
               && samePaths(dedicatedPaths, that.dedicatedPaths)
               && bootCounter == that.bootCounter && journalSequence == that.journalSequence;
    }

    private static boolean samePaths(List<DedicatedPath> paths, List<DedicatedPath> others)
    {
        if (paths.size() != others.size())
            return false;
        for (int i = 0; i < paths.size(); i++)
        {
            DedicatedPath path = paths.get(i);
            DedicatedPath other = others.get(i);
            if (!path.path().equals(other.path()) || path.isDeclared() != other.isDeclared()
                || path.isBoth() != other.isBoth())
                return false;
        }
        return true;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(nonce, generation, shard, slice, bootCounter, journalSequence);
    }

    @Override
    public String toString()
    {
        return "shard " + shard + " of generation " + generation + " (" + state + ", " + slice + ") of " + nonce;
    }
}
