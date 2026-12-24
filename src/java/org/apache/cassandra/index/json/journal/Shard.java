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

package org.apache.cassandra.index.json.journal;

import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * A shard, with all that the journal holds of it.
 */
public final class Shard extends JournalValue
{
    public enum State implements Coded
    {
        BUILDING(0), SERVING(1), FAILED(2);

        private final int code;

        State(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    private final long id;
    private final long generation;
    private final Range<Token> slice;
    private final String dataDirectory;
    private final int splitFactor;
    private final String luceneVersion;
    private final CodedValue<State> state;
    private final List<Long> replaces;
    @Nullable
    private final String failure;
    private final boolean isCorrupt;
    private final int attempts;

    /**
     * @param dataDirectory the data directory where it was created: a hint, since a shard is looked for in every data
     * directory of the table
     * @param splitFactor in hundredths of the target: the shard splits when it holds the target times this over 100
     * @param luceneVersion the version of Lucene that created it
     * @param replaces the ids of the shards it will replace
     * @param failure the reason of its last failure, {@code null} when it has none; cut to
     * {@link Ids#MAX_REASON_BYTES} in UTF-8
     * @param isCorrupt whether its files are corrupt
     * @param attempts the number of failures counted toward the limit of rebuilds
     */
    public Shard(long id,
                 long generation,
                 Range<Token> slice,
                 String dataDirectory,
                 int splitFactor,
                 String luceneVersion,
                 CodedValue<State> state,
                 List<Long> replaces,
                 @Nullable String failure,
                 boolean isCorrupt,
                 int attempts)
    {
        this.id = Ids.check(id);
        this.generation = Ids.check(generation);
        this.slice = Objects.requireNonNull(slice);
        this.dataDirectory = Objects.requireNonNull(dataDirectory);
        this.splitFactor = Ids.check(splitFactor);
        this.luceneVersion = Objects.requireNonNull(luceneVersion);
        this.state = Objects.requireNonNull(state);
        for (long shard : replaces)
            Ids.check(shard);
        this.replaces = Ids.list(replaces);
        this.failure = failure == null ? null : Ids.reason(failure);
        this.isCorrupt = isCorrupt;
        this.attempts = Ids.check(attempts);
    }

    public long id()
    {
        return id;
    }

    public long generation()
    {
        return generation;
    }

    public Range<Token> slice()
    {
        return slice;
    }

    public String dataDirectory()
    {
        return dataDirectory;
    }

    public int splitFactor()
    {
        return splitFactor;
    }

    public String luceneVersion()
    {
        return luceneVersion;
    }

    public CodedValue<State> state()
    {
        return state;
    }

    public List<Long> replaces()
    {
        return replaces;
    }

    @Nullable
    public String failure()
    {
        return failure;
    }

    public boolean isCorrupt()
    {
        return isCorrupt;
    }

    public int attempts()
    {
        return attempts;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "id", id, "generation", generation, "slice", slice, "dataDirectory", dataDirectory,
                             "splitFactor", splitFactor, "luceneVersion", luceneVersion, "state", state,
                             "replaces", replaces, "failure", failure, "isCorrupt", isCorrupt, "attempts", attempts };
    }
}
