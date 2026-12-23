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
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;

/**
 * A generation of the shards of a table: its state and the definitions it was built with.
 */
public final class Generation extends JournalValue
{
    /** A new state needs a new major format: a reader refuses a code it does not know. */
    public enum State implements Coded
    {
        BUILDING(0), SERVING(1);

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
    private final State state;
    private final IndexDefinition documentIndex;
    private final List<IndexDefinition> pathIndexes;
    private final SortedMap<String, String> analyzerVersions;
    private final FormatVersion format;

    /**
     * @param analyzerVersions the version of each analyzer, by its name
     * @param format the format the generation is written in
     */
    public Generation(long id,
                      State state,
                      IndexDefinition documentIndex,
                      List<IndexDefinition> pathIndexes,
                      Map<String, String> analyzerVersions,
                      FormatVersion format)
    {
        this.id = Ids.check(id);
        this.state = Objects.requireNonNull(state);
        this.documentIndex = Objects.requireNonNull(documentIndex);
        this.pathIndexes = Ids.list(pathIndexes);
        this.analyzerVersions = Ids.map(analyzerVersions);
        this.format = Objects.requireNonNull(format);
    }

    public long id()
    {
        return id;
    }

    public State state()
    {
        return state;
    }

    public IndexDefinition documentIndex()
    {
        return documentIndex;
    }

    public List<IndexDefinition> pathIndexes()
    {
        return pathIndexes;
    }

    public SortedMap<String, String> analyzerVersions()
    {
        return analyzerVersions;
    }

    public FormatVersion format()
    {
        return format;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "id", id, "state", state, "documentIndex", documentIndex, "pathIndexes", pathIndexes,
                             "analyzerVersions", analyzerVersions, "format", format };
    }
}
