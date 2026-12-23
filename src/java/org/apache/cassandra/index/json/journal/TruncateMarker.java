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

/**
 * A truncate that has started and is not cleared yet.
 */
public final class TruncateMarker extends JournalValue
{
    /**
     * The steps of a truncate. A cleared one leaves no marker. A new step needs a new major format: a reader refuses a
     * code it does not know.
     */
    public enum Step implements Coded
    {
        STARTED(0), APPLIED(1), CLEARED(2);

        private final int code;

        Step(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    private final Step step;
    private final long truncatedAt;
    private final List<TruncatedSSTables> sstables;

    /**
     * @param step not cleared
     * @param truncatedAt the time of the truncation, in milliseconds
     * @param sstables the live sstables that the truncate drops, by data directory
     */
    public TruncateMarker(Step step, long truncatedAt, List<TruncatedSSTables> sstables)
    {
        if (step == Step.CLEARED)
            throw new IllegalArgumentException("A cleared truncate has no marker");
        this.step = Objects.requireNonNull(step);
        this.truncatedAt = truncatedAt;
        this.sstables = Ids.list(sstables);
    }

    public Step step()
    {
        return step;
    }

    public long truncatedAt()
    {
        return truncatedAt;
    }

    public List<TruncatedSSTables> sstables()
    {
        return sstables;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "step", step, "truncatedAt", truncatedAt, "sstables", sstables };
    }
}
