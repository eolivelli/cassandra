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

import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;

/**
 * The switches of the index of a table, its overrides and the format it writes.
 */
public final class Settings extends JournalValue
{
    private final boolean isDisabled;
    private final boolean areReadsDisabled;
    private final boolean areBuildsPaused;
    private final SortedMap<String, String> overrides;
    private final FormatVersion formatWritten;

    /**
     * @param overrides the values of the settings overridden for the table, by name; a name a release does not know is
     * kept
     */
    public Settings(boolean isDisabled,
                    boolean areReadsDisabled,
                    boolean areBuildsPaused,
                    Map<String, String> overrides,
                    FormatVersion formatWritten)
    {
        this.isDisabled = isDisabled;
        this.areReadsDisabled = areReadsDisabled;
        this.areBuildsPaused = areBuildsPaused;
        this.overrides = Ids.map(overrides);
        this.formatWritten = Objects.requireNonNull(formatWritten);
    }

    public boolean isDisabled()
    {
        return isDisabled;
    }

    public boolean areReadsDisabled()
    {
        return areReadsDisabled;
    }

    public boolean areBuildsPaused()
    {
        return areBuildsPaused;
    }

    public SortedMap<String, String> overrides()
    {
        return overrides;
    }

    public FormatVersion formatWritten()
    {
        return formatWritten;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "isDisabled", isDisabled, "areReadsDisabled", areReadsDisabled,
                             "areBuildsPaused", areBuildsPaused, "overrides", overrides, "formatWritten",
                                 formatWritten };
    }
}
