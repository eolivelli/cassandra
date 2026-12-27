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

package org.apache.cassandra.index.json.builds;

import javax.annotation.Nullable;

/**
 * What the builds of an index do at one moment. Immutable.
 */
public final class BuildProgress
{
    @Nullable
    private final Integer percent;
    private final boolean stopped;
    @Nullable
    private final String failure;

    BuildProgress(@Nullable Integer percent, boolean stopped, @Nullable String failure)
    {
        this.percent = percent;
        this.stopped = stopped;
        this.failure = failure;
    }

    /**
     * @return how much of the build that runs is done, each shard counted as much as another; null when none runs
     */
    @Nullable
    public Integer percent()
    {
        return percent;
    }

    /**
     * @return whether the user stopped the last build, and none starts before a rebuild, a truncate or a restart
     */
    public boolean isStopped()
    {
        return stopped;
    }

    /**
     * @return why the last build failed, while it waits to be tried again; null when none does
     */
    @Nullable
    public String failure()
    {
        return failure;
    }
}
