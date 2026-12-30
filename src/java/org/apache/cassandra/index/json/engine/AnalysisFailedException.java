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

package org.apache.cassandra.index.json.engine;

import javax.annotation.Nullable;

/**
 * An analyzer failed on a text, which it always does on that one. The tokens of the text are not known.
 */
public final class AnalysisFailedException extends RuntimeException
{
    @Nullable
    private final String index;

    public AnalysisFailedException(Throwable cause)
    {
        this(null, cause);
    }

    /**
     * @param index the path index with the analyzer, as {@code keyspace.table.index}
     */
    public AnalysisFailedException(@Nullable String index, Throwable cause)
    {
        // the message of the cause can have words of the text
        super("An analyzer " + (index == null ? "" : "of the path index " + index + ' ') + "failed on a text: " +
              cause.getClass().getName(), cause);
        this.index = index;
    }

    /** @return null when the analyzer was not used for an index */
    @Nullable
    public String index()
    {
        return index;
    }
}
