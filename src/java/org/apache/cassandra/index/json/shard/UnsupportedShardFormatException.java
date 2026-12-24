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

import org.apache.cassandra.index.json.journal.FormatVersion;

/**
 * The commit of a shard was written in a major format that this release cannot read. It is not damage: the shard is
 * left as it is, neither replaced nor moved aside, and the index is disabled as for a journal of that format, until a
 * release that reads it is back.
 */
public final class UnsupportedShardFormatException extends RuntimeException
{
    private final FormatVersion format;

    UnsupportedShardFormatException(FormatVersion format)
    {
        super("The commit has the format " + format.major() + '.' + format.minor() +
              ", which this release cannot read");
        this.format = format;
    }

    public FormatVersion format()
    {
        return format;
    }
}
