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

import java.io.IOException;

/**
 * The engine of a shard has failed and cannot be used any more, see {@link ShardEngine}, a shard cannot be
 * opened, or the files of a commit are damaged.
 */
public class EngineFailedException extends IOException
{
    public enum Reason
    {
        /** The files of the last commit are not known to be damaged: the shard can be opened at it. */
        FAILED,

        /**
         * Files of the shard are damaged or missing, or it is a part of a split that has not ended: opening the last
         * commit again does not help.
         */
        CORRUPT,

        /**
         * The last commit was written by a version of the library, or with a format of the index, that this release
         * does not have, because it is newer or too old. It is not damaged.
         */
        UNSUPPORTED_FORMAT
    }

    private final Reason reason;

    public EngineFailedException(String message, Reason reason, Throwable cause)
    {
        super(message, cause);
        this.reason = reason;
    }

    public Reason reason()
    {
        return reason;
    }
}
