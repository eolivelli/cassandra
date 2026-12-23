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

import java.util.Objects;

/**
 * What lacks rows: a generation, or a shard that is being built beside the one it will replace.
 */
public final class Target extends JournalValue
{
    /** A new kind needs a new major format: a reader refuses a code it does not know. */
    public enum Kind implements Coded
    {
        GENERATION(0), SHARD(1);

        private final int code;

        Kind(int code)
        {
            this.code = code;
        }

        @Override
        public int code()
        {
            return code;
        }
    }

    private final Kind kind;
    private final long id;

    public Target(Kind kind, long id)
    {
        this.kind = Objects.requireNonNull(kind);
        this.id = Ids.check(id);
    }

    public static Target generation(long id)
    {
        return new Target(Kind.GENERATION, id);
    }

    public static Target shard(long id)
    {
        return new Target(Kind.SHARD, id);
    }

    public Kind kind()
    {
        return kind;
    }

    public long id()
    {
        return id;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "kind", kind, "id", id };
    }
}
