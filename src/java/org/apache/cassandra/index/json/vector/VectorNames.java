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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.Bytes;

/**
 * What the documents say of the vectors whose ids they name. They are read after the last write that can name a vector of
 * the segment, one that waits in a {@link VectorStore.Writer} included: a vector without a name is absent for good.
 */
public interface VectorNames
{
    final class Name
    {
        final long token;
        final Bytes key;

        public Name(long token, Bytes key)
        {
            this.token = token;
            this.key = key;
        }
    }

    Name NONE = new Name(0, Bytes.wrap());

    /**
     * Called several times for each id, and mostly in ascending order. The answer for an id does not change.
     *
     * @return {@code null} when no document names the id
     */
    @Nullable
    Name find(long id) throws IOException;
}
