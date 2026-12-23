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

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.lucene95.Lucene95Codec;

/**
 * The formats in which the segments of a shard are written. The name of the codec and of each format is in the files,
 * and is how they are found again to read them.
 */
final class ShardCodec
{
    private ShardCodec()
    {
    }

    /**
     * It does not depend on the default codec of the process, which anybody can change.
     */
    static Codec create()
    {
        return new Lucene95Codec();
    }
}
