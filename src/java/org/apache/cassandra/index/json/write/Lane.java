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

package org.apache.cassandra.index.json.write;

/**
 * The lanes of the queue of a shard, in the order in which an indexer thread serves them. Two entries of one key in
 * two lanes can be applied in another order than they arrived. In each lane the entries are in their order of arrival.
 */
public enum Lane
{
    /** The write entries of a memtable that is being flushed: the flush waits for them. */
    FLUSHING,
    /** The refresh entries that carry the epoch of a memtable that is being flushed: the flush waits for them too. */
    FLUSHING_REFRESH,
    /** The other live writes. */
    LIVE,
    /** The keys whose base row is read when the entry is applied. */
    REFRESH,
    /** The entries of builds, streams and rescans. */
    BUILD
}
