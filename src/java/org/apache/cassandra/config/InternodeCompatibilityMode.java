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

package org.apache.cassandra.config;

/**
 * Which foreign internode dialect this node is willing to speak, on top of its own.
 * <p>
 * {@link #DSE_6} is a transitional mode for the in-place upgrade of a DataStax Enterprise 6.9 (or 6.8)
 * cluster: while it is on, the node accepts and initiates connections with DSE peers using the
 * pre-4.0 handshake and the Cassandra 3.0.14 messaging dialect (version 11), publishes gossip
 * values DSE can parse, refuses the operations that cannot work across the two products (streaming,
 * repair, schema changes) and keeps its on-disk output readable by DSE so that a node can be rolled
 * back. It composes with {@code storage_compatibility_mode}, which must be {@code HCD_1}.
 * <p>
 * The mode is removed with a rolling restart once every node runs this software.
 */
public enum InternodeCompatibilityMode
{
    /** Only the native dialects of this software; the default. */
    NONE,

    /** DataStax Enterprise 6.8/6.9 peers are accepted; see the class comment. */
    DSE_6;

    /**
     * The trie index format version written while in {@link #DSE_6} mode: DSE's own current version.
     * DSE decodes every trie index with its own byte-comparable encoding, so a file written in a
     * newer version would be unreadable after a rollback, however compatible its metadata is.
     */
    public static final String DSE_6_TRIE_INDEX_FORMAT_VERSION = "bb";

    public boolean isDse6()
    {
        return this == DSE_6;
    }
}
