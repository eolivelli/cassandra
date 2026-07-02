/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.disk;

import javax.annotation.Nullable;

/**
 * A {@link PostingList} that can also report the ordered token positions of the current posting, i.e. the
 * positions at which the posting's term occurred within the analyzed value of the posting's row.
 * <p>
 * This is the write-path carrier for the {@code POSITIONS} on-disk component (the {@code 'index_positions'}
 * index option): {@link RAMPostingSlices} produces such posting lists during compaction/full index builds, and
 * {@link org.apache.cassandra.index.sai.disk.v1.PositionsWriter} consumes them while the postings are written.
 * <p>
 * Unlike {@link #frequency()}, which is capped at 255 when serialized by
 * {@link org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter}, the returned positions always reflect
 * the true token count.
 */
public interface PostingListWithPositions extends PostingList
{
    /**
     * @return the ordered (ascending) token positions of the term in the row most recently returned by
     * {@link #nextPosting()}, or {@code null} if positions are not being tracked by this posting list.
     */
    @Nullable
    int[] positions();
}
