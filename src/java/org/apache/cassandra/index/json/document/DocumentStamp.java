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

package org.apache.cassandra.index.json.document;

import org.apache.cassandra.index.json.model.DocumentVersion;

/**
 * Which write a document stands for.
 */
public final class DocumentStamp
{
    final DocumentVersion version;
    final long epoch;
    final boolean isLate;

    /**
     * @param epoch of the memtable that holds the version, 0 when an sstable holds it
     * @param isLate whether the write may have been accepted after a deletion that is no longer known
     */
    public DocumentStamp(DocumentVersion version, long epoch, boolean isLate)
    {
        this.version = version;
        this.epoch = epoch;
        this.isLate = isLate;
    }

    public DocumentVersion version()
    {
        return version;
    }

    public long epoch()
    {
        return epoch;
    }

    public boolean isLate()
    {
        return isLate;
    }
}
