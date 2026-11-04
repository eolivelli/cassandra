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
package org.apache.cassandra.io.sstable.format;

import org.apache.cassandra.db.EncodingVersion;


/**
 * A set of feature flags associated with a SSTable format
 *
 * versions are denoted as [major][minor].  Minor versions must be forward-compatible:
 * new fields are allowed in e.g. the metadata component, but fields can't be removed
 * or have their size changed.
 *
 * Minor versions were introduced with version "hb" for Cassandra 1.0.3; prior to that,
 * we always incremented the major version.
 *
 */
public abstract class Version
{
    protected final String version;
    protected final SSTableFormat format;
    protected Version(SSTableFormat format, String version)
    {
        this.format = format;
        this.version = version;
    }

    public abstract boolean isLatestVersion();

    public abstract EncodingVersion encodingVersion(); // Only use by storage that 'storeRows' so far

    public abstract boolean hasCommitLogLowerBound();

    public abstract boolean hasCommitLogIntervals();

    public abstract boolean hasMaxCompressedLength();

    public abstract boolean hasPendingRepair();

    public abstract boolean hasMetadataChecksum();

    public abstract boolean indicesAreEncrypted();

    public abstract boolean metadataAreEncrypted();

    /**
     * Returns true if this sstable version supports zero copy streaming (DB-424), false otherwise.
     */
    public abstract boolean supportsZeroCopy();

    /**
     * Checks if the SSTable format metadata contains the max value length of variable-length columns.
     *
     * @return {@code true} if the format contains max column value lengths, {@code false} otherwise
     */
    public abstract boolean hasMaxColumnValueLengths();

    /**
     * The old bloom filter format serializes its bitset data as BIG_ENDIAN longs, the new one uses the
     * same format as in memory (serializes as bytes).
     *
     * @return True if the bloom filter file is in the old serialization format
     */
    public abstract boolean hasOldBfFormat();

    /**
     * Whether sstables of this version store incremental NodeSync Metadata.
     */
    public abstract boolean hasIncrementalNodeSyncMetadata();

    /**
     * If the sstable has legacy min/max encoding (so {@code !hasImprovedMinMax()}), whether those can be used (that
     * is, are they post DB-3691/CASSANDRA-14861). Should be ignored completely if {@code hasImprovedMinMax()}
     */
    public abstract boolean hasAccurateLegacyMinMax();

    /**
     * If the sstable has improved min/max encoding (introduced by DB-3691).
     */
    public abstract boolean hasImprovedMinMax();

    /**
     * Records in th stats if the sstable has any partition deletions.
     */
    public abstract boolean hasPartitionLevelDeletionsPresenceMarker();

    public abstract boolean hasOriginatingHostId();

    /**
     * If the sstables have the isTransient flag.
     */
    public abstract boolean hasIsTransient();

    /**
     * If the sstable has token space coverage data.
     */
    public abstract boolean hasTokenSpaceCoverage();

    public String getVersion()
    {
        return version;
    }

    public SSTableFormat.Type getType()
    {
        return format.getType();
    }

    public SSTableFormat getSSTableFormat()
    {
        return format;
    }

    abstract public boolean isCompatible();

    @Override
    public String toString()
    {
        return version;
    }


    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        Version version1 = (Version) o;

        if (version != null ? !version.equals(version1.version) : version1.version != null) return false;

        return true;
    }

    @Override
    public int hashCode()
    {
        return version != null ? version.hashCode() : 0;
    }
}
