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
package org.apache.cassandra.io.sstable.format.big;

import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Collection;
import java.util.Set;
import java.util.regex.Pattern;

import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EncodingVersion;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableWriterCreationHelper;
import org.apache.cassandra.io.sstable.format.PartitionIndexIterator;
import org.apache.cassandra.io.sstable.format.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.Pair;

/**
 * Legacy bigtable format
 */
public class BigFormat implements SSTableFormat
{
    public static final BigFormat instance = new BigFormat();
    public static final Version latestVersion = new BigVersion(BigVersion.current_version);
    public static final Version ossDowngradeVersion = new BigVersion(BigVersion.ossDowngradeVersion);
    static final ReaderFactory readerFactory = new ReaderFactory();
    static final WriterFactory writerFactory = new WriterFactory();

    private static final Pattern VALIDATION = Pattern.compile("[a-z]+");

    BigFormat()
    {

    }

    @Override
    public Type getType()
    {
        return Type.BIG;
    }

    @Override
    public Version getLatestVersion()
    {
        return latestVersion;
    }

    @Override
    public Version getVersion(String version)
    {
        return new BigVersion(version);
    }

    @Override
    public boolean validateVersion(String ver)
    {
        return ver != null && VALIDATION.matcher(ver).matches();
    }

    @Override
    public SSTableWriter.Factory getWriterFactory()
    {
        return writerFactory;
    }

    @Override
    public SSTableReader.Factory getReaderFactory()
    {
        return readerFactory;
    }

    // Data, primary index and row index (which may be 0-length) are required.
    // For the 3.0+ sstable format, the (misnomed) stats component hold the serialization header which we need to deserialize the sstable content
    static Set<Component> REQUIRED_COMPONENTS = ImmutableSet.of(Component.DATA, Component.PRIMARY_INDEX, Component.SUMMARY, Component.STATS);

    static class WriterFactory extends SSTableWriter.Factory
    {
        @Override
        public SSTableWriter open(Descriptor descriptor,
                                  SSTableWriterCreationHelper helper,
                                  Collection<SSTableFlushObserver> observers,
                                  Set<Component> indexComponents,
                                  LifecycleNewTracker sstableTracker)
        {
            return new BigTableWriter(descriptor, helper, observers, indexComponents, sstableTracker);
        }
    }

    static class ReaderFactory extends SSTableReader.Factory
    {
        @Override
        public BigTableReader open(Descriptor descriptor, Set<Component> components, TableMetadataRef metadata, Long maxDataAge, StatsMetadata sstableMetadata, SSTableReader.OpenReason openReason, SerializationHeader header)
        {
            return new BigTableReader(descriptor, components, metadata, maxDataAge, sstableMetadata, openReason, header);
        }

        @Override
        public PartitionIndexIterator keyIterator(Descriptor descriptor, TableMetadata metadata)
        {
            try (FileHandle.Builder iBuilder = SSTableReader.indexFileHandleBuilder(descriptor, metadata, Component.PRIMARY_INDEX, false);
                 FileHandle iFile = iBuilder.complete())
            {
                return new PartitionIterator(iFile, metadata.partitioner, null, descriptor.version);
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }

        @Override
        public Pair<DecoratedKey, DecoratedKey> getKeyRange(Descriptor descriptor, IPartitioner partitioner)
        throws IOException
        {
            File summariesFile = descriptor.filenameFor(Component.SUMMARY);
            if (!summariesFile.exists())
                return null;

            try (DataInputStream iStream = new DataInputStream(Files.newInputStream(summariesFile.toPath())))
            {
                return new IndexSummary.IndexSummarySerializer().deserializeFirstLastKey(iStream, partitioner);
            }
        }

        @Override
        public Set<Component> requiredComponents()
        {
            return REQUIRED_COMPONENTS;
        }
    }

    // versions are denoted as [major][minor].  Minor versions must be forward-compatible:
    // new fields are allowed in e.g. the metadata component, but fields can't be removed
    // or have their size changed.
    //
    // Minor versions were introduced with version "hb" for Cassandra 1.0.3; prior to that,
    // we always incremented the major version.
    static class BigVersion extends Version
    {
        /**
         * The "big" format type sstable version that {@link BigTableWriter} is able to write.
         * This is not necessarily the same version as {@link #current_version}, which is in DSE the "big"
         * format type sstable version that {@link BigTableReader} is able to read.
         */
        static final String ossDowngradeVersion = "me";

        public static final String current_version = "me";
        // OSS version 'na' has been intentionally disabled as OSS C* 4.0 was not released when DSE 6.0
        // was released and therefore the sstable version 'na' could still change.
        // By setting 'current_version = "mc"' all newer sstable versions, including 'na', are considered
        // incompatible.
        // It _might_ be safe to enable it later... maybe...
        // public static final String current_version = "na";

        public static final String earliest_supported_version = "ma";

        // ma (3.0.0): swap bf hash order
        //             store rows natively
        // mb (3.0.7, 3.7): commit log lower bound included
        // mc (3.0.8, 3.9): commit log intervals included
        // md (3.0.18, 3.11.4): corrected sstable min/max clustering
        // me: added hostId of the node from which the sstable originated

        // na (4.0.0): uncompressed chunks, pending repair session, checksummed sstable metadata file, new BloomFilter format, hostId of the node from which the sstable originated
        // ^^ UNSUPPORTED IN DSE 6.0 as OSS C* 4.0 has not been released
        //
        // NOTE: when adding a new version, please add that to LegacySSTableTest, too.

        private final boolean isLatestVersion;
        private final EncodingVersion encodingVersion;
        private final boolean hasCommitLogLowerBound;
        private final boolean hasCommitLogIntervals;
        public final boolean hasMaxCompressedLength;
        private final boolean hasPendingRepair;
        private final boolean hasMetadataChecksum;
        /**
         * CASSANDRA-9067: 4.0 bloom filter representation changed (bitset data is no longer stored as BIG_ENDIAN longs,
         * which avoids some redundant bit twiddling).
         */
        private final boolean hasOldBfFormat;
        private final boolean hasAccurateMinMax;
        private final boolean hasOriginatingHostId;

        BigVersion(String version)
        {
            super(instance, version);

            isLatestVersion = version.compareTo(current_version) == 0;
            encodingVersion = EncodingVersion.OSS_30;

            hasCommitLogLowerBound = version.compareTo("mb") >= 0;
            hasCommitLogIntervals = version.compareTo("mc") >= 0;
            hasMaxCompressedLength = version.compareTo("na") >= 0;
            hasPendingRepair = version.compareTo("na") >= 0;
            hasMetadataChecksum = version.compareTo("na") >= 0;
            hasOldBfFormat = version.compareTo("na") < 0;
            hasAccurateMinMax = version.compareTo("md") >= 0;
            hasOriginatingHostId = version.compareTo("me") >= 0;
        }

        @Override
        public boolean isLatestVersion()
        {
            return isLatestVersion;
        }

        @Override
        public boolean hasCommitLogLowerBound()
        {
            return hasCommitLogLowerBound;
        }

        @Override
        public boolean hasCommitLogIntervals()
        {
            return hasCommitLogIntervals;
        }

        public boolean hasPendingRepair()
        {
            return hasPendingRepair;
        }

        @Override
        public boolean hasOriginatingHostId()
        {
            return hasOriginatingHostId;
        }

        @Override
        public boolean hasIsTransient()
        {
            return false;
        }

        @Override
        public boolean hasTokenSpaceCoverage()
        {
            return false;
        }

        public boolean hasAccurateLegacyMinMax()
        {
            return hasAccurateMinMax;
        }

        @Override
        public boolean hasImprovedMinMax()
        {
            return false;
        }

        @Override
        public boolean hasPartitionLevelDeletionsPresenceMarker()
        {
            return false;
        }

        @Override
        public EncodingVersion encodingVersion()
        {
            return encodingVersion;
        }

        @Override
        public boolean hasMetadataChecksum()
        {
            return hasMetadataChecksum;
        }

        @Override
        public boolean supportsZeroCopy()
        {
            return false;
        }

        @Override
        public boolean indicesAreEncrypted()
        {
            return false;
        }

        @Override
        public boolean metadataAreEncrypted()
        {
            return false;
        }

        @Override
        public boolean hasIncrementalNodeSyncMetadata()
        {
            // BigFormat is OSS only and will thus never support NodeSync
            return false;
        }

        @Override
        public boolean hasMaxColumnValueLengths()
        {
            return false;
        }

        public boolean isCompatible()
        {
            return version.compareTo(earliest_supported_version) >= 0 && version.charAt(0) <= current_version.charAt(0);
        }

        @Override
        public boolean hasMaxCompressedLength()
        {
            return hasMaxCompressedLength;
        }

        @Override
        public boolean hasOldBfFormat()
        {
            return hasOldBfFormat;
        }
    }
}
