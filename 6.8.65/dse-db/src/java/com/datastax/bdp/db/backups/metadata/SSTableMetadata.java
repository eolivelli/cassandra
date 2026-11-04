/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package com.datastax.bdp.db.backups.metadata;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import com.datastax.bdp.db.backups.destinations.BlobStore;
import com.datastax.bdp.db.backups.destinations.BlobStorePath;
import com.datastax.bdp.db.backups.utils.JsonExternalizable;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.BoundsVersion;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * Information about an SSTable which is part of a backup.
 */
public final class SSTableMetadata extends JsonExternalizable implements Comparable<SSTableMetadata>
{
    // Json Fields
    private static final String COMPONENTS_FIELD = "components";
    private static final String KEYSPACE_FIELD = "keyspace";
    private static final String TABLE_FIELD = "table";
    private static final String FORMAT_FIELD = "format";
    private static final String VERSION_FIELD = "version";
    private static final String GENERATION_FIELD = "generation";
    private static final String SIZE_FIELD = "size";
    private static final String FIRST_KEY_FIELD = "first_key";
    private static final String LAST_KEY_FIELD = "last_key";

    private static final int NULL_SIZE = -1;

    private final String keyspace;
    private final String table;
    public final Version version;
    private final int generation;
    private final SSTableFormat.Type format;
    private final Map<Component, BlobStorePath> components;
    private final long sizeInBytes;
    private final DecoratedKey firstKey;
    private final DecoratedKey lastKey;

    private SSTableMetadata(String keyspace,
                            String table,
                            Version version,
                            int generation,
                            SSTableFormat.Type format,
                            Map<Component, BlobStorePath> components,
                            long sizeInBytes,
                            DecoratedKey firstKey,
                            DecoratedKey lastKey)
    {
        this.keyspace = keyspace;
        this.table = table;
        this.version = version;
        this.generation = generation;
        this.format = format;
        this.components = components;
        this.sizeInBytes = sizeInBytes;
        this.firstKey = firstKey;
        this.lastKey = lastKey;
    }

    public Optional<DecoratedKey> firstKey()
    {
        return Optional.ofNullable(firstKey);
    }

    public Optional<DecoratedKey> lastKey()
    {
        return Optional.ofNullable(lastKey);
    }

    public String keyspace()
    {
        return keyspace;
    }

    public String table()
    {
        return table;
    }

    public Map<Component, BlobStorePath> getComponentPaths()
    {
        return components;
    }

    public Set<Component> getComponents()
    {
        return ImmutableSet.copyOf(components.keySet());
    }

    public BlobStorePath getComponentPath(Component component)
    {
        return components.get(component);
    }

    public long getTotalSizeInBytes(BlobStore store)
    {
        if (sizeInBytes != NULL_SIZE)
            return sizeInBytes;

        // we have to fallback to check the size into the remote store if we're restoring
        // an opscenter backup that didn't contain sstable size encoded in their manifest
        return components.values()
                         .stream()
                         .mapToLong(path -> store.getBlobMetadata(path).size)
                         .sum();
    }

    public Optional<Long> getTotalSizeInBytes()
    {
        return sizeInBytes == NULL_SIZE ? Optional.empty()
                                        : Optional.of(sizeInBytes);
    }

    @Override
    public int compareTo(SSTableMetadata o)
    {
        int test = keyspace.compareTo(o.keyspace);

        if (test != 0)
            return test;

        test = table.compareTo(o.table);

        if (test != 0)
            return test;

        test = Integer.compare(generation, o.generation);

        if (test != 0)
            return test;

        test = Long.compare(sizeInBytes, o.sizeInBytes);

        if (test != 0)
            return test;

        test = format.compareTo(o.format);

        if (test != 0)
            return test;

        if (firstKey != null)
        {
            test = firstKey.compareTo(o.firstKey);

            if (test != 0)
                return test;
        }

        if (lastKey != null)
        {
            test = lastKey.compareTo(o.lastKey);

            if (test != 0)
                return test;
        }
        
        return Objects.equals(components, o.components) ? 0 : -1;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SSTableMetadata that = (SSTableMetadata) o;
        return generation == that.generation &&
                sizeInBytes == that.sizeInBytes &&
                Objects.equals(keyspace, that.keyspace) &&
                Objects.equals(table, that.table) &&
                Objects.equals(version, that.version) &&
                format == that.format &&
                Objects.equals(components, that.components) &&
                Objects.equals(firstKey, that.firstKey) &&
                Objects.equals(lastKey, that.lastKey);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(keyspace, table, version, generation, format, components, sizeInBytes, firstKey, lastKey);
    }

    public static Builder builder(Descriptor descriptor)
    {
        return new Builder(descriptor.ksname,
                           descriptor.cfname,
                           descriptor.generation,
                           descriptor.version,
                           descriptor.getFormatType());
    }

    public static Builder builder(String keyspace, String table, int generation, String versionString, String formatString)
    {
        SSTableFormat.Type format = SSTableFormat.Type.validate(formatString);
        Version version = format.info.getVersion(versionString);
        return new Builder(keyspace, table, generation, version, format);
    }

    @Override
    public void writeTo(JsonGenerator gen) throws IOException
    {
        gen.writeStartObject();
        gen.writeStringField(KEYSPACE_FIELD, keyspace);
        gen.writeStringField(TABLE_FIELD, table);
        gen.writeStringField(FORMAT_FIELD, format.name);
        gen.writeStringField(VERSION_FIELD, version.getVersion());
        gen.writeNumberField(GENERATION_FIELD, generation);

        try(DataOutputBuffer dataOutputBuffer = new DataOutputBuffer())
        {
            if (firstKey().isPresent())
            {
                DecoratedKey.serializer.serialize(firstKey, dataOutputBuffer, BoundsVersion.OSS_30);
                gen.writeBinaryField(FIRST_KEY_FIELD, dataOutputBuffer.toByteArray());
            }

            dataOutputBuffer.clear();

            if (lastKey().isPresent())
            {
                DecoratedKey.serializer.serialize(lastKey, dataOutputBuffer, BoundsVersion.OSS_30);
                gen.writeBinaryField(LAST_KEY_FIELD, dataOutputBuffer.toByteArray());
            }
        }

        if (getTotalSizeInBytes().isPresent())
            gen.writeNumberField(SIZE_FIELD, sizeInBytes);

        gen.writeFieldName(COMPONENTS_FIELD);
        gen.writeStartObject();
        for (Map.Entry<Component, BlobStorePath> component : components.entrySet())
        {
            gen.writeFieldName(component.getKey().name());
            gen.writeString(component.getValue().toString());
        }
        gen.writeEndObject();

        gen.writeEndObject();
    }

    public static SSTableMetadata readFrom(JsonNode node)
    {
        checkRequiredFields(node, COMPONENTS_FIELD, KEYSPACE_FIELD, TABLE_FIELD, FORMAT_FIELD, VERSION_FIELD, SIZE_FIELD, GENERATION_FIELD);

        String keyspace = node.get(KEYSPACE_FIELD).asText();
        String table = node.get(TABLE_FIELD).asText();
        int generation = node.get(GENERATION_FIELD).asInt();
        String format = node.get(FORMAT_FIELD).asText();
        String version = node.get(VERSION_FIELD).asText();

        Builder sstableManifest = SSTableMetadata.builder(keyspace, table, generation, version, format);

        long size = node.get(SIZE_FIELD).asLong();

        DecoratedKey firstKey = deserializeDecoratedKey(node, FIRST_KEY_FIELD);
        DecoratedKey lastKey = deserializeDecoratedKey(node, LAST_KEY_FIELD);

        sstableManifest.withSizeInBytes(size)
                       .withFirstKey(firstKey)
                       .withLastKey(lastKey);

        Iterator<Map.Entry<String, JsonNode>> componentsIterator = node.get(COMPONENTS_FIELD).fields();
        while (componentsIterator.hasNext())
        {
            Map.Entry<String, JsonNode> componentEntry = componentsIterator.next();
            String component = componentEntry.getKey();
            String remotePath = componentEntry.getValue().asText();
            sstableManifest.addComponent(Component.parse(component), BlobStorePath.fromString(remotePath));
        }

        return sstableManifest.build();
    }

    private static DecoratedKey deserializeDecoratedKey(JsonNode node, String field)
    {
        if (!node.has(field))
            return null;

        try
        {
            byte[] bytes = node.get(field).binaryValue();
            try(DataInputBuffer dataInputBuffer = new DataInputBuffer(bytes))
            {
                return (DecoratedKey) DecoratedKey.serializer.deserialize(dataInputBuffer,
                                                                          DatabaseDescriptor.getPartitioner(),
                                                                          BoundsVersion.OSS_30);
            }
        }
        catch (IOException e)
        {
            throw Throwables.propagate(e);
        }
    }

    public boolean supportsSlicing()
    {
        return version.supportsZeroCopy();
    }

    public static class Builder
    {
        private final String keyspace;
        private final String table;
        private final int generation;
        private final Version version;
        private final SSTableFormat.Type format;
        private final ImmutableMap.Builder<Component, BlobStorePath> components = ImmutableMap.builder();
        private long size = NULL_SIZE;
        private DecoratedKey firstKey;
        private DecoratedKey lastKey;

        private Builder(String keyspace, String table, int generation, Version version, SSTableFormat.Type format)
        {
            this.keyspace = keyspace;
            this.table = table;
            this.generation = generation;
            this.version = version;
            this.format = format;
        }

        public Builder addComponent(Component component, BlobStorePath remotePath)
        {
            components.put(component, remotePath);
            return this;
        }

        public Builder withSizeInBytes(long sizeInBytes)
        {
            checkArgument(sizeInBytes >= 0, "Invalid size '%s' for sstable", sizeInBytes);

            this.size = sizeInBytes;
            return this;
        }

        public Builder withFirstKey(DecoratedKey firstKey)
        {
            this.firstKey = firstKey;
            return this;
        }

        public Builder withLastKey(DecoratedKey lastKey)
        {
            this.lastKey = lastKey;
            return this;
        }

        public SSTableMetadata build()
        {
            return new SSTableMetadata(keyspace, table, version, generation, format, components.build(), size, firstKey, lastKey);
        }
    }
}
