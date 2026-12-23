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

package org.apache.cassandra.index.json.fault;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.function.Function;

import com.google.common.collect.Iterables;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The live rows of a table on this node. The digest covers the values of the chosen columns, and with
 * {@link #withVersions()} their write time and expiry. The liveness of the row itself is not in it.
 */
public final class TableScan implements RowSource
{
    private static final PageSize PAGE_SIZE = PageSize.inRows(1000);

    private final TableMetadata table;
    private final List<String> columns;
    private final boolean versions;

    /** @param columns the columns the digest covers, all those outside the primary key when there is none */
    public TableScan(String keyspace, String table, String... columns)
    {
        this(Schema.instance.getTableMetadata(keyspace, table), Arrays.asList(columns), false);
        if (this.table == null)
            throw new IllegalArgumentException("Unknown table " + keyspace + '.' + table);
        for (String column : columns)
        {
            ColumnMetadata found = this.table.getColumn(ByteBufferUtil.bytes(column));
            if (found == null || found.isPrimaryKeyColumn())
                throw new IllegalArgumentException("Not a column outside the primary key: " + column);
        }
    }

    private TableScan(TableMetadata table, List<String> columns, boolean versions)
    {
        this.table = table;
        this.columns = columns;
        this.versions = versions;
    }

    /**
     * Adds to the digest of each column {@code c} the 8 bytes of {@code writetime(c)}, in microseconds, and of
     * {@code expiry(c)}, in seconds since the epoch, each under that name and only when it exists. A collection has the
     * greatest write time and the smallest expiry of its cells. The table must not be written during the scan.
     */
    public TableScan withVersions()
    {
        return new TableScan(table, columns, true);
    }

    /** @return a map that a dtest can also return from an instance */
    @Override
    public TreeMap<String, String> scan()
    {
        Map<String, Map<String, ByteBuffer>> versionsByKey = versions ? versions() : Collections.emptyMap();
        TreeMap<String, String> rows = new TreeMap<>();
        for (UntypedResultSet.Row row : QueryProcessor.executeInternalWithPaging("SELECT * FROM " + table, PAGE_SIZE))
        {
            String key = key(table, row);
            SortedMap<String, ByteBuffer> values = new TreeMap<>(versionsByKey.getOrDefault(key, Collections.emptyMap()));
            for (ColumnMetadata column : table.regularAndStaticColumns())
            {
                if (isChosen(column))
                    values.put(column.name.toString(), value(row, column));
            }
            if (rows.put(key, RowSource.digest(values)) != null)
                throw new IllegalStateException("Row found twice: " + key);
        }
        return rows;
    }

    private boolean isChosen(ColumnMetadata column)
    {
        return columns.isEmpty() || columns.contains(column.name.toString());
    }

    /** @return the write times and expiries by the key of the row */
    private Map<String, Map<String, ByteBuffer>> versions()
    {
        Map<String, Map<String, ByteBuffer>> found = new HashMap<>();
        ReadCommand command = PartitionRangeReadCommand.allDataRead(table, FBUtilities.nowInSeconds());
        try (ReadExecutionController controller = command.executionController();
             PartitionIterator partitions = command.executeInternal(controller))
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    ByteBuffer key = partition.partitionKey().getKey();
                    Map<String, ByteBuffer> statics = versions(partition.staticRow());
                    if (!partition.hasNext())
                        found.put(key(table, column -> column.isPartitionKey() ? component(key, column) : null), statics);
                    while (partition.hasNext())
                    {
                        Row row = partition.next();
                        Map<String, ByteBuffer> versions = versions(row);
                        versions.putAll(statics);
                        found.put(key(table, column -> column.isPartitionKey() ? component(key, column)
                                                                              : row.clustering().bufferAt(column.position())),
                                  versions);
                    }
                }
            }
        }
        return found;
    }

    private Map<String, ByteBuffer> versions(Row row)
    {
        Map<String, Long> writeTimes = new HashMap<>();
        Map<String, Long> expiries = new HashMap<>();
        for (Cell<?> cell : row.cells())
        {
            if (!isChosen(cell.column()))
                continue;
            String name = cell.column().name.toString();
            writeTimes.merge("writetime(" + name + ')', cell.timestamp(), Math::max);
            if (cell.isExpiring())
                expiries.merge("expiry(" + name + ')', cell.localDeletionTime(), Math::min);
        }
        Map<String, ByteBuffer> versions = new HashMap<>();
        writeTimes.forEach((name, time) -> versions.put(name, ByteBufferUtil.bytes(time)));
        expiries.forEach((name, time) -> versions.put(name, ByteBufferUtil.bytes(time)));
        return versions;
    }

    private ByteBuffer component(ByteBuffer key, ColumnMetadata column)
    {
        if (table.partitionKeyType instanceof CompositeType)
            return ((CompositeType) table.partitionKeyType).split(key)[column.position()];
        return key;
    }

    /** @return the primary key as {@code name=literal, ...}; the clustering of a row with only static columns is null */
    public static String key(TableMetadata table, UntypedResultSet.Row row)
    {
        return key(table, column -> value(row, column));
    }

    private static String key(TableMetadata table, Function<ColumnMetadata, ByteBuffer> values)
    {
        StringJoiner key = new StringJoiner(", ");
        for (ColumnMetadata column : Iterables.concat(table.partitionKeyColumns(), table.clusteringColumns()))
        {
            ByteBuffer value = values.apply(column);
            key.add(column.name + "=" + (value == null ? "null" : column.type.toCQLString(value)));
        }
        return key.toString();
    }

    private static ByteBuffer value(UntypedResultSet.Row row, ColumnMetadata column)
    {
        String name = column.name.toString();
        return row.has(name) ? row.getBytes(name) : null;
    }
}
