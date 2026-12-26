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

package org.apache.cassandra.index.json.lifecycle;

import javax.annotation.Nullable;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Pair;

/**
 * The rules that a table must follow to have a JSON index. Those that depend on the metadata alone are checked by the
 * option validation on every node; four of them can be broken all the same, by statements that run at once on two
 * nodes or by a change of {@code cassandra.yaml}, so every node also checks its table.
 */
public final class TableRules
{
    private TableRules()
    {
    }

    /**
     * Checks the rules that depend on the metadata of the table only.
     *
     * @param target the target of the index, as its options have it
     * @return the column of the documents
     * @throws InvalidRequestException if the table breaks a rule
     */
    public static ColumnMetadata checkMetadata(TableMetadata table, @Nullable String target)
    {
        if (table.isCounter())
            throw new InvalidRequestException("A JSON index needs a table without counters");
        // before the clustering columns, which a table with static columns has
        if (table.hasStaticColumns())
            throw new InvalidRequestException("A JSON index needs a table without static columns");
        if (!table.clusteringColumns().isEmpty())
            throw new InvalidRequestException("A JSON index needs a table without clustering columns");
        if (table.isCompactTable())
            throw new InvalidRequestException("A JSON index needs a table without compact storage");
        if (!(table.partitioner instanceof Murmur3Partitioner))
            throw new InvalidRequestException("A JSON index needs the partitioner Murmur3Partitioner, but the table " +
                                              "has " + table.partitioner.getClass().getSimpleName());

        ColumnMetadata column = column(table, target);
        if (column.isMasked())
            throw new InvalidRequestException(masked(column) + ": drop the mask (ALTER TABLE ... ALTER " + column.name +
                                              " DROP MASKED), or the index");
        String compressor = encryptingCompressor(table);
        if (compressor != null)
            throw new InvalidRequestException(encrypted(compressor) + ": change the compression of the table first " +
                                              "(ALTER TABLE ... WITH compression), or drop the index");
        return column;
    }

    /**
     * @throws InvalidRequestException if the partition key cannot have the format that the options declare
     */
    public static void checkIdFormat(TableMetadata table, IndexOptions options)
    {
        IdFormat format = options.idFormat();
        if (format != IdFormat.CQL
            && (table.partitionKeyColumns().size() != 1 || !format.accepts(table.partitionKeyColumns().get(0).type)))
            throw new InvalidRequestException("The option " + IndexOptions.ID_FORMAT + " needs a partition key of " +
                                              "one column, of type tuple<tinyint, text>");
    }

    private static ColumnMetadata column(TableMetadata table, @Nullable String target)
    {
        if (target == null)
            throw new InvalidRequestException("A JSON index needs one column");
        Pair<ColumnMetadata, IndexTarget.Type> parsed = TargetParser.parse(table, target);
        if (parsed == null)
            throw new InvalidRequestException("A JSON index needs one column, but has the target " + target);
        ColumnMetadata column = parsed.left;
        if (!column.isRegular())
            throw new InvalidRequestException("A JSON index needs a regular column, but " + column.name + " is not");
        if (parsed.right != IndexTarget.Type.SIMPLE && parsed.right != IndexTarget.Type.VALUES)
            throw new InvalidRequestException("A JSON index indexes the values of its column, but has the target " +
                                              target);
        if (column.type != UTF8Type.instance)
            throw new InvalidRequestException("A JSON index needs a column of type text, but " + column.name +
                                              " is " + column.type.asCQL3Type());
        return column;
    }

    /**
     * @return the reason why the table breaks one of the four rules that a statement checks but that can be broken all
     * the same, or null if it breaks none
     */
    @Nullable
    public static String brokenRule(TableMetadata table, ColumnMetadata column)
    {
        if (hasView(table))
            return "The table has a materialized view";
        ColumnMetadata current = table.getColumn(column.name);
        if (current != null && current.isMasked())
            return masked(current);
        String compressor = encryptingCompressor(table);
        if (compressor != null)
            return encrypted(compressor);
        return refusedMemtable(table);
    }

    /**
     * @return whether a materialized view of the table is in the schema of this node
     */
    public static boolean hasView(TableMetadata table)
    {
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(table.keyspace);
        return keyspace != null && keyspace.views.forTable(table.id).iterator().hasNext();
    }

    /**
     * @return why the memtable type of the table is refused, or null if it is accepted
     */
    @Nullable
    public static String refusedMemtable(TableMetadata table)
    {
        Memtable.Factory factory = table.params.memtable.factory();
        if (factory.writesShouldSkipCommitLog() || factory.writesAreDurable())
            return "A JSON index needs a memtable type that flushes and replays the commit log, but the memtable " +
                   "configuration " + table.params.memtable.configurationKey() + " does not";
        return null;
    }

    /**
     * @return the name of the encrypting compressor of the table, or null if its sstables are not encrypted
     */
    @Nullable
    public static String encryptingCompressor(TableMetadata table)
    {
        ICompressor compressor = table.params.compression.getSstableCompressor();
        return compressor != null && compressor.encryptionOnly() != null ? compressor.getClass().getSimpleName() : null;
    }

    static String encrypted(String compressor)
    {
        return "A JSON index needs a table without encryption at rest, but the table has the compressor " + compressor;
    }

    private static String masked(ColumnMetadata column)
    {
        return "A JSON index needs a column without a mask, but " + column.name + " has one";
    }
}
