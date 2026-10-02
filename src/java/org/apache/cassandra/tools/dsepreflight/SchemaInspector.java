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

package org.apache.cassandra.tools.dsepreflight;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.view.DseViewHiddenColumnCatalog;
import org.apache.cassandra.db.view.DseViewHiddenColumnCatalog.HiddenColumn;
import org.apache.cassandra.db.view.DseViewHiddenColumns;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.CQLTypeParser;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.schema.Types;
import org.apache.cassandra.service.Dse6AccessControlCheck;
import org.apache.cassandra.service.Dse6NonCoreTraces;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.tools.dsepreflight.Finding.blocking;
import static org.apache.cassandra.tools.dsepreflight.Finding.info;
import static org.apache.cassandra.tools.dsepreflight.Finding.warning;
import static org.apache.cassandra.tools.dsepreflight.NodeInspector.list;

/**
 * The checks of the preflight inspection on DSE's schema ({@code system_schema}) and on its access controls
 * ({@code system_auth.role_permissions}), both read offline from the sstables of this node ({@link DseTableReader}).
 * The schema rows are turned into this software's metadata with the parsers of its own schema load (table parameters by
 * {@link SchemaKeyspace#createTableParamsFromRow}, types by {@link CQLTypeParser}, replication by
 * {@link KeyspaceParams#create}), so that what an upgraded node would fail to load is found here first. The rules on
 * DSE features are those of the startup checks of {@code internode_compatibility_mode: DSE_6}
 * ({@link Dse6NonCoreTraces}, {@link Dse6AccessControlCheck}, {@link DseViewHiddenColumnCatalog}), which refuse the
 * same things on the first start of an upgraded node.
 */
final class SchemaInspector
{
    static final String SCHEMA = SchemaConstants.SCHEMA_KEYSPACE_NAME;
    /** DSE's table of the hidden columns of materialized views (A21 Q21.04). */
    static final String HIDDEN_COLUMNS = DseViewHiddenColumnCatalog.HIDDEN_COLUMNS;
    /** DSE 6.8's tables of the schema of DSE Graph (Core engine) keyspaces, absent without graph keyspaces. */
    static final List<String> GRAPH_SCHEMA_TABLES = List.of("vertices", "edges");
    /** The DSE class of tiered storage, the only one of its hierarchy that a table names (A36 Q36.05). */
    static final String TIERED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.TieredCompactionStrategy";
    static final String PROXY_PERMISSION_PREFIX = "PROXY.";

    private final List<File> dataDirectories;
    /** the DSEFS keyspace named in {@code dse.yaml}, when it is not DSE's default */
    @Nullable
    private final String dsefsKeyspace;
    /** the partitioner of the cluster, which every table of the schema has */
    private final IPartitioner partitioner;
    private final List<Finding> findings;

    private final Map<String, UntypedResultSet.Row> keyspaces = new TreeMap<>();
    private final Map<String, Map<String, UntypedResultSet.Row>> tables = new TreeMap<>();
    private final Map<String, Map<String, UntypedResultSet.Row>> views = new TreeMap<>();
    private final Map<String, Map<String, List<UntypedResultSet.Row>>> columns = new HashMap<>();
    private final Map<String, List<UntypedResultSet.Row>> types = new HashMap<>();
    private final List<UntypedResultSet.Row> indexes = new ArrayList<>();
    private final List<UntypedResultSet.Row> functions = new ArrayList<>();
    private final List<UntypedResultSet.Row> triggers = new ArrayList<>();
    private final List<UntypedResultSet.Row> droppedColumns = new ArrayList<>();
    /** the sstables read that have no {@code TOC.txt} */
    private final List<String> withoutToc = new ArrayList<>();
    private final Map<Pair<String, String>, List<HiddenColumn>> hiddenColumns = new HashMap<>();
    private final Set<String> graphSchemaKeyspaces = new TreeSet<>();
    private final Map<String, TableMetadata> built = new HashMap<>();
    private boolean hiddenColumnsTableFound;

    /** whether the schema could be read; the summary depends on it */
    boolean schemaRead;
    /** the materialized views whose data this software exchanges with DSE 6 nodes, with how */
    final List<String> viewsHandled = new ArrayList<>();
    /** the materialized views to drop before the upgrade */
    final List<String> viewsRefused = new ArrayList<>();
    int keyspaceCount;
    int tableCount;
    int viewCount;
    /** the rows of {@code system_auth.role_permissions} in this node's replica */
    int rolePermissionsRows;

    SchemaInspector(List<File> dataDirectories, @Nullable String dsefsKeyspace, IPartitioner partitioner, List<Finding> findings)
    {
        this.dataDirectories = dataDirectories;
        this.dsefsKeyspace = dsefsKeyspace;
        this.partitioner = partitioner;
        this.findings = findings;
    }

    void inspect()
    {
        schemaRead = readSchema();
        if (schemaRead)
        {
            checkKeyspaces();
            Map<String, Types> typesByKeyspace = checkTypes();
            checkTables(typesByKeyspace);
            checkIndexes();
            checkViews(typesByKeyspace);
            checkDroppedColumns();
            checkFunctions();
            checkTriggers();
        }
        checkAccessControls();
        if (!withoutToc.isEmpty())
            findings.add(warning("SSTABLE_WITHOUT_TOC",
                                 "sstables without a TOC.txt, read from their files: " + list(withoutToc) + "; DSE and HCD 2.0 both write the missing " +
                                 "TOC.txt when they open them",
                                 "find out why they have none (an incomplete copy, a damaged disk) before the upgrade"));
    }

    /** The keyspaces of the schema, sorted. */
    List<String> keyspaceNames()
    {
        return new ArrayList<>(keyspaces.keySet());
    }

    // ---- reading ----

    private boolean readSchema()
    {
        List<String> unreadable = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        DseTableReader.TableRows keyspaceRows = read(SchemaKeyspaceTables.KEYSPACES, List.of("keyspace_name"), List.of(), unreadable, missing, true);
        DseTableReader.TableRows tableRows = read(SchemaKeyspaceTables.TABLES, List.of("keyspace_name"), List.of("table_name"), unreadable, missing, true);
        DseTableReader.TableRows columnRows = read(SchemaKeyspaceTables.COLUMNS, List.of("keyspace_name"), List.of("table_name", "column_name"), unreadable, missing, true);
        DseTableReader.TableRows viewRows = read(SchemaKeyspaceTables.VIEWS, List.of("keyspace_name"), List.of("view_name"), unreadable, missing, false);
        DseTableReader.TableRows typeRows = read(SchemaKeyspaceTables.TYPES, List.of("keyspace_name"), List.of("type_name"), unreadable, missing, false);
        DseTableReader.TableRows indexRows = read(SchemaKeyspaceTables.INDEXES, List.of("keyspace_name"), List.of("table_name", "index_name"), unreadable, missing, false);
        DseTableReader.TableRows functionRows = read(SchemaKeyspaceTables.FUNCTIONS, List.of("keyspace_name"), List.of("function_name", "argument_types"), unreadable, missing, false);
        DseTableReader.TableRows triggerRows = read(SchemaKeyspaceTables.TRIGGERS, List.of("keyspace_name"), List.of("table_name", "trigger_name"), unreadable, missing, false);
        DseTableReader.TableRows hiddenRows = read(HIDDEN_COLUMNS, List.of("keyspace_name"), List.of("table_name", "column_name"), unreadable, missing, false);
        DseTableReader.TableRows droppedRows = read(SchemaKeyspaceTables.DROPPED_COLUMNS, List.of("keyspace_name"), List.of("table_name", "column_name"), unreadable, missing, false);
        List<DseTableReader.TableRows> graphRows = new ArrayList<>();
        for (String graphTable : GRAPH_SCHEMA_TABLES)
            graphRows.add(read(graphTable, List.of("keyspace_name"), List.of(), unreadable, missing, false));

        if (!missing.isEmpty())
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "no data directory holds " + list(missing) + " (data directories " + dataDirectories + "), so the schema cannot be checked",
                                  "point the tool at the data directories of this DSE node (data_file_directories of DSE's cassandra.yaml, or --data-dir)"));
        if (!unreadable.isEmpty())
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "cannot read " + list(unreadable) + ", so the schema cannot be checked completely",
                                  "run the tool as the user DSE runs as (or as root); if an sstable is damaged, repair it on DSE first"));
        if (keyspaceRows == null || tableRows == null || columnRows == null)
            return false;
        if (keyspaceRows.rows.isEmpty())
        {
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "system_schema.keyspaces holds no row in " + dataDirectories + " (sstables " + keyspaceRows.sstables + "), which no DSE node has",
                                  "point the tool at the data directories of this DSE node; if they are the right ones, the schema tables are damaged: " +
                                  "restore them from a snapshot on DSE"));
            return false;
        }

        for (UntypedResultSet.Row row : keyspaceRows.rows)
            keyspaces.put(row.getString("keyspace_name"), row);
        for (UntypedResultSet.Row row : tableRows.rows)
            tables.computeIfAbsent(row.getString("keyspace_name"), k -> new TreeMap<>()).put(row.getString("table_name"), row);
        for (UntypedResultSet.Row row : columnRows.rows)
            columns.computeIfAbsent(row.getString("keyspace_name"), k -> new HashMap<>()).computeIfAbsent(row.getString("table_name"), k -> new ArrayList<>()).add(row);
        if (viewRows != null)
            for (UntypedResultSet.Row row : viewRows.rows)
                views.computeIfAbsent(row.getString("keyspace_name"), k -> new TreeMap<>()).put(row.getString("view_name"), row);
        if (typeRows != null)
            for (UntypedResultSet.Row row : typeRows.rows)
                types.computeIfAbsent(row.getString("keyspace_name"), k -> new ArrayList<>()).add(row);
        if (indexRows != null)
            indexes.addAll(indexRows.rows);
        if (functionRows != null)
            functions.addAll(functionRows.rows);
        if (triggerRows != null)
            triggers.addAll(triggerRows.rows);
        if (droppedRows != null)
            droppedColumns.addAll(droppedRows.rows);
        if (hiddenRows != null)
        {
            hiddenColumnsTableFound = hiddenRows.found;
            for (UntypedResultSet.Row row : hiddenRows.rows)
                hiddenColumns.computeIfAbsent(Pair.create(row.getString("keyspace_name"), row.getString("table_name")), k -> new ArrayList<>())
                             .add(new HiddenColumn(row.getString("column_name"),
                                                   row.has("kind") ? row.getString("kind") : null,
                                                   row.has("required_for_liveness") && row.getBoolean("required_for_liveness"),
                                                   row.has("type") ? row.getString("type") : null));
        }
        for (DseTableReader.TableRows rows : graphRows)
            if (rows != null)
                for (UntypedResultSet.Row row : rows.rows)
                    graphSchemaKeyspaces.add(row.getString("keyspace_name"));
        for (DseTableReader.TableRows rows : List.of(keyspaceRows, tableRows, columnRows))
            withoutToc.addAll(rows.withoutToc);
        for (DseTableReader.TableRows rows : new DseTableReader.TableRows[]{ viewRows, typeRows, indexRows, functionRows, triggerRows, hiddenRows, droppedRows })
            if (rows != null)
                withoutToc.addAll(rows.withoutToc);
        keyspaceCount = keyspaces.size();
        tableCount = tables.values().stream().mapToInt(Map::size).sum();
        viewCount = views.values().stream().mapToInt(Map::size).sum();
        return true;
    }

    /** Reads a table of {@code system_schema}; null when it cannot be read, or when it is required and absent. */
    @Nullable
    private DseTableReader.TableRows read(String table, List<String> partitionKey, List<String> clustering, List<String> unreadable, List<String> missing, boolean required)
    {
        try
        {
            DseTableReader.TableRows rows = DseTableReader.read(dataDirectories, SCHEMA, table, partitionKey, clustering);
            if (required && !rows.found)
            {
                missing.add(SCHEMA + '.' + table);
                return null;
            }
            return rows;
        }
        catch (Exception e)
        {
            unreadable.add(SCHEMA + '.' + table + " (" + e + ')');
            return null;
        }
    }

    // ---- keyspaces ----

    private void checkKeyspaces()
    {
        Map<String, List<String>> nonCore = new TreeMap<>();
        List<String> graph = new ArrayList<>();
        List<String> unloadable = new ArrayList<>();
        for (Map.Entry<String, UntypedResultSet.Row> entry : keyspaces.entrySet())
        {
            String name = entry.getKey();
            UntypedResultSet.Row row = entry.getValue();
            String feature = Dse6NonCoreTraces.nonCoreKeyspaceFeature(name);
            if (feature == null && name.equals(dsefsKeyspace))
                feature = Dse6NonCoreTraces.nonCoreKeyspaceFeature("dsefs");
            if (feature != null)
                nonCore.computeIfAbsent(feature, f -> new ArrayList<>()).add(name);
            if (row.has("graph_engine"))
                graph.add(name + " (graph_engine " + row.getString("graph_engine") + ')');
            try
            {
                KeyspaceParams.create(!row.has("durable_writes") || row.getBoolean("durable_writes"),
                                      row.has("replication") ? row.getFrozenTextMap("replication") : Map.of());
            }
            catch (RuntimeException e)
            {
                unloadable.add(name + ": " + e.getMessage());
            }
        }
        for (Map.Entry<String, List<String>> entry : nonCore.entrySet())
            findings.add(blocking("NON_CORE_KEYSPACE",
                                  entry.getKey() + " keyspaces: " + list(entry.getValue()) + "; HCD 2.0 supports only DSE core (the Cassandra workload), " +
                                  "and an upgraded node refuses to start while they exist, even when empty",
                                  "migrate what they hold elsewhere if it is needed and drop them on DSE, empty or not (runbook section 1, item 1b)"));
        Set<String> graphTraces = new TreeSet<>(graph);
        for (String keyspace : graphSchemaKeyspaces)
            if (!keyspaces.containsKey(keyspace) || !keyspaces.get(keyspace).has("graph_engine"))
                graphTraces.add(keyspace + " (rows in system_schema.vertices or system_schema.edges)");
        if (!graphTraces.isEmpty())
            findings.add(blocking("GRAPH_KEYSPACE",
                                  "DSE Graph keyspaces: " + list(graphTraces) + "; HCD 2.0 does not support DSE Graph, and an upgraded node refuses to start while they exist",
                                  "migrate the graph data elsewhere and drop these keyspaces on DSE (runbook section 1, item 1b)"));
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_KEYSPACE",
                                  "keyspaces whose replication HCD 2.0 cannot load: " + list(unloadable),
                                  "ALTER KEYSPACE on DSE to a replication strategy HCD 2.0 has (NetworkTopologyStrategy, SimpleStrategy)"));
    }

    // ---- types and tables ----

    private Map<String, Types> checkTypes()
    {
        Map<String, Types> result = new HashMap<>();
        List<String> unloadable = new ArrayList<>();
        for (Map.Entry<String, List<UntypedResultSet.Row>> entry : types.entrySet())
        {
            Types.RawBuilder builder = Types.rawBuilder(entry.getKey());
            try
            {
                for (UntypedResultSet.Row row : entry.getValue())
                    builder.add(row.getString("type_name"),
                                row.has("field_names") ? row.getFrozenList("field_names", UTF8Type.instance) : List.of(),
                                row.has("field_types") ? row.getFrozenList("field_types", UTF8Type.instance) : List.of());
                result.put(entry.getKey(), builder.build());
            }
            catch (RuntimeException e)
            {
                unloadable.add(entry.getKey() + ": " + e.getMessage());
            }
        }
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_TYPE",
                                  "user types HCD 2.0 cannot load: " + list(unloadable),
                                  "change or drop them on DSE (with the tables that use them); a DSE-only field type has no counterpart in HCD 2.0"));
        return result;
    }

    private void checkTables(Map<String, Types> typesByKeyspace)
    {
        List<String> tiered = new ArrayList<>();
        List<String> encrypted = new ArrayList<>();
        List<String> unloadableClasses = new ArrayList<>();
        List<String> unloadableTables = new ArrayList<>();
        List<String> compact = new ArrayList<>();
        List<String> legacyAuth = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : tables.entrySet())
        {
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                String name = keyspace.getKey() + '.' + entry.getKey();
                UntypedResultSet.Row row = entry.getValue();
                if (SchemaConstants.AUTH_KEYSPACE_NAME.equals(keyspace.getKey()) && SchemaConstants.LEGACY_AUTH_TABLES.contains(entry.getKey()))
                    legacyAuth.add(name);
                Set<TableMetadata.Flag> flags = Collections.emptySet();
                try
                {
                    flags = TableMetadata.Flag.fromStringSet(row.has("flags") ? row.getFrozenSet("flags", UTF8Type.instance) : Set.of());
                    if (!TableMetadata.Flag.isCQLTable(flags))
                        compact.add(name + " (flags " + new TreeSet<>(TableMetadata.Flag.toStringSet(flags)) + ')');
                }
                catch (RuntimeException e)
                {
                    unloadableTables.add(name + ": flags " + e.getMessage());
                }
                TableParams params = checkTableParams(name, row, tiered, encrypted, unloadableClasses, unloadableTables);
                TableMetadata metadata = build(keyspace.getKey(), entry.getKey(), row, flags, params, typesByKeyspace, false, unloadableTables);
                if (metadata != null)
                    built.put(name, metadata);
            }
        }
        if (!tiered.isEmpty())
            findings.add(blocking("TIERED_STORAGE",
                                  "tables using DSE tiered storage: " + list(tiered) + "; HCD 2.0 does not have it",
                                  "ALTER TABLE ... WITH compaction = {'class': 'UnifiedCompactionStrategy'} (or another strategy HCD 2.0 has) on DSE, " +
                                  "and remove tiered_storage_options from dse.yaml"));
        if (!encrypted.isEmpty())
            findings.add(blocking("TDE_TABLE",
                                  "encrypted (TDE) tables: " + list(encrypted) + "; the upgrade applies to clusters without encrypted tables until the " +
                                  "known TDE issues of HCD 2.0 are fixed (decision 3i, runbook section 0)",
                                  "decrypt them on DSE (ALTER TABLE ... WITH compression = {'class': 'LZ4Compressor'}, then nodetool upgradesstables -a " +
                                  "on every node) before the upgrade"));
        if (!unloadableClasses.isEmpty())
            findings.add(blocking("UNLOADABLE_CLASS",
                                  "tables with a compaction or compression class HCD 2.0 cannot load: " + list(unloadableClasses),
                                  "ALTER these tables on DSE to classes HCD 2.0 has (for example UnifiedCompactionStrategy, LZ4Compressor)"));
        if (!unloadableTables.isEmpty())
            findings.add(blocking("UNLOADABLE_TABLE",
                                  "tables HCD 2.0 cannot load: " + list(unloadableTables),
                                  "change or drop these tables on DSE; an upgraded node does not start with them"));
        if (!compact.isEmpty())
            findings.add(blocking("COMPACT_STORAGE",
                                  "tables with COMPACT STORAGE: " + list(compact),
                                  "ALTER TABLE ... DROP COMPACT STORAGE on DSE for each of them before the upgrade"));
        if (!legacyAuth.isEmpty())
            findings.add(blocking("LEGACY_AUTH_TABLES",
                                  "legacy authentication tables: " + list(legacyAuth) + "; HCD 2.0 refuses to start while they exist",
                                  "check that their content was migrated to roles, role_members and role_permissions, then drop them on DSE"));
    }

    /**
     * The parameters of a table or a view row, as the schema load of an upgraded node reads them; the compaction and
     * compression classes are checked first, so that the finding names them. Null when they cannot be loaded.
     */
    @Nullable
    private TableParams checkTableParams(String name, UntypedResultSet.Row row, List<String> tiered, List<String> encrypted, List<String> unloadableClasses, List<String> unloadableTables)
    {
        boolean classesLoad = true;
        Map<String, String> compaction = row.has("compaction") ? row.getFrozenTextMap("compaction") : Map.of();
        Map<String, String> compression = row.has("compression") ? row.getFrozenTextMap("compression") : Map.of();
        String compactionClass = compaction.get("class");
        String compressionClass = compression.containsKey("class") ? compression.get("class") : compression.get("sstable_compression");
        if (compressionClass != null && compressionClass.toLowerCase().contains("encrypt"))
        {
            encrypted.add(name + " (compression class " + compressionClass + ')');
            classesLoad = false;
        }
        else if (!compression.isEmpty())
        {
            try
            {
                CompressionParams.fromMap(compression);
            }
            catch (RuntimeException e)
            {
                unloadableClasses.add(name + ": compression " + compression + " (" + e.getMessage() + ')');
                classesLoad = false;
            }
        }
        if (compactionClass != null && (compactionClass.equals(TIERED_COMPACTION_STRATEGY) || compactionClass.equals("TieredCompactionStrategy")))
        {
            tiered.add(name + " (compaction class " + compactionClass + ')');
            classesLoad = false;
        }
        else if (!compaction.isEmpty())
        {
            try
            {
                CompactionParams.fromMap(compaction);
            }
            catch (RuntimeException e)
            {
                unloadableClasses.add(name + ": compaction class " + compactionClass + " (" + e.getMessage() + ')');
                classesLoad = false;
            }
        }
        if (!classesLoad)
            return null;
        try
        {
            return SchemaKeyspace.createTableParamsFromRow(row);
        }
        catch (RuntimeException e)
        {
            unloadableTables.add(name + ": table options (" + e + ')');
            return null;
        }
    }

    /** The metadata of a table or a view, as the schema load builds it; null, with the reason recorded, when it cannot be built. */
    @Nullable
    private TableMetadata build(String keyspace, String table, UntypedResultSet.Row row, Set<TableMetadata.Flag> flags, @Nullable TableParams params,
                                Map<String, Types> typesByKeyspace, boolean view, List<String> unloadable)
    {
        List<UntypedResultSet.Row> columnRows = columns.getOrDefault(keyspace, Map.of()).getOrDefault(table, List.of());
        if (columnRows.isEmpty())
        {
            unloadable.add(keyspace + '.' + table + ": no column in system_schema.columns");
            return null;
        }
        try
        {
            Types keyspaceTypes = typesByKeyspace.getOrDefault(keyspace, Types.none());
            TableMetadata.Builder builder = TableMetadata.builder(keyspace, table, TableId.fromUUID(row.getUUID("id"))).partitioner(partitioner);
            if (view)
                builder.kind(TableMetadata.Kind.VIEW);
            else
                builder.flags(flags);
            if (params != null)
                builder.params(params);
            for (UntypedResultSet.Row column : columnRows)
                builder.addColumn(column(column, keyspaceTypes));
            return builder.build();
        }
        catch (RuntimeException | AssertionError e)
        {
            unloadable.add(keyspace + '.' + table + ": " + e.getMessage());
            return null;
        }
    }

    /** A column of {@code system_schema.columns}, as the schema load reads it (without DSE's hidden columns, which are not listed there). */
    private static ColumnMetadata column(UntypedResultSet.Row row, Types types)
    {
        String keyspace = row.getString("keyspace_name");
        String table = row.getString("table_name");
        ColumnMetadata.Kind kind = ColumnMetadata.Kind.valueOf(row.getString("kind").toUpperCase());
        ColumnMetadata.ClusteringOrder order = ColumnMetadata.ClusteringOrder.valueOf(row.getString("clustering_order").toUpperCase());
        AbstractType<?> type = CQLTypeParser.parse(keyspace, row.getString("type"), types);
        if (order == ColumnMetadata.ClusteringOrder.DESC)
            type = ReversedType.getInstance(type);
        ColumnIdentifier name = new ColumnIdentifier(row.getBytes("column_name_bytes"), row.getString("column_name"));
        return new ColumnMetadata(keyspace, table, name, type, row.getInt("position"), kind, null);
    }

    // ---- indexes ----

    private void checkIndexes()
    {
        List<String> search = new ArrayList<>();
        List<String> unloadable = new ArrayList<>();
        for (UntypedResultSet.Row row : indexes)
        {
            String name = row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' + row.getString("index_name");
            String kind = row.has("kind") ? row.getString("kind") : null;
            if (!IndexMetadata.Kind.CUSTOM.name().equals(kind))
                continue;
            Map<String, String> options = row.has("options") ? row.getFrozenTextMap("options") : Map.of();
            String className = options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
            if (className == null)
            {
                unloadable.add(name + " (no " + IndexTarget.CUSTOM_INDEX_OPTION_NAME + " option)");
                continue;
            }
            String expanded = IndexMetadata.expandAliases(className);
            if (Dse6NonCoreTraces.isSearchIndexClass(expanded))
            {
                search.add(name + " (" + expanded + ')');
                continue;
            }
            try
            {
                Class<?> indexClass = FBUtilities.classForName(expanded, "custom indexer");
                if (!Index.class.isAssignableFrom(indexClass))
                    unloadable.add(name + " (" + expanded + " is not an index class)");
            }
            catch (RuntimeException e)
            {
                unloadable.add(name + " (" + expanded + ')');
            }
        }
        if (!search.isEmpty())
            findings.add(blocking("SEARCH_INDEX",
                                  "DSE Search indexes: " + list(search) + "; HCD 2.0 does not support DSE Search, and an upgraded node refuses to start with them",
                                  "DROP SEARCH INDEX ON <keyspace>.<table> on DSE for each, then delete the solr.data directories (runbook section 1, item 1b)"));
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_CLASS",
                                  "indexes of a class HCD 2.0 does not have: " + list(unloadable) + "; an upgraded node would load them as indexes that do " +
                                  "nothing, and the queries using them would fail",
                                  "DROP INDEX on DSE (and recreate them as SAI indexes once the upgrade is complete, if needed)"));
    }

    // ---- views ----

    private void checkViews(Map<String, Types> typesByKeyspace)
    {
        List<String> unloadable = new ArrayList<>();
        List<String> viewsTiered = new ArrayList<>();
        List<String> viewsEncrypted = new ArrayList<>();
        List<String> oldFormat = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : views.entrySet())
        {
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                String name = keyspace.getKey() + '.' + entry.getKey();
                UntypedResultSet.Row row = entry.getValue();
                TableParams params = checkTableParams(name, row, viewsTiered, viewsEncrypted, unloadable, unloadable);
                TableMetadata view = build(keyspace.getKey(), entry.getKey(), row, Set.of(), params, typesByKeyspace, true, unloadable);
                TableMetadata base = built.get(keyspace.getKey() + '.' + row.getString("base_table_name"));
                if (view == null)
                    continue;
                if (base == null)
                {
                    unloadable.add(name + ": its base table " + keyspace.getKey() + '.' + row.getString("base_table_name") + " cannot be loaded");
                    continue;
                }
                List<HiddenColumn> hidden = hiddenColumns.getOrDefault(Pair.create(keyspace.getKey(), entry.getKey()), List.of());
                ColumnMetadata derived = DseViewHiddenColumns.requiredHiddenColumn(view, base);
                if (hidden.isEmpty())
                {
                    if (derived != null)
                        oldFormat.add(name);
                    else
                        viewsHandled.add(name + " (no hidden column)");
                }
                else if (DseViewHiddenColumnCatalog.reproduces(hidden, derived))
                {
                    viewsHandled.add(name + " (hidden column " + derived.name + ')');
                }
                else
                {
                    viewsRefused.add(name + ": DSE keeps the hidden columns " + hidden);
                }
            }
        }
        if (!views.isEmpty() && !hiddenColumnsTableFound)
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "the schema has materialized views but no data directory holds DSE's system_schema." + HIDDEN_COLUMNS +
                                  ", so whether their data can be exchanged with DSE 6 nodes cannot be checked",
                                  "point the tool at every data directory of this DSE node"));
        if (!viewsRefused.isEmpty())
            findings.add(blocking("VIEW_HIDDEN_COLUMNS",
                                  "materialized views with DSE hidden columns HCD 2.0 does not reproduce (it handles only the hidden column of the one " +
                                  "regular base column in the view primary key): " + list(viewsRefused),
                                  DseViewHiddenColumns.REMEDY + " (runbook section 1, item 2)"));
        if (!oldFormat.isEmpty())
            findings.add(info("VIEW_OLD_FORMAT",
                              "materialized views DSE lists no hidden column for (DSE's old view format): " + list(oldFormat) +
                              "; their data is exchanged with DSE 6 nodes as it is"));
        if (!viewsHandled.isEmpty())
            findings.add(info("VIEWS_HANDLED", "materialized views whose data HCD 2.0 exchanges with DSE 6 nodes: " + list(viewsHandled)));
        if (!viewsTiered.isEmpty())
            findings.add(blocking("TIERED_STORAGE",
                                  "materialized views using DSE tiered storage: " + list(viewsTiered) + "; HCD 2.0 does not have it",
                                  "ALTER MATERIALIZED VIEW ... WITH compaction = {'class': 'UnifiedCompactionStrategy'} (or another strategy HCD 2.0 has) on DSE"));
        if (!viewsEncrypted.isEmpty())
            findings.add(blocking("TDE_TABLE",
                                  "encrypted (TDE) materialized views: " + list(viewsEncrypted) + " (decision 3i, runbook section 0)",
                                  "decrypt them on DSE (ALTER MATERIALIZED VIEW ... WITH compression = {'class': 'LZ4Compressor'}, then nodetool " +
                                  "upgradesstables -a on every node) before the upgrade"));
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_TABLE",
                                  "materialized views HCD 2.0 cannot load: " + list(unloadable),
                                  "drop these views on DSE before the upgrade and create them again once no node runs DSE"));
    }

    // ---- dropped columns ----

    /** The types of the dropped columns, which the schema load of an upgraded node parses as well. */
    private void checkDroppedColumns()
    {
        List<String> unloadable = new ArrayList<>();
        for (UntypedResultSet.Row row : droppedColumns)
        {
            String keyspace = row.getString("keyspace_name");
            String name = keyspace + '.' + row.getString("table_name") + '.' + row.getString("column_name");
            try
            {
                CQLTypeParser.parseDroppedType(keyspace, row.has("type") ? row.getString("type") : null);
            }
            catch (RuntimeException e)
            {
                unloadable.add(name + " (type " + (row.has("type") ? row.getString("type") : null) + ": " + e.getMessage() + ')');
            }
        }
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_TABLE",
                                  "dropped columns of a type HCD 2.0 cannot load (the schema load parses them too): " + list(unloadable),
                                  "on DSE, recreate the table without the dropped column's history (copy its data to a new table), or contact support"));
    }

    // ---- functions and triggers ----

    private void checkFunctions()
    {
        List<String> javascript = new ArrayList<>();
        List<String> other = new ArrayList<>();
        for (UntypedResultSet.Row row : functions)
        {
            String language = row.has("language") ? row.getString("language") : null;
            if (language == null || "java".equalsIgnoreCase(language))
                continue;
            List<String> arguments = row.has("argument_types") ? row.getFrozenList("argument_types", UTF8Type.instance) : List.of();
            String name = row.getString("keyspace_name") + '.' + row.getString("function_name") + '(' + String.join(", ", arguments) + ')';
            if ("javascript".equalsIgnoreCase(language))
                javascript.add(name);
            else
                other.add(name + " (language " + language + ')');
        }
        if (!javascript.isEmpty())
            findings.add(blocking("JAVASCRIPT_UDF",
                                  "user-defined functions written in JavaScript: " + list(javascript) + "; HCD 2.0 runs Java functions only",
                                  "rewrite them in Java, or drop them (and the aggregates using them), on DSE"));
        if (!other.isEmpty())
            findings.add(blocking("UDF_LANGUAGE",
                                  "user-defined functions in a language HCD 2.0 does not run: " + list(other),
                                  "rewrite them in Java, or drop them (and the aggregates using them), on DSE"));
    }

    private void checkTriggers()
    {
        List<String> found = new ArrayList<>();
        for (UntypedResultSet.Row row : triggers)
        {
            Map<String, String> options = row.has("options") ? row.getFrozenTextMap("options") : Map.of();
            found.add(row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' + row.getString("trigger_name") + " (class " + options.get("class") + ')');
        }
        if (!found.isEmpty())
            findings.add(warning("TRIGGER",
                                 "triggers: " + list(found),
                                 "build each trigger class against HCD 2.0 and put its jar in the triggers directory of HCD 2.0 before the node starts"));
    }

    // ---- access controls ----

    private void checkAccessControls()
    {
        checkRowLevelTables();
        DseTableReader.TableRows rows;
        try
        {
            rows = DseTableReader.read(dataDirectories, SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, List.of("role"), List.of("resource"));
        }
        catch (Exception e)
        {
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "cannot read system_auth." + AuthKeyspace.ROLE_PERMISSIONS + " (" + e + "), so the DSE access controls this software does not " +
                                  "enforce cannot be checked",
                                  "run the tool as the user DSE runs as (or as root); if an sstable is damaged, repair it on DSE first"));
            return;
        }
        rolePermissionsRows = rows.rows.size();
        if (!rows.found)
            findings.add(warning("NO_ROLE_PERMISSIONS",
                                 "no data directory holds system_auth." + AuthKeyspace.ROLE_PERMISSIONS + ", which DSE creates on every node: the DSE access " +
                                 "controls cannot be checked on this node",
                                 "point the tool at every data directory of this DSE node; the reports of the other nodes cover the partitions this node " +
                                 "would hold"));
        else if (rows.sstables.isEmpty())
            findings.add(info("NO_ROLE_PERMISSIONS",
                              "system_auth." + AuthKeyspace.ROLE_PERMISSIONS + " has no sstable on this node (it holds no replica of a partition, or " +
                              "nothing was flushed yet): the reports of the other nodes cover the grants"));
        withoutToc.addAll(rows.withoutToc);
        List<String> restrictions = new ArrayList<>();
        List<String> rowGrants = new ArrayList<>();
        List<String> proxy = new ArrayList<>();
        List<String> delegations = new ArrayList<>();
        List<String> lone = new ArrayList<>();
        List<String> unknownPermissions = new ArrayList<>();
        List<String> unknownResources = new ArrayList<>();
        for (UntypedResultSet.Row row : rows.rows)
        {
            String role = row.getString("role");
            String resource = row.getString("resource");
            Set<String> permissions = row.has("permissions") ? row.getSet("permissions", UTF8Type.instance) : Set.of();
            if (row.has(Dse6AccessControlCheck.RESTRICTED_COLUMN) && !row.getSet(Dse6AccessControlCheck.RESTRICTED_COLUMN, UTF8Type.instance).isEmpty())
                restrictions.add(Dse6AccessControlCheck.permissionsEntry(role, resource, row.getSet(Dse6AccessControlCheck.RESTRICTED_COLUMN, UTF8Type.instance)));
            if (row.has(Dse6AccessControlCheck.GRANTABLES_COLUMN) && !row.getSet(Dse6AccessControlCheck.GRANTABLES_COLUMN, UTF8Type.instance).isEmpty())
                delegations.add(Dse6AccessControlCheck.permissionsEntry(role, resource, row.getSet(Dse6AccessControlCheck.GRANTABLES_COLUMN, UTF8Type.instance)));
            if (resource.startsWith(Dse6AccessControlCheck.ROWS_RESOURCE_PREFIX))
            {
                rowGrants.add(Dse6AccessControlCheck.permissionsEntry(role, resource, permissions));
                continue;
            }
            if (permissions.isEmpty())
                continue;
            Set<String> proxyNames = new TreeSet<>();
            for (String permission : permissions)
                if (permission.startsWith(PROXY_PERMISSION_PREFIX))
                    proxyNames.add(permission);
            if (!proxyNames.isEmpty())
                proxy.add(Dse6AccessControlCheck.permissionsEntry(role, resource, proxyNames));
            if (!CassandraAuthorizer.isKnownResourceName(resource))
            {
                unknownResources.add(Dse6AccessControlCheck.permissionsEntry(role, resource, permissions));
                continue;
            }
            String loneName = CassandraAuthorizer.dseLoneWriteGrantName(resource, permissions);
            if (loneName != null)
                lone.add("role '" + role + "' on " + resource + ": " + loneName);
            List<String> unknown = CassandraAuthorizer.unknownPermissionNames(resource, permissions);
            unknown.removeAll(proxyNames);
            if (!unknown.isEmpty())
                unknownPermissions.add(Dse6AccessControlCheck.permissionsEntry(role, resource, new TreeSet<>(unknown)));
        }
        Collections.sort(restrictions);
        Collections.sort(rowGrants);
        if (!restrictions.isEmpty())
            findings.add(blocking("RESTRICT",
                                  "DSE RESTRICT entries in system_auth.role_permissions: " + list(restrictions) + "; HCD 2.0 does not enforce them, so ignored " +
                                  "they would grant access, and an upgraded node refuses to start while they exist (SECURITY.md section 1)",
                                  "UNRESTRICT each of them on DSE before the upgrade (runbook section 1, item 1)"));
        if (!rowGrants.isEmpty())
            findings.add(blocking("ROW_LEVEL_ACCESS",
                                  "DSE row-level access control grants in system_auth.role_permissions: " + list(rowGrants) + "; HCD 2.0 does not enforce them " +
                                  "(SECURITY.md section 1)",
                                  "REVOKE the row-level grants and run UNRESTRICT ROWS on every restricted table on DSE before the upgrade " +
                                  "(runbook section 1, item 1)"));
        // DSE grants every permission of a role to the role that creates it, PROXY.LOGIN and PROXY.EXECUTE included, so
        // these rows exist on most clusters whether or not an application logs in by proxy: a warning, not a refusal
        if (!proxy.isEmpty())
            findings.add(warning("PROXY_GRANT",
                                 "DSE proxy authentication grants (DSE also grants them to the creator of every role): " + list(proxy) + "; HCD 2.0 has no " +
                                 "proxy login or proxy execution, so an application relying on them cannot log in or run as the proxied role once its " +
                                 "coordinator runs HCD 2.0",
                                 "make every application that uses proxy login or execution log in as the role it needs before the upgrade; the grants " +
                                 "themselves can stay"));
        if (!delegations.isEmpty())
            findings.add(warning("DELEGATION",
                                 "DSE AUTHORIZE FOR delegations (grantables): " + list(delegations) + "; HCD 2.0 drops them, so these roles can no longer grant " +
                                 "those permissions",
                                 "grant AUTHORIZE to the roles that must keep granting, once the upgrade is complete"));
        if (!lone.isEmpty())
            findings.add(warning("LONE_WRITE_GRANT",
                                 "DSE UPDATE or TRUNCATE granted alone (decision 3f): " + list(lone) + "; HCD 2.0 has MODIFY only, which grants both, so it " +
                                 "drops these grants rather than widen them, and the roles lose them",
                                 "GRANT MODIFY where the role should also have the other permission, or accept the loss"));
        if (!unknownPermissions.isEmpty())
            findings.add(warning("DSE_ONLY_PERMISSION",
                                 "DSE permissions HCD 2.0 does not have, which it ignores: " + list(unknownPermissions),
                                 "check that no application relies on them; grant the closest HCD 2.0 permission where one exists"));
        if (!unknownResources.isEmpty())
            findings.add(warning("DSE_ONLY_RESOURCE",
                                 "grants on DSE resources HCD 2.0 does not have, which it ignores: " + list(unknownResources),
                                 "check that no application relies on them"));
        if (!rows.rows.isEmpty())
            findings.add(info("AUTH_REPLICA",
                              "system_auth.role_permissions was read from this node's replica (" + rows.rows.size() + " rows): a node holds only the " +
                              "partitions it replicates, so check the reports of every node (the aggregate mode does)"));
    }

    private void checkRowLevelTables()
    {
        List<String> restricted = new ArrayList<>();
        List<String> otherExtensions = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : tables.entrySet())
        {
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                UntypedResultSet.Row row = entry.getValue();
                if (!row.has("extensions"))
                    continue;
                Map<String, ByteBuffer> extensions = row.getFrozenMap("extensions", UTF8Type.instance, BytesType.instance);
                String name = keyspace.getKey() + '.' + entry.getKey();
                ByteBuffer tenant = extensions.get(Dse6AccessControlCheck.RLAC_EXTENSION_KEY);
                if (tenant != null)
                    restricted.add(name + " (tenant column " + Dse6AccessControlCheck.tenantColumn(tenant) + ')');
                Set<String> others = new TreeSet<>(extensions.keySet());
                others.remove(Dse6AccessControlCheck.RLAC_EXTENSION_KEY);
                if (!others.isEmpty())
                    otherExtensions.add(name + ": " + others);
            }
        }
        if (!restricted.isEmpty())
            findings.add(blocking("ROW_LEVEL_ACCESS",
                                  "tables restricted to rows by DSE row-level access control (" + Dse6AccessControlCheck.RLAC_EXTENSION_KEY + "): " +
                                  list(restricted) + "; HCD 2.0 does not enforce it (SECURITY.md section 1)",
                                  "UNRESTRICT ROWS ON <keyspace>.<table> for each on DSE, and REVOKE the row-level grants (runbook section 1, item 1)"));
        if (!otherExtensions.isEmpty())
            findings.add(info("TABLE_EXTENSIONS",
                              "tables with schema extensions other than " + Dse6AccessControlCheck.RLAC_EXTENSION_KEY + ", kept and not interpreted by HCD 2.0: " +
                              list(otherExtensions)));
    }
}
