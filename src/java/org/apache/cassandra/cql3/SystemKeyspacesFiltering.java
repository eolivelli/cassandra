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
package org.apache.cassandra.cql3;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.DataResource;
import org.apache.cassandra.auth.IAuthorizer;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * {@code system_keyspaces_filtering}: a user that is not a superuser sees in {@code system} and {@code system_schema},
 * in DESCRIBE and in the schema change events only the keyspaces it has {@link Permission#DESCRIBE} on, with the rules
 * of DSE 6.8 and 6.9.
 */
public final class SystemKeyspacesFiltering
{
    private static final Logger logger = LoggerFactory.getLogger(SystemKeyspacesFiltering.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1L, TimeUnit.MINUTES);

    // never created again once the native transport is shut down
    private static ExecutorPlus eventExecutor;
    private static boolean eventsShutDown;

    private static final Set<String> UNFILTERED_SYSTEM_TABLES = ImmutableSet.of(SystemKeyspace.LOCAL,
                                                                                SystemKeyspace.LEGACY_PEERS,
                                                                                SystemKeyspace.PEERS_V2);

    // system tables whose first partition key column is a keyspace name: only the rows of describable keyspaces
    private static final Set<String> KEYSPACE_SYSTEM_TABLES = ImmutableSet.of(SystemKeyspace.LEGACY_SSTABLE_ACTIVITY,
                                                                              SystemKeyspace.SSTABLE_ACTIVITY_V2,
                                                                              SystemKeyspace.LEGACY_SIZE_ESTIMATES,
                                                                              SystemKeyspace.TABLE_ESTIMATES,
                                                                              SystemKeyspace.BUILT_INDEXES,
                                                                              SystemKeyspace.BUILT_VIEWS,
                                                                              SystemKeyspace.LEGACY_AVAILABLE_RANGES,
                                                                              SystemKeyspace.AVAILABLE_RANGES_V2,
                                                                              SystemKeyspace.VIEW_BUILDS_IN_PROGRESS);

    // the system tables shown in system_schema and DESCRIBE; the other system tables return no rows
    private static final Set<String> VISIBLE_SYSTEM_TABLES =
        Sets.union(UNFILTERED_SYSTEM_TABLES, KEYSPACE_SYSTEM_TABLES).immutableCopy();

    // system_schema tables whose first clustering column is a table or view name
    private static final Set<String> TABLE_SCHEMA_TABLES = ImmutableSet.of(SchemaKeyspaceTables.TABLES,
                                                                           SchemaKeyspaceTables.COLUMNS,
                                                                           SchemaKeyspaceTables.DROPPED_COLUMNS,
                                                                           SchemaKeyspaceTables.VIEWS,
                                                                           SchemaKeyspaceTables.INDEXES,
                                                                           SchemaKeyspaceTables.TRIGGERS,
                                                                           SchemaKeyspaceTables.COLUMN_MASKS);

    private SystemKeyspacesFiltering()
    {
    }

    /**
     * With the filtering on, whether a SELECT on the resource needs no grant: the tables readable without the filtering
     * but those of {@code system_traces}, as in DSE, and the system tables filtered by keyspace.
     */
    public static boolean isReadable(DataResource data)
    {
        if (ClientState.READABLE_SYSTEM_RESOURCES.contains(data))
            return !SchemaConstants.TRACE_KEYSPACE_NAME.equals(data.getKeyspace());
        return data.isTableLevel()
               && SchemaConstants.SYSTEM_KEYSPACE_NAME.equals(data.getKeyspace())
               && KEYSPACE_SYSTEM_TABLES.contains(data.getTable());
    }

    // DSE 6's system keyspace kept by the upgrade from DSE
    private static final String DSE_BACKUP_KEYSPACE = "system_backups";

    // DSE 6.8 and 6.9's system keyspaces: DESCRIBE on ALL KEYSPACES does not cover them, their events go to everyone
    public static boolean isSystemKeyspace(String keyspace)
    {
        return SchemaConstants.isSystemKeyspace(keyspace) || DSE_BACKUP_KEYSPACE.equals(keyspace);
    }

    private static Set<String> describableKeyspaces(ClientState state)
    {
        AuthenticatedUser user = state.getUser();
        boolean allKeyspaces = user.getPermissions(DataResource.root()).contains(Permission.DESCRIBE);
        ImmutableSet.Builder<String> keyspaces = ImmutableSet.builder();
        for (String keyspace : Schema.instance.getKeyspaces())
        {
            if (describes(keyspace, allKeyspaces, on -> user.getPermissions(on).contains(Permission.DESCRIBE)))
                keyspaces.add(keyspace);
        }
        return keyspaces.build();
    }

    // DESCRIBE on the keyspace, or on all keyspaces (allKeyspaces) for one that is not a system keyspace
    private static boolean describes(String keyspace, boolean allKeyspaces, Predicate<DataResource> describeOn)
    {
        return (allKeyspaces && !isSystemKeyspace(keyspace)) || describeOn.test(DataResource.keyspace(keyspace));
    }

    /** Sends the schema change events in order, off the thread changing the schema, which never waits for them. */
    public static synchronized void dispatch(Runnable delivery)
    {
        if (eventsShutDown)
            return;
        if (eventExecutor == null)
            eventExecutor = executorFactory().sequential("SystemKeyspacesFilteringEvents");
        eventExecutor.execute(delivery);
    }

    public static synchronized void shutdownEvents()
    {
        eventsShutDown = true;
        if (eventExecutor != null)
            eventExecutor.shutdown();
    }

    /**
     * Whether the user of a connection receives the schema change events of a keyspace that is not a system keyspace,
     * now; a failed read sends it nothing. The permissions are read from the authorizer, not from the permissions
     * cache, which GRANT and REVOKE do not invalidate here (DSE's do).
     */
    public static boolean receives(ClientState state, String keyspace)
    {
        AuthenticatedUser user = state.getUser();
        try
        {
            if (!state.isOrdinaryUser())
                return true;
            IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
            boolean allKeyspaces = authorizer.authorize(user, DataResource.root()).contains(Permission.DESCRIBE);
            return describes(keyspace, allKeyspaces,
                             on -> authorizer.authorize(user, on).contains(Permission.DESCRIBE));
        }
        catch (RuntimeException e)
        {
            noSpamLogger.warn("Not sending a schema change of keyspace {} to {}", keyspace, user.getName(), e);
            return false;
        }
    }

    /** Whether the expression is the one {@link #filter} adds. */
    public static boolean isFilterExpression(RowFilter.Expression expression)
    {
        return expression instanceof Expression;
    }

    /** The row filter of a SELECT on the table, restricted to what the user may see. */
    public static RowFilter filter(RowFilter filter, TableMetadata table, ClientState state)
    {
        if (!DatabaseDescriptor.isSystemKeyspacesFilteringEnabled() || filter.isUnsatisfiable())
            return filter;
        boolean system = SchemaConstants.SYSTEM_KEYSPACE_NAME.equals(table.keyspace);
        boolean schema = SchemaConstants.SCHEMA_KEYSPACE_NAME.equals(table.keyspace);
        if (!(schema || (system && !UNFILTERED_SYSTEM_TABLES.contains(table.name))) || !state.isOrdinaryUser())
            return filter;

        if (system && !KEYSPACE_SYSTEM_TABLES.contains(table.name))
            return RowFilter.REJECT_ALL;
        ColumnMetadata column = schema && TABLE_SCHEMA_TABLES.contains(table.name) ? table.clusteringColumns().get(0)
                                                                                   : table.partitionKeyColumns().get(0);
        return filter.withUserExpression(new Expression(column, describableKeyspaces(state)));
    }

    /** The keyspaces DESCRIBE shows to the user: those it sees in {@code system_schema}, and the virtual keyspaces. */
    public static Keyspaces describable(Keyspaces keyspaces, ClientState state)
    {
        if (!DatabaseDescriptor.isSystemKeyspacesFilteringEnabled() || !state.isOrdinaryUser())
            return keyspaces;

        Set<String> describable = describableKeyspaces(state);
        Keyspaces.Builder builder = Keyspaces.builder();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            if (SchemaConstants.SYSTEM_KEYSPACE_NAME.equals(keyspace.name))
                builder.add(keyspace.withSwapped(keyspace.tables.filter(t -> VISIBLE_SYSTEM_TABLES.contains(t.name))));
            else if (SchemaConstants.SCHEMA_KEYSPACE_NAME.equals(keyspace.name)
                     || keyspace.isVirtual()
                     || describable.contains(keyspace.name))
                builder.add(keyspace);
        }
        return builder.build();
    }

    /**
     * Keeps the rows of the keyspaces the user may describe, the rows of {@code system_schema} itself, and in
     * {@code system_schema} the rows of {@code system} for its visible tables. Only ever evaluated on the local node,
     * with the keyspaces the user may see decided before the read.
     */
    private static final class Expression extends RowFilter.UserExpression
    {
        private final Set<String> describable;

        private Expression(ColumnMetadata column, Set<String> describable)
        {
            super(column, Operator.EQ, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            this.describable = describable;
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            if (!SchemaConstants.SCHEMA_KEYSPACE_NAME.equals(metadata.keyspace))
                return describable.contains(UTF8Type.instance.compose(getValue(metadata, partitionKey, row, nowInSec)));

            // system_schema: the partition key is the keyspace name, the column may be the table name
            String keyspace = UTF8Type.instance.compose(partitionKey.getKey());
            if (SchemaConstants.SCHEMA_KEYSPACE_NAME.equals(keyspace))
                return true;
            if (SchemaConstants.SYSTEM_KEYSPACE_NAME.equals(keyspace))
                return !column.isClusteringColumn()
                       || VISIBLE_SYSTEM_TABLES.contains(UTF8Type.instance.compose(row.clustering().bufferAt(0)));
            return describable.contains(keyspace);
        }

        @Override
        protected void serialize(DataOutputPlus out, int version)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected long serializedSize(int version)
        {
            throw new UnsupportedOperationException();
        }
    }
}
