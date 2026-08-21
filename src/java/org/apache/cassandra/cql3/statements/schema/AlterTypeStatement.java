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
package org.apache.cassandra.cql3.statements.schema;

import java.util.ArrayList;
import java.util.Objects;
import java.util.Collections;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.audit.AuditLogContext;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.Constants;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.UTName;
import org.apache.cassandra.cql3.statements.RawKeyspaceAwareStatement;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Event.SchemaChange;
import org.apache.cassandra.transport.Event.SchemaChange.Change;
import org.apache.cassandra.transport.Event.SchemaChange.Target;
import org.apache.cassandra.utils.Collections3;

import static com.google.common.collect.Iterables.any;
import static com.google.common.collect.Iterables.filter;
import static com.google.common.collect.Iterables.transform;
import static java.lang.String.join;
import static java.util.function.Predicate.isEqual;
import static java.util.stream.Collectors.toList;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;

public abstract class AlterTypeStatement extends AlterSchemaStatement
{
    protected final String typeName;
    protected final boolean ifExists;

    public AlterTypeStatement(String queryString, String keyspaceName, String typeName, boolean ifExists)
    {
        super(queryString, keyspaceName);
        this.ifExists = ifExists;
        this.typeName = typeName;
    }

    public void authorize(ClientState client)
    {
        client.ensureAllTablesPermission(keyspaceName, Permission.ALTER);
    }

    SchemaChange schemaChangeEvent(Keyspaces.KeyspacesDiff diff)
    {
        return new SchemaChange(Change.UPDATED, Target.TYPE, keyspaceName, typeName);
    }

    public Keyspaces apply(Keyspaces schema)
    {
        KeyspaceMetadata keyspace = schema.getNullable(keyspaceName);

        UserType type = null == keyspace
                      ? null
                      : keyspace.types.getNullable(bytes(typeName));

        if (null == type)
        {
            if (!ifExists)
                throw ire("Type %s.%s doesn't exist", keyspaceName, typeName);
            return schema;
        }

        UserType updated = apply(keyspace, type);
        CreateTypeStatement.validate(updated);

        KeyspaceMetadata newKeyspace = keyspace.withUpdatedUserType(updated);

        // Field-path SAI index targets are persisted as strings and re-resolved BY NAME on every index
        // (re)load: altering a UDT so that a stored target path no longer resolves (a field rename), or
        // resolves to a different column/field, must be rejected. newKeyspace.validate below does catch the
        // unresolvable case (its re-parse fails), but with an opaque "Failed to retrieve target column" error
        // and no protection against a rename that makes the path resolve DIFFERENTLY; check explicitly first,
        // with a clear error — the same hazard the ALTER TABLE ADD/RENAME ambiguity guard covers. Resolution
        // identity is compared by column name, target type and field path (NOT full ColumnMetadata equality:
        // every column referencing the altered type legitimately changes its type object).
        for (TableMetadata beforeTable : keyspace.tables)
        {
            TableMetadata afterTable = newKeyspace.tables.getNullable(beforeTable.name);
            if (afterTable == null)
                continue;
            for (IndexMetadata index : beforeTable.indexes)
            {
                String targetString = index.options.get(IndexTarget.TARGET_OPTION_NAME);
                if (targetString == null)
                    continue;
                TargetParser.ParsedTarget before = TargetParser.parse(beforeTable, targetString);
                TargetParser.ParsedTarget after = TargetParser.parse(afterTable, targetString);
                // Physical identity = column name + target type + the FIELD POSITIONS the path names resolve
                // to. Comparing path names alone would miss a rename set that reassigns a targeted name to a
                // different field (RENAME city TO town AND town TO city): the path stays name-resolvable but
                // now addresses the other field's data, silently corrupting the index on the next (re)load.
                boolean sameResolution = before == null
                                         ? after == null
                                         : after != null
                                           && before.column.name.equals(after.column.name)
                                           && before.type == after.type
                                           && before.path.equals(after.path)
                                           && Objects.equals(resolvePathPositions(before), resolvePathPositions(after));
                if (!sameResolution)
                    throw ire("Cannot alter type %s.%s: the target '%s' of index %s would no longer resolve to " +
                              "the same column or field path (drop and recreate the index around the type change)",
                              keyspaceName, typeName, targetString, index.name);
            }
        }

        newKeyspace.validate(state);

        return schema.withAddedOrUpdated(newKeyspace);
    }

    abstract UserType apply(KeyspaceMetadata keyspace, UserType type);

    /**
     * The field positions the target's path names resolve to, walked from the path root type — the physical
     * identity of the addressed field chain — or {@code null} when a segment does not resolve.
     */
    private static List<Integer> resolvePathPositions(TargetParser.ParsedTarget target)
    {
        if (!target.hasPath())
            return Collections.emptyList();
        AbstractType<?> current = IndexTarget.pathRootType(target.column.type, target.type);
        List<Integer> positions = new ArrayList<>(target.path.size());
        for (FieldIdentifier field : target.path)
        {
            current = current.unwrap();
            if (!(current instanceof UserType))
                return null;
            int position = ((UserType) current).fieldPosition(field);
            if (position < 0)
                return null;
            positions.add(position);
            current = ((UserType) current).fieldType(position);
        }
        return positions;
    }

    @Override
    public AuditLogContext getAuditLogContext()
    {
        return new AuditLogContext(AuditLogEntryType.ALTER_TYPE, keyspaceName, typeName);
    }

    public String toString()
    {
        return String.format("%s (%s, %s)", getClass().getSimpleName(), keyspaceName, typeName);
    }

    // CNDB-14199: the method is needed for CNDB
    public boolean containsDateRangeTypeColumn()
    {
        // Classes that need this method exposed have to override it
        return false;
    }

    private static final class AddField extends AlterTypeStatement
    {
        private final FieldIdentifier fieldName;
        private final CQL3Type.Raw type;
        private final boolean ifFieldNotExists;

        private ClientState state;

        private AddField(String queryString, String keyspaceName, String typeName,
                         FieldIdentifier fieldName, CQL3Type.Raw type, boolean ifExists, boolean ifFieldNotExists)
        {
            super(queryString, keyspaceName, typeName, ifExists);
            this.fieldName = fieldName;
            this.ifFieldNotExists = ifFieldNotExists;
            this.type = type;
        }

        @Override
        public void validate(ClientState state)
        {
            super.validate(state);

            // save the query state to use it for guardrails validation in #apply
            this.state = state;
        }

        UserType apply(KeyspaceMetadata keyspace, UserType userType)
        {
            if (type.isCounter())
                throw ire("A user type cannot contain counters");

            if (type.isUDT() && !type.isFrozen())
                throw ire("A user type cannot contain non-frozen UDTs");

            if (userType.fieldPosition(fieldName) >= 0)
            {
                if (!ifFieldNotExists)
                    throw ire("Cannot add field %s to type %s: a field with name %s already exists", fieldName, userType.getCqlTypeName(), fieldName);
                return userType;
            }

            AbstractType<?> fieldType = type.prepare(keyspaceName, keyspace.types).getType();
            if (fieldType.referencesUserType(userType.name))
                throw ire("Cannot add new field %s of type %s to user type %s as it would create a circular reference", fieldName, type, userType.getCqlTypeName());

            Collection<TableMetadata> tablesWithTypeInPartitionKey = findTablesReferencingTypeInPartitionKey(keyspace, userType);
            if (!tablesWithTypeInPartitionKey.isEmpty())
            {
                throw ire("Cannot add new field %s of type %s to user type %s as the type is being used in partition key by the following tables: %s",
                          fieldName, type, userType.getCqlTypeName(),
                          String.join(", ", transform(tablesWithTypeInPartitionKey, TableMetadata::toString)));
            }

            Guardrails.fieldsPerUDT.guard(userType.size() + 1, userType.getNameAsString(), false, state);
            type.validate(state, "Field " + fieldName);

            ImmutableList<FieldIdentifier> fieldNames = Collections3.withAppended(userType.fieldNames(), fieldName);
            ImmutableList<AbstractType<?>> fieldTypes = Collections3.withAppended(userType.fieldTypes(), fieldType);
            return new UserType(keyspaceName, userType.name, fieldNames, fieldTypes, true);
        }

        @Override
        public boolean containsDateRangeTypeColumn()
        {
            return type.isDateRange();
        }

        private static Collection<TableMetadata> findTablesReferencingTypeInPartitionKey(KeyspaceMetadata keyspace, UserType userType)
        {
            Collection<TableMetadata> tables = new ArrayList<>();
            filter(keyspace.tablesAndViews(),
                   table -> any(table.partitionKeyColumns(), column -> column.type.referencesUserType(userType.name)))
                  .forEach(tables::add);
            return tables;
        }
    }

    private static final class RenameFields extends AlterTypeStatement
    {
        private final Map<FieldIdentifier, FieldIdentifier> renamedFields;
        private final boolean ifFieldExists;

        private RenameFields(String queryString, String keyspaceName, String typeName,
                             Map<FieldIdentifier, FieldIdentifier> renamedFields, boolean ifExists, boolean ifFieldExists)
        {
            super(queryString, keyspaceName, typeName, ifExists);
            this.ifFieldExists = ifFieldExists;
            this.renamedFields = renamedFields;
        }

        UserType apply(KeyspaceMetadata keyspace, UserType userType)
        {
            List<String> dependentAggregates =
                keyspace.userFunctions
                        .udas()
                        .filter(uda -> null != uda.initialCondition() && uda.stateType().referencesUserType(userType.name))
                        .map(uda -> uda.name().toString())
                        .collect(toList());

            if (!dependentAggregates.isEmpty())
            {
                throw ire("Cannot alter user type %s as it is still used in INITCOND by aggregates %s",
                          userType.getCqlTypeName(),
                          join(", ", dependentAggregates));
            }

            List<FieldIdentifier> fieldNames = new ArrayList<>(userType.fieldNames());

            renamedFields.forEach((oldName, newName) ->
            {
                int idx = userType.fieldPosition(oldName);
                if (idx < 0)
                {
                    if (!ifFieldExists)
                        throw ire("Unkown field %s in user type %s", oldName, userType.getCqlTypeName());
                    return;
                }
                fieldNames.set(idx, newName);
            });

            fieldNames.forEach(name ->
            {
                if (fieldNames.stream().filter(isEqual(name)).count() > 1)
                    throw ire("Duplicate field name %s in type %s", name, keyspaceName, userType.getCqlTypeName());
            });

            return new UserType(keyspaceName, userType.name, fieldNames, userType.fieldTypes(), true);
        }
    }

    private static final class AlterField extends AlterTypeStatement
    {
        private AlterField(String queryString, String keyspaceName, String typeName, boolean ifExists)
        {
            super(queryString, keyspaceName, typeName, ifExists);
        }

        UserType apply(KeyspaceMetadata keyspace, UserType userType)
        {
            throw ire("Altering field types is no longer supported");
        }
    }

    public static final class Raw extends RawKeyspaceAwareStatement<AlterTypeStatement>
    {
        private enum Kind
        {
            ADD_FIELD, RENAME_FIELDS, ALTER_FIELD
        }

        private final UTName name;
        private final boolean ifExists;
        private boolean ifFieldExists;
        private boolean ifFieldNotExists;

        private Kind kind;

        // ADD
        private FieldIdentifier newFieldName;
        private CQL3Type.Raw newFieldType;

        // RENAME
        private final Map<FieldIdentifier, FieldIdentifier> renamedFields = new HashMap<>();

        public Raw(UTName name, boolean ifExists)
        {
            this.ifExists = ifExists;
            this.name = name;
        }

        @Override
        public AlterTypeStatement prepare(ClientState state, UnaryOperator<String> keyspaceMapper)
        {
            String keyspaceName = keyspaceMapper.apply(name.hasKeyspace() ? name.getKeyspace() : state.getKeyspace());
            String typeName = name.getStringTypeName();

            switch (kind)
            {
                case     ADD_FIELD:
                    if (keyspaceMapper != Constants.IDENTITY_STRING_MAPPER)
                        newFieldType.forEachUserType(utName -> utName.updateKeyspaceIfDefined(keyspaceMapper));
                    return new AddField(rawCQLStatement, keyspaceName, typeName, newFieldName, newFieldType, ifExists, ifFieldNotExists);
                case RENAME_FIELDS: return new RenameFields(rawCQLStatement, keyspaceName, typeName, renamedFields, ifExists, ifFieldExists);
                case   ALTER_FIELD: return new AlterField(rawCQLStatement, keyspaceName, typeName, ifExists);
            }

            throw new AssertionError();
        }

        public void add(FieldIdentifier name, CQL3Type.Raw type)
        {
            kind = Kind.ADD_FIELD;
            newFieldName = name;
            newFieldType = type;
        }

        public void ifFieldNotExists(boolean ifNotExists)
        {
            this.ifFieldNotExists = ifNotExists;
        }

        public void rename(FieldIdentifier from, FieldIdentifier to)
        {
            kind = Kind.RENAME_FIELDS;
            renamedFields.put(from, to);
        }

        public void ifFieldExists(boolean ifExists)
        {
            this.ifFieldExists = ifExists;
        }

        public void alter(FieldIdentifier name, CQL3Type.Raw type)
        {
            kind = Kind.ALTER_FIELD;
        }
    }
}
