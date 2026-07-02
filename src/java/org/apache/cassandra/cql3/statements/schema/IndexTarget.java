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

import java.util.Collections;
import java.util.List;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

public class IndexTarget
{
    public static final String TARGET_OPTION_NAME = "target";
    public static final String CUSTOM_INDEX_OPTION_NAME = "class_name";

    public final ColumnIdentifier column;
    public final Type type;

    /**
     * An optional path of UDT field names allowing an index target to address a field nested inside a UDT column,
     * e.g. {@code address.city} or {@code address.geo.lat}. An empty path is the regular whole-column target.
     */
    public final List<FieldIdentifier> path;

    public IndexTarget(ColumnIdentifier column, Type type)
    {
        this(column, type, Collections.emptyList());
    }

    public IndexTarget(ColumnIdentifier column, Type type, List<FieldIdentifier> path)
    {
        this.column = column;
        this.type = type;
        this.path = ImmutableList.copyOf(path);
    }

    public boolean hasPath()
    {
        return !path.isEmpty();
    }

    public String asCqlString()
    {
        String base = type == Type.SIMPLE
                    ? column.toCQLString()
                    : String.format("%s(%s)", type.toString(), column.toCQLString());

        if (path.isEmpty())
            return base;

        StringBuilder sb = new StringBuilder(base);
        for (FieldIdentifier field : path)
            sb.append('.').append(ColumnIdentifier.maybeQuote(field.toString()));
        return sb.toString();
    }

    /**
     * Resolves a UDT field path against the type of the column it applies to, returning the type of the terminal
     * field. Every non-terminal segment (and the root type) must be a UDT (frozen or non-frozen root).
     *
     * @param rootType the type of the indexed column
     * @param path the field path (must not be empty)
     * @param columnName the name of the column, only used for error messages
     * @return the type of the field addressed by the last path segment
     * @throws org.apache.cassandra.exceptions.InvalidRequestException if any segment doesn't resolve
     */
    public static AbstractType<?> resolvePathType(AbstractType<?> rootType, List<FieldIdentifier> path, ColumnIdentifier columnName)
    {
        assert !path.isEmpty();

        AbstractType<?> current = rootType.unwrap();
        StringBuilder resolved = new StringBuilder(columnName.toCQLString());
        for (FieldIdentifier field : path)
        {
            current = current.unwrap();
            if (!(current instanceof UserType))
                throw invalidRequest("Cannot resolve field '%s' on '%s' of type %s: only UDT fields support field paths",
                                     field, resolved, current.asCQL3Type());

            UserType userType = (UserType) current;
            int position = userType.fieldPosition(field);
            if (position < 0)
                throw invalidRequest("Unknown field '%s' in UDT %s referenced by index target on column '%s'",
                                     field, userType.getCqlTypeName(), columnName);

            current = userType.fieldType(position);
            resolved.append('.').append(ColumnIdentifier.maybeQuote(field.toString()));
        }
        return current;
    }

    /**
     * Resolves a UDT field path against the type of the column it applies to, returning the positions of each
     * addressed field inside its enclosing UDT. Positions (not names) are the stable representation of a path:
     * they survive {@code ALTER TYPE ... RENAME} and are how UDT cell paths are stored.
     *
     * @param rootType the type of the indexed column
     * @param path the field path (must not be empty)
     * @param columnName the name of the column, only used for error messages
     * @return the field positions addressed by the path segments, one per segment
     * @throws org.apache.cassandra.exceptions.InvalidRequestException if any segment doesn't resolve
     */
    public static int[] resolvePathPositions(AbstractType<?> rootType, List<FieldIdentifier> path, ColumnIdentifier columnName)
    {
        assert !path.isEmpty();

        int[] positions = new int[path.size()];
        AbstractType<?> current = rootType.unwrap();
        for (int i = 0; i < path.size(); i++)
        {
            FieldIdentifier field = path.get(i);
            current = current.unwrap();
            if (!(current instanceof UserType))
                throw invalidRequest("Cannot resolve field '%s' on column '%s' of type %s: only UDT fields support field paths",
                                     field, columnName, current.asCQL3Type());

            UserType userType = (UserType) current;
            int position = userType.fieldPosition(field);
            if (position < 0)
                throw invalidRequest("Unknown field '%s' in UDT %s referenced by field path on column '%s'",
                                     field, userType.getCqlTypeName(), columnName);

            positions[i] = position;
            current = userType.fieldType(position);
        }
        return positions;
    }

    public static class Raw
    {
        private final ColumnIdentifier column;
        private final Type type;
        private final List<FieldIdentifier> path;

        private Raw(ColumnIdentifier column, Type type, List<FieldIdentifier> path)
        {
            this.column = column;
            this.type = type;
            this.path = ImmutableList.copyOf(path);
        }

        public static Raw simpleIndexOn(ColumnIdentifier c)
        {
            return simpleIndexOn(c, Collections.emptyList());
        }

        public static Raw simpleIndexOn(ColumnIdentifier c, List<FieldIdentifier> path)
        {
            return new Raw(c, Type.SIMPLE, path);
        }

        public static Raw valuesOf(ColumnIdentifier c)
        {
            return valuesOf(c, Collections.emptyList());
        }

        public static Raw valuesOf(ColumnIdentifier c, List<FieldIdentifier> path)
        {
            return new Raw(c, Type.VALUES, path);
        }

        public static Raw keysOf(ColumnIdentifier c)
        {
            return keysOf(c, Collections.emptyList());
        }

        public static Raw keysOf(ColumnIdentifier c, List<FieldIdentifier> path)
        {
            return new Raw(c, Type.KEYS, path);
        }

        public static Raw keysAndValuesOf(ColumnIdentifier c)
        {
            return keysAndValuesOf(c, Collections.emptyList());
        }

        public static Raw keysAndValuesOf(ColumnIdentifier c, List<FieldIdentifier> path)
        {
            return new Raw(c, Type.KEYS_AND_VALUES, path);
        }

        public static Raw fullCollection(ColumnIdentifier c)
        {
            return new Raw(c, Type.FULL, Collections.emptyList());
        }

        public IndexTarget prepare(TableMetadata table)
        {
            // Until we've prepared the target column, we can't be certain about the target type
            // because (for backwards compatibility) an index on a collection's values uses the
            // same syntax as an index on a regular column (i.e. the 'values' in
            // 'CREATE INDEX on table(values(collection));' is optional). So we correct the target type
            // when the target column is a collection & the target type is SIMPLE.
            ColumnMetadata columnDef = table.getExistingColumn(column);
            Type actualType = (type == Type.SIMPLE && columnDef.type.isCollection()) ? Type.VALUES : type;

            if (path.isEmpty())
                return new IndexTarget(columnDef.name, actualType);

            // Stage N1 of nested-data support: field paths are only supported directly on UDT columns.
            // Paths on collection targets (values()/keys()/entries(), or the implicit VALUES correction
            // above) are part of stage N2 and rejected here (rather than in the grammar) for better errors.
            if (actualType != Type.SIMPLE)
                throw invalidRequest("Cannot create index on %s(%s) with a field path: field paths through " +
                                     "collections are not supported (only UDT columns support field paths)",
                                     actualType, columnDef.name.toCQLString());

            // resolve the path against the column type to fail fast on unknown fields / non-UDT segments
            resolvePathType(columnDef.type, path, columnDef.name);

            return new IndexTarget(columnDef.name, actualType, path);
        }
    }

    public enum Type
    {
        VALUES, KEYS, KEYS_AND_VALUES, FULL, SIMPLE;

        public String toString()
        {
            switch (this)
            {
                case KEYS: return "keys";
                case KEYS_AND_VALUES: return "entries";
                case FULL: return "full";
                case VALUES: return "values";
                case SIMPLE: return "";
                default: return "";
            }
        }

        public static Type fromString(String s)
        {
            if ("".equals(s))
                return SIMPLE;
            else if ("values".equals(s))
                return VALUES;
            else if ("keys".equals(s))
                return KEYS;
            else if ("entries".equals(s))
                return KEYS_AND_VALUES;
            else if ("full".equals(s))
                return FULL;

            throw new AssertionError("Unrecognized index target type " + s);
        }
    }

    @Override
    public String toString()
    {
        return asCqlString();
    }
}
