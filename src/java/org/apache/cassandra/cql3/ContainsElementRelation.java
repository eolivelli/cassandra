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
package org.apache.cassandra.cql3;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A relation restricting the elements of a collection of (frozen) UDT elements with same-element semantics:
 * {@code column CONTAINS ELEMENT (field OP value [AND field OP value]*)}, e.g.
 * {@code people CONTAINS ELEMENT (city = 'Paris' AND age >= 30)}. A row matches iff at least ONE element of the
 * collection satisfies ALL the sub-predicates of the group (the OpenSearch {@code nested} query analog).
 * <p>
 * Part of the SAI nested-data work (opensearch-catchup W2-T7, stage N3a). For map columns the addressed elements
 * are the map values; map keys are not addressable. Multiple {@code CONTAINS ELEMENT} groups on the same column
 * are independent conjuncts (each group may be satisfied by a different element).
 */
public final class ContainsElementRelation extends Relation
{
    /** A single 'field OP value' predicate of the group, as parsed; fields are relative to the element UDT. */
    public static final class RawSubPredicate
    {
        public final List<FieldIdentifier> path;
        public final Operator operator;
        public final Term.Raw value;

        public RawSubPredicate(List<FieldIdentifier> path, Operator operator, Term.Raw value)
        {
            this.path = path;
            this.operator = operator;
            this.value = value;
        }

        String pathAsString()
        {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < path.size(); i++)
            {
                if (i > 0)
                    sb.append('.');
                sb.append(ColumnIdentifier.maybeQuote(path.get(i).toString()));
            }
            return sb.toString();
        }

        @Override
        public String toString()
        {
            return String.format("%s %s %s", pathAsString(), operator, value);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof RawSubPredicate))
                return false;
            RawSubPredicate that = (RawSubPredicate) o;
            return Objects.equals(path, that.path) && operator == that.operator && Objects.equals(value, that.value);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(path, operator, value);
        }
    }

    private final ColumnIdentifier entity;
    private final List<RawSubPredicate> predicates;

    public ContainsElementRelation(ColumnIdentifier entity, List<RawSubPredicate> predicates)
    {
        this.entity = entity;
        this.predicates = predicates;
        // The whole group is a (per-element) containment check; routes toRestriction to newContainsRestriction.
        this.relationType = Operator.CONTAINS;
    }

    public ColumnIdentifier getEntity()
    {
        return entity;
    }

    @Override
    public Term.Raw getValue()
    {
        return null;
    }

    @Override
    public List<? extends Term.Raw> getInValues()
    {
        return null;
    }

    /**
     * @return the unwrapped type of the elements addressed by the group: the element type for lists and sets, and
     * the value type for maps (map keys are not addressable in CONTAINS ELEMENT groups). The column must be a
     * collection of frozen UDT elements.
     */
    public static AbstractType<?> validateAndGetElementType(ColumnMetadata columnDef)
    {
        AbstractType<?> type = columnDef.type.unwrap();
        checkTrue(type.isCollection(),
                  "Cannot use CONTAINS ELEMENT on non-collection column %s", columnDef.name);

        CollectionType<?> collectionType = (CollectionType<?>) type;
        AbstractType<?> elementType;
        switch (collectionType.kind)
        {
            case LIST:
                elementType = ((ListType<?>) collectionType).getElementsType().unwrap();
                break;
            case SET:
                elementType = ((SetType<?>) collectionType).getElementsType().unwrap();
                break;
            case MAP:
                // map keys are not addressable by CONTAINS ELEMENT; the group applies to the map values
                elementType = ((MapType<?, ?>) collectionType).getValuesType().unwrap();
                break;
            default:
                throw new AssertionError("Unknown collection kind: " + collectionType.kind);
        }

        if (!(elementType instanceof UserType))
            throw invalidRequest("Cannot use CONTAINS ELEMENT on column %s: the %s of %s must be a user type " +
                                 "to be restricted by nested element predicates",
                                 columnDef.name,
                                 collectionType.kind == CollectionType.Kind.MAP ? "values" : "elements",
                                 columnDef.type.asCQL3Type());
        return elementType;
    }

    @Override
    protected Restriction newContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        assert !isKey;
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        AbstractType<?> elementType = validateAndGetElementType(columnDef);

        List<SingleColumnRestriction.NestedElementRestriction.SubPredicate> prepared = new ArrayList<>(predicates.size());
        for (RawSubPredicate predicate : predicates)
        {
            if (predicate.operator != Operator.EQ && !predicate.operator.isSlice())
                throw invalidRequest("Unsupported operator %s in CONTAINS ELEMENT predicate on %s.%s: " +
                                     "only =, <, <=, > and >= are supported",
                                     predicate.operator, columnDef.name, predicate.pathAsString());

            // Resolve the field path against the element UDT: fails fast with a clear error on unknown fields
            // and non-UDT intermediate segments, exactly like DDL path targets.
            int[] positions = IndexTarget.resolvePathPositions(elementType, predicate.path, columnDef.name);
            AbstractType<?> terminalType = IndexTarget.resolvePathType(elementType, predicate.path, columnDef.name);

            if (predicate.operator.isSlice() && terminalType.referencesDuration())
                throw invalidRequest("Slice restrictions are not supported on duration fields");

            Term term = toTerm(Collections.singletonList(receiver(columnDef, predicate, terminalType)),
                               predicate.value, table.keyspace, boundNames);

            prepared.add(new SingleColumnRestriction.NestedElementRestriction.SubPredicate(predicate.path,
                                                                                           positions,
                                                                                           predicate.operator,
                                                                                           term,
                                                                                           terminalType));
        }

        return new SingleColumnRestriction.NestedElementRestriction(columnDef, prepared);
    }

    /**
     * Builds the receiver for a sub-predicate: a specification named after the element path and typed with the
     * terminal field type, so terms prepare and bind against the field type.
     */
    private ColumnSpecification receiver(ColumnMetadata columnDef, RawSubPredicate predicate, AbstractType<?> terminalType)
    {
        String name = String.format("element(%s).%s", columnDef.name.toCQLString(), predicate.pathAsString());
        return new ColumnSpecification(columnDef.ksName, columnDef.cfName, new ColumnIdentifier(name, true), terminalType);
    }

    @Override
    protected Term toTerm(List<? extends ColumnSpecification> receivers,
                          Term.Raw raw,
                          String keyspace,
                          VariableSpecifications boundNames) throws InvalidRequestException
    {
        assert receivers.size() == 1;

        Term term = raw.prepare(keyspace, receivers.get(0));
        term.collectMarkerSpecification(boundNames);
        return term;
    }

    @Override
    public Relation renameIdentifier(ColumnIdentifier from, ColumnIdentifier to)
    {
        return entity.equals(from) ? new ContainsElementRelation(to, predicates) : this;
    }

    @Override
    public String toCQLString()
    {
        StringBuilder sb = new StringBuilder(entity.toCQLString()).append(" CONTAINS ELEMENT (");
        for (int i = 0; i < predicates.size(); i++)
        {
            if (i > 0)
                sb.append(" AND ");
            sb.append(predicates.get(i));
        }
        return sb.append(')').toString();
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(entity, predicates);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (!(o instanceof ContainsElementRelation))
            return false;
        ContainsElementRelation that = (ContainsElementRelation) o;
        return Objects.equals(entity, that.entity) && Objects.equals(predicates, that.predicates);
    }

    private Restriction unsupported()
    {
        throw invalidRequest("Unsupported restriction kind for CONTAINS ELEMENT relation: %s", this);
    }

    @Override
    protected Restriction newEQRestriction(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints)
    {
        return unsupported();
    }

    @Override
    protected Restriction newNEQRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return unsupported();
    }

    @Override
    protected Restriction newINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return unsupported();
    }

    @Override
    protected Restriction newNotINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return unsupported();
    }

    @Override
    protected Restriction newSliceRestriction(TableMetadata table, VariableSpecifications boundNames, Bound bound, boolean inclusive)
    {
        return unsupported();
    }

    @Override
    protected Restriction newNotContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        return unsupported();
    }

    @Override
    protected Restriction newIsNotRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return unsupported();
    }

    @Override
    protected Restriction newLikeRestriction(TableMetadata table, VariableSpecifications boundNames, Operator operator)
    {
        return unsupported();
    }

    @Override
    protected Restriction newAnnRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return unsupported();
    }

    @Override
    protected Restriction newBm25Restriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return unsupported();
    }

    @Override
    protected Restriction newAnalyzerMatchesRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        return unsupported();
    }
}
