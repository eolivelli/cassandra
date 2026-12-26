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

package org.apache.cassandra.index.json.query;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * The conditions on {@code _id} of an expression, with their literals converted to the type of the partition key.
 * <p>
 * Immutable, and safe to share as long as the position of the keys is not changed: a caller that reads one uses a
 * duplicate.
 */
public final class IdConditions
{
    // by identity: conditions are not compared, and must be the instances of this expression
    private final Map<Filter.Condition, Set<ByteBuffer>> keys = new IdentityHashMap<>();
    private final Map<Filter.Condition, IdValue> bounds = new IdentityHashMap<>();
    private final Map<Filter.Condition, List<Number>> excludedNumbers = new IdentityHashMap<>();
    private final QueryExpression expression;
    @Nullable
    private final IdType type;
    @Nullable
    private final Set<ByteBuffer> restriction;

    /**
     * Converts every literal, also those of a part of the filter that does not change the result.
     *
     * @param type of {@code _id}, with the length limit of the numbers of the expression, or {@code null} if the
     * partition key has several columns: {@code _id} is not accepted
     */
    public IdConditions(QueryExpression expression, @Nullable IdType type) throws InvalidExpressionException
    {
        if (type != null && type.maxNumberLength() != expression.maxNumberLength())
            throw new IllegalArgumentException("The type of _id and the expression have different number lengths");
        this.expression = expression;
        this.type = type;
        if (type == null && expression.usesId())
            throw severalColumns(expression.idPath());
        List<Filter.Condition> conditions = expression.idConditions();
        for (int i = 0; i < conditions.size(); i++)
        {
            Filter.Condition condition = conditions.get(i);
            ValuePath path = expression.idConditionPath(i);
            if (condition.operator().isRange())
                bounds.put(condition, type.bound(condition.literals().get(0), path));
            else
                keys.put(condition, convert(condition, type, path));
            if (condition.operator() == Operator.NE || condition.operator() == Operator.NOT_IN)
                excludedNumbers.put(condition, List.copyOf(type.numbers(keys.get(condition))));
        }
        restriction = restriction(expression.filter());
    }

    static InvalidExpressionException severalColumns(ValuePath path)
    {
        return InvalidExpressionException.at(path, "_id is not accepted on a table whose partition key has several " +
                                                   "columns");
    }

    private static Set<ByteBuffer> convert(Filter.Condition condition, IdType type, ValuePath path)
    throws InvalidExpressionException
    {
        boolean isList = condition.operator() == Operator.IN || condition.operator() == Operator.NOT_IN;
        List<JsonValue> literals = condition.literals();
        Set<ByteBuffer> keys = new LinkedHashSet<>();
        for (int i = 0; i < literals.size(); i++)
        {
            ByteBuffer key = type.key(literals.get(i), isList ? path.element(i) : path);
            if (key.hasRemaining())
                keys.add(key);
        }
        return Collections.unmodifiableSet(keys);
    }

    public QueryExpression expression()
    {
        return expression;
    }

    /**
     * @return the type with which the literals were converted, or {@code null} if the partition key has several columns
     */
    @Nullable
    public IdType type()
    {
        return type;
    }

    /**
     * @param condition one of {@link QueryExpression#idConditions}, with an equality or a list, negated or not
     * @return the serialized keys that the literals give, each once, in the order in which they are written. Empty when
     * no key can be equal to a literal
     */
    public Set<ByteBuffer> keys(Filter.Condition condition)
    {
        return known(keys.get(condition));
    }

    /**
     * @param condition one of {@link QueryExpression#idConditions}, with a negated equality or list
     * @return canonical numbers: the condition refuses every key that is equal to one, beside those of {@link #keys}
     */
    public List<Number> excludedNumbers(Filter.Condition condition)
    {
        return known(excludedNumbers.get(condition));
    }

    /**
     * @param condition one of {@link QueryExpression#idConditions}, with a range
     */
    public IdValue bound(Filter.Condition condition)
    {
        return known(bounds.get(condition));
    }

    private static <T> T known(@Nullable T converted)
    {
        if (converted == null)
            throw new IllegalArgumentException("Not a condition on _id of this expression, or not of this kind");
        return converted;
    }

    /**
     * @return the serialized keys of the only rows that the filter can accept, each once, or {@code null} when it does
     * not name them: only equalities and {@code $in} that every row must satisfy do. The rest of the filter still
     * applies to these rows. Empty when no row can match: the filter matches nothing, or the keys contradict each other
     */
    @Nullable
    public Set<ByteBuffer> restriction()
    {
        return restriction;
    }

    @Nullable
    private Set<ByteBuffer> restriction(Filter filter)
    {
        if (filter.kind() == Filter.Kind.NOTHING)
            return Collections.emptySet();
        List<Set<ByteBuffer>> all = new ArrayList<>();
        collectRestrictions(filter, all);
        if (all.isEmpty())
            return null;
        Set<ByteBuffer> intersection = new LinkedHashSet<>(all.get(0));
        for (int i = 1; i < all.size(); i++)
            intersection.retainAll(all.get(i));
        return Collections.unmodifiableSet(intersection);
    }

    private void collectRestrictions(Filter filter, List<Set<ByteBuffer>> all)
    {
        if (filter.kind() == Filter.Kind.AND)
        {
            for (Filter member : ((Filter.Group) filter).members())
                collectRestrictions(member, all);
        }
        else if (filter.kind() == Filter.Kind.CONDITION)
        {
            Filter.Condition condition = (Filter.Condition) filter;
            // nothing for a condition on another path
            Set<ByteBuffer> accepted = keys.get(condition);
            if (accepted != null && (condition.operator() == Operator.EQ || condition.operator() == Operator.IN))
                all.add(accepted);
        }
    }
}
