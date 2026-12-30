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

package org.apache.cassandra.index.json.engine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import com.google.common.base.Preconditions;

/**
 * The order of the entries of a sorted search: by the values of one or more fields of type {@link FieldType#SORT_KEY},
 * each compared as unsigned bytes, ascending or descending, then by token and by key bytes, both always ascending. No
 * two documents have the same place.
 */
public final class SortOrder implements Comparator<SortPosition>
{
    public static final class Field
    {
        private final FieldDescription field;
        private final boolean descending;

        private Field(FieldDescription field, boolean descending)
        {
            Preconditions.checkArgument(field.type() == FieldType.SORT_KEY, "Field %s cannot sort", field);
            this.field = field;
            this.descending = descending;
        }

        public static Field ascending(FieldDescription field)
        {
            return new Field(field, false);
        }

        public static Field descending(FieldDescription field)
        {
            return new Field(field, true);
        }

        public FieldDescription field()
        {
            return field;
        }

        public boolean isDescending()
        {
            return descending;
        }

        @Override
        public String toString()
        {
            return field + (descending ? " descending" : " ascending");
        }
    }

    private static final SortOrder BY_SCORE = new SortOrder(List.of());

    private final List<Field> fields;

    private SortOrder(List<Field> fields)
    {
        this.fields = Collections.unmodifiableList(new ArrayList<>(fields));
    }

    public static SortOrder of(List<Field> fields)
    {
        Preconditions.checkArgument(!fields.isEmpty(), "A sort needs a field");
        return new SortOrder(fields);
    }

    /**
     * @return the order of the positions with a {@link SortPosition#ofScore score}, the highest first
     */
    public static SortOrder byScore()
    {
        return BY_SCORE;
    }

    public boolean isByScore()
    {
        return fields.isEmpty();
    }

    /**
     * @return the first compared first; none for the order by score, which no field has
     */
    public List<Field> fields()
    {
        return fields;
    }

    /**
     * @throws IllegalArgumentException when the position is one of another order
     */
    void check(SortPosition position)
    {
        int expected = isByScore() ? 1 : fields.size();
        Preconditions.checkArgument(position.sortKeys().size() == expected,
                                    "A position with %s sort keys in an order by %s",
                                    position.sortKeys().size(), expected);
    }

    @Override
    public int compare(SortPosition one, SortPosition other)
    {
        if (isByScore())
        {
            int order = other.sortKeys().get(0).compareTo(one.sortKeys().get(0));
            if (order != 0)
                return order;
        }
        for (int i = 0; i < fields.size(); i++)
        {
            int order = one.sortKeys().get(i).compareTo(other.sortKeys().get(i));
            if (order != 0)
                return fields.get(i).isDescending() ? -order : order;
        }
        int order = Long.compare(one.token(), other.token());
        return order != 0 ? order : one.key().compareTo(other.key());
    }

    @Override
    public String toString()
    {
        return isByScore() ? "score" : fields.toString();
    }
}
