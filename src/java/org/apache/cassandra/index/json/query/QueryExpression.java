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

import java.util.Collections;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * What a query asks of the index.
 */
public final class QueryExpression
{
    private final Filter filter;
    private final boolean waitsForRefresh;
    @Nullable
    private final ValuePath idPath;
    private final List<Filter.Condition> idConditions;
    private final List<ValuePath> idConditionPaths;
    private final int maxNumberLength;
    private final IndexedPaths indexedPaths;
    private final Set<String> textIndexes;
    @Nullable
    private final Sort sort;
    @Nullable
    private final Long maxCount;

    /**
     * @param idPath the first place in the expression where {@code _id} is, or {@code null}
     * @param idConditions kept, and must not change
     * @param idConditionPaths the place of the operand of each of them; kept, and must not change
     * @param maxNumberLength the characters above which a number is unrepresentable, with which it was parsed
     * @param indexedPaths those with which it was parsed
     * @param textIndexes the nonces of the path indexes that analyze the text of a condition, also of one that is not
     * in the filter, or that of the sort
     * @param sort {@code null} when the rows are not sorted
     * @param maxCount {@code null} when a count has no maximum
     */
    QueryExpression(Filter filter,
                    boolean waitsForRefresh,
                    @Nullable ValuePath idPath,
                    List<Filter.Condition> idConditions,
                    List<ValuePath> idConditionPaths,
                    int maxNumberLength,
                    IndexedPaths indexedPaths,
                    Set<String> textIndexes,
                    @Nullable Sort sort,
                    @Nullable Long maxCount)
    {
        this.filter = filter;
        this.waitsForRefresh = waitsForRefresh;
        this.idPath = idPath;
        this.idConditions = Collections.unmodifiableList(idConditions);
        this.idConditionPaths = idConditionPaths;
        this.maxNumberLength = maxNumberLength;
        this.indexedPaths = indexedPaths;
        this.textIndexes = Collections.unmodifiableSet(textIndexes);
        this.sort = sort;
        this.maxCount = maxCount;
    }

    public Filter filter()
    {
        return filter;
    }

    /**
     * @return whether a range read waits until the writes before it are visible
     */
    public boolean waitsForRefresh()
    {
        return waitsForRefresh;
    }

    /**
     * @return whether the filter has an operator on {@code _id} as it is written, also one that is not in
     * {@link #filter} because it does not change the result, or the sort is by {@code _id}
     */
    public boolean usesId()
    {
        return idPath != null;
    }

    /**
     * @return the conditions on {@code _id} that have literals, in the order in which they are written, each with the
     * operator that it has once {@code $not} is pushed down. Those of {@link #filter} are among them, the same
     * instances; the others are in a part that does not change the result, and their literals must be valid too
     */
    public List<Filter.Condition> idConditions()
    {
        return idConditions;
    }

    /**
     * @return the characters above which a number is unrepresentable, in the expression and in the documents it is
     * compared with
     */
    public int maxNumberLength()
    {
        return maxNumberLength;
    }

    /**
     * @return the paths that the index has; the documents are compared without the values of the others
     */
    public IndexedPaths indexedPaths()
    {
        return indexedPaths;
    }

    /**
     * @return the nonces of the path indexes that analyze the text of a condition as it is written, also of one that
     * does not change the result
     */
    public Set<String> textIndexes()
    {
        return textIndexes;
    }

    /**
     * @return the rows beyond which a count need not go on, at least 1, or {@code null} to count all
     */
    @Nullable
    public Long maxCount()
    {
        return maxCount;
    }

    /**
     * @return the sort as it is written, or {@code null}
     * @see QuerySort#of
     */
    @Nullable
    Sort sort()
    {
        return sort;
    }

    @Nullable
    ValuePath idPath()
    {
        return idPath;
    }

    /**
     * @param position in {@link #idConditions}
     * @return the place in the expression of the literal, or of the list of them
     */
    ValuePath idConditionPath(int position)
    {
        return idConditionPaths.get(position);
    }
}
