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
package org.apache.cassandra.cql3.restrictions;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.MarkerOrTerms;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.Terms;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.cql3.statements.RequestValidations;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.MultiClusteringBuilder;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.PhraseQueries;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.ListSerializer;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkBindValueSet;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

public abstract class SingleColumnRestriction implements SingleRestriction
{
    /**
     * The definition of the column to which apply the restriction.
     */
    protected final ColumnMetadata columnDef;

    public SingleColumnRestriction(ColumnMetadata columnDef)
    {
        this.columnDef = columnDef;
    }

    @Override
    public List<ColumnMetadata> getColumnDefs()
    {
        return Collections.singletonList(columnDef);
    }

    @Override
    public ColumnMetadata getFirstColumn()
    {
        return columnDef;
    }

    @Override
    public ColumnMetadata getLastColumn()
    {
        return columnDef;
    }

    @Override
    public boolean hasSupportingIndex(IndexRegistry indexRegistry, IndexHints indexHints)
    {
        return findSupportingIndex(indexRegistry, indexHints) != null;
    }

    @Nullable
    public Index findSupportingIndex(IndexRegistry indexRegistry, IndexHints indexHints)
    {
        return indexHints.getBestIndexFor(indexRegistry.listIndexes(), this::isSupportedBy, isContains()).orElse(null);
    }

    @Override
    public boolean needsFiltering(Index.Group indexGroup, IndexHints indexHints)
    {
        for (Index index : indexGroup.getIndexes())
        {
            if (indexHints.excludes(index))
                continue;

            if (isSupportedBy(index))
                return false;
        }

        return true;
    }

    @Override
    public final SingleRestriction mergeWith(SingleRestriction otherRestriction)
    {
        // We want to allow query like: b > ? AND (b,c) < (?, ?)
        if (otherRestriction.isMultiColumn() && canBeConvertedToMultiColumnRestriction())
        {
            return toMultiColumnRestriction().mergeWith(otherRestriction);
        }

        return doMergeWith(otherRestriction);
    }

    protected abstract SingleRestriction doMergeWith(SingleRestriction otherRestriction);

    /**
     * Converts this <code>SingleColumnRestriction</code> into a {@link MultiColumnRestriction}
     *
     * @return the <code>MultiColumnRestriction</code> corresponding to this
     */
    abstract MultiColumnRestriction toMultiColumnRestriction();

    /**
     * Checks if this <code>Restriction</code> can be converted into a {@link MultiColumnRestriction}
     *
     * @return <code>true</code> if this <code>Restriction</code> can be converted into a
     * {@link MultiColumnRestriction}, <code>false</code> otherwise.
     */
    boolean canBeConvertedToMultiColumnRestriction()
    {
        return true;
    }

    /**
     * Check if this type of restriction is supported by the specified index.
     *
     * @param index the secondary index
     * @return <code>true</code> this type of restriction is supported by the specified index,
     * <code>false</code> otherwise.
     */
    protected abstract boolean isSupportedBy(Index index);

    public static final class EQRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR = "%s cannot be restricted by more than one relation if it includes an Equal";

        private final Term term;

        public EQRestriction(ColumnMetadata columnDef, Term term)
        {
            super(columnDef);
            this.term = term;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            term.addFunctionsTo(functions);
        }

        @Override
        public boolean isEQ()
        {
            return true;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            return new MultiColumnRestriction.EQRestriction(Collections.singletonList(columnDef), term);
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            filter.add(columnDef, Operator.EQ, term.bindAndGet(options));
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            List<MultiClusteringBuilder.ClusteringElements> element = Collections.singletonList(MultiClusteringBuilder.ClusteringElements.point(term.bindAndGet(options)));
            builder.extend(element, getColumnDefs());
            checkFalse(builder.containsNull(), "Invalid null value in condition for column %s", columnDef.name);
            checkFalse(builder.containsUnset(), "Invalid unset value for column %s", columnDef.name);
            return builder;
        }

        @Override
        public String toString()
        {
            return String.format("EQ(%s)", term);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.EQ);
        }
    }

    public static class INRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR = "%s cannot be restricted by more than one relation if it includes a IN";
        protected final MarkerOrTerms terms;

        public INRestriction(ColumnMetadata columnDef, MarkerOrTerms terms)
        {
            super(columnDef);
            this.terms = terms;
        }

        @Override
        public final boolean isIN()
        {
            return true;
        }

        @Override
        public final SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException("Cannot convert to multicolumn restriction");
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            List<ByteBuffer> values = this.terms.bindAndGet(options, columnDef.name);
            List<MultiClusteringBuilder.ClusteringElements> elements = new ArrayList<>(values.size());
            for (ByteBuffer value: values)
                elements.add(MultiClusteringBuilder.ClusteringElements.point(value));
            builder.extend(elements, getColumnDefs());
            checkFalse(builder.containsNull(), "Invalid null value in condition for column %s", columnDef.name);
            checkFalse(builder.containsUnset(), "Invalid unset value for column %s", columnDef.name);
            return builder;
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            List<ByteBuffer> values = this.terms.bindAndGet(options, columnDef.name);
            for (ByteBuffer v : values)
            {
                checkNotNull(v, "Invalid null value for column %s", columnDef.name);
                checkBindValueSet(v, "Invalid unset value for column %s", columnDef.name);
            }
            ByteBuffer buffer = ListSerializer.pack(values, values.size());
            filter.add(columnDef, Operator.IN, buffer);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            terms.addFunctionsTo(functions);
        }

        @Override
        public final boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.IN);
        }

        @Override
        public String toString()
        {
            return String.format("IN(%s)", terms);
        }
    }

    public static class SliceRestriction extends SingleColumnRestriction
    {
        private final TermSlice slice;
        private final List<MarkerOrTerms> skippedValues; // values passed in NOT IN

        private SliceRestriction(ColumnMetadata columnDef, TermSlice slice, List<MarkerOrTerms> skippedValues)
        {
            super(columnDef);
            assert slice != null;
            assert skippedValues != null;
            this.slice = slice;
            this.skippedValues = skippedValues;
        }

        public static SliceRestriction fromBound(ColumnMetadata columnDef, Bound bound, boolean inclusive, Term term)
        {
            TermSlice slice = TermSlice.newInstance(bound, inclusive, term);
            return new SliceRestriction(columnDef, slice, Collections.emptyList());
        }

        public static SliceRestriction fromSkippedValues(ColumnMetadata columnDef, MarkerOrTerms skippedValues)
        {
            return new SliceRestriction(columnDef, TermSlice.UNBOUNDED, Collections.singletonList(skippedValues));
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            slice.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            return new MultiColumnRestriction.SliceRestriction(Collections.singletonList(columnDef), slice, skippedValues);
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasBound(Bound b)
        {
            return slice.hasBound(b);
        }

        @Override
        public MultiClusteringBuilder appendBoundTo(MultiClusteringBuilder builder, Bound bound, QueryOptions options)
        {
            Bound b = bound.reverseIfNeeded(getFirstColumn());

            List<MultiClusteringBuilder.ClusteringElements> toAdd = new ArrayList<>(skippedValues.size() + 1);
            if (hasBound(b))
            {
                ByteBuffer value = slice.bound(b).bindAndGet(options);
                checkBindValueSet(value, "Invalid unset value for column %s", columnDef.name);
                toAdd.add(MultiClusteringBuilder.ClusteringElements.bound(value, bound, slice.isInclusive(b)));
            }
            else
            {
                toAdd.add(bound.isStart() ? MultiClusteringBuilder.ClusteringElements.BOTTOM : MultiClusteringBuilder.ClusteringElements.TOP);
            }

            for (MarkerOrTerms markerOrTerms : skippedValues)
            {
                for (ByteBuffer value: markerOrTerms.bindAndGet(options, columnDef.name))
                {
                    checkBindValueSet(value, "Invalid unset value for column %s", columnDef.name);
                    toAdd.add(MultiClusteringBuilder.ClusteringElements.bound(value, bound, false));
                }
            }
            return builder.extend(toAdd, getColumnDefs());
        }

        @Override
        public boolean isInclusive(Bound b)
        {
            return slice.isInclusive(b);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            checkTrue(otherRestriction.isSlice(),
                      "Column \"%s\" cannot be restricted by both an equality and an inequality relation",
                      columnDef.name);

            SingleColumnRestriction.SliceRestriction otherSlice = (SingleColumnRestriction.SliceRestriction) otherRestriction;

            checkFalse(hasBound(Bound.START) && otherSlice.hasBound(Bound.START),
                       "More than one restriction was found for the start bound on %s", columnDef.name);

            checkFalse(hasBound(Bound.END) && otherSlice.hasBound(Bound.END),
                       "More than one restriction was found for the end bound on %s", columnDef.name);

            List<MarkerOrTerms> newSkippedValues = new ArrayList<>(skippedValues.size() + otherSlice.skippedValues.size());
            newSkippedValues.addAll(skippedValues);
            newSkippedValues.addAll(otherSlice.skippedValues);
            return new SliceRestriction(columnDef,  slice.merge(otherSlice.slice), newSkippedValues);
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (Bound b : Bound.values())
                if (hasBound(b))
                    filter.add(columnDef, slice.getIndexOperator(b), slice.bound(b).bindAndGet(options));

            for (MarkerOrTerms markerOrTerms : skippedValues)
            {
                for (ByteBuffer value : markerOrTerms.bindAndGet(options, columnDef.name))
                   filter.add(columnDef, Operator.NEQ, value);
            }
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            boolean supportsSlice = slice.isSupportedBy(columnDef, index);
            boolean supportsNeq = index.supportsExpression(columnDef, Operator.NEQ);
            return  supportsSlice || !skippedValues.isEmpty() && supportsNeq;
        }

        @Override
        public String toString()
        {
            return String.format("SLICE{%s, NOT IN %s}", slice, skippedValues);
        }

    }

    /**
     * One or more slice restrictions on a column's map entries.
     * For a map column of type map&lt;text,int&gt; with name m, here are some examples of valid restrictions:
     * One restriction:                m['a'] > 1
     * Restrictions on different keys: m['a'] > 1 AND m['b'] < 2
     * Restrictions on same key:       m['a'] > 0 AND m['a'] < 2
     */
    public static class MapSliceRestriction extends SingleColumnRestriction
    {
        // Left is the map's key and right is the slice on the map's value.
        private final List<Pair<Term, TermSlice>> slices;

        public MapSliceRestriction(ColumnMetadata columnDef, Bound bound, boolean inclusive, Term key, Term value)
        {
            super(columnDef);
            slices = new ArrayList<>();
            slices.add(Pair.create(key, TermSlice.newInstance(bound, inclusive, value)));
        }

        private MapSliceRestriction(ColumnMetadata columnDef, List<Pair<Term, TermSlice>> slices)
        {
            super(columnDef);
            this.slices = slices;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            slices.forEach(slice -> {
                slice.left.addFunctionsTo(functions);
                slice.right.addFunctionsTo(functions);
            });
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            // MapSliceRestrictions are not supported on clustering columns.
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasBound(Bound b)
        {
            // Because a MapSliceRestriction can have multiple slices, we cannot implement this method.
            throw new UnsupportedOperationException("Bounds not well defined for map slice restrictions");
        }

        @Override
        public boolean isInclusive(Bound b)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            checkTrue(otherRestriction instanceof SingleColumnRestriction.MapSliceRestriction,
                      "Column \"%s\" cannot be restricted by both an inequality relation and \"%s\"",
                      columnDef.name, otherRestriction);

            MapSliceRestriction otherMapSlice = ((SingleColumnRestriction.MapSliceRestriction) otherRestriction);
            // Because the keys are not necessarily bound, we defer on making assertions about boundary violations
            // until we create the row filter.
            ArrayList<Pair<Term, TermSlice>> newSlices = new ArrayList<>(slices);
            newSlices.addAll(otherMapSlice.slices);
            return new MapSliceRestriction(columnDef, newSlices);
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            HashMap<ByteBuffer, TermSlice> map = new HashMap<ByteBuffer, TermSlice>();
            // First, we iterate through to verify that none of the slices create invalid ranges.
            // We can only do this now because this is the point when we can bind the map's key and
            // correctly compare them.
            for (Pair<Term, TermSlice> pair : slices)
            {
                final ByteBuffer key = pair.left.bindAndGet(options);
                final TermSlice otherSlice = pair.right();
                map.compute(key, (k, slice) -> {
                    if (slice == null)
                        return otherSlice;

                    // Validate that the bounds do not conflict
                    checkFalse(slice.hasBound(Bound.START) && otherSlice.hasBound(Bound.START),
                               "More than one restriction was found for the start bound on %s", columnDef.name);
                    checkFalse(slice.hasBound(Bound.END) && otherSlice.hasBound(Bound.END),
                               "More than one restriction was found for the end bound on %s", columnDef.name);
                    return slice.merge(otherSlice);
                });
            }
            // Now we can add the filters.
            for (Map.Entry<ByteBuffer, TermSlice> entry : map.entrySet())
            {
                TermSlice slice = entry.getValue();
                Term start = slice.bound(Bound.START);
                if (start != null)
                    filter.addMapComparison(columnDef,
                                            entry.getKey(),
                                            slice.isInclusive(Bound.START) ? Operator.GTE : Operator.GT,
                                            start.bindAndGet(options));
                Term end = slice.bound(Bound.END);
                if (end != null)
                    filter.addMapComparison(columnDef,
                                            entry.getKey(),
                                            slice.isInclusive(Bound.END) ? Operator.LTE : Operator.LT,
                                            end.bindAndGet(options));
            }
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            for (Pair<Term, TermSlice> slice : slices)
                if (!slice.right().isSupportedBy(columnDef, index))
                    return false;
            return true;
        }

        @Override
        public String toString()
        {
            return String.format("MAP_SLICE %s", slices);
        }
    }

    // This holds CONTAINS, CONTAINS_KEY, NOT CONTAINS, NOT CONTAINS KEY and map[key] = value restrictions because we might want to have any combination of them.
    public static final class ContainsRestriction extends SingleColumnRestriction
    {
        public static final String MULTIPLE_INDEXES_WARNING = "Multiple indexes found for CONTAINS restriction on %s. " +
                                                              "Using not-analyzed index %s. You can use index hints to " +
                                                              "specify which index to use, as in SELECT ... WITH included_indexes={...}.";

        private final List<Term> values = new ArrayList<>(); // for CONTAINS
        private final List<Term> negativeValues = new ArrayList<>(); // for NOT_CONTAINS
        private final List<Term> keys = new ArrayList<>(); // for CONTAINS_KEY
        private final List<Term> negativeKeys = new ArrayList<>(); // for NOT_CONTAINS_KEY
        private final List<Term> entryKeys = new ArrayList<>(); // for map[key] = value
        private final List<Term> entryValues = new ArrayList<>(); // for map[key] = value
        private final List<Term> negativeEntryKeys = new ArrayList<>(); // for map[key] != value
        private final List<Term> negativeEntryValues = new ArrayList<>(); // for map[key] != value

        public ContainsRestriction(ColumnMetadata columnDef, Term t, boolean isKey, boolean isNot)
        {
            super(columnDef);
            if (isNot)
            {
                if (isKey)
                    negativeKeys.add(t);
                else
                    negativeValues.add(t);
            }
            else
            {
                if (isKey)
                    keys.add(t);
                else
                    values.add(t);
            }
        }

        public ContainsRestriction(ColumnMetadata columnDef, Term mapKey, Term mapValue, boolean isNot)
        {
            super(columnDef);
            if (isNot)
            {
                negativeEntryKeys.add(mapKey);
                negativeEntryValues.add(mapValue);
            }
            else
            {
                entryKeys.add(mapKey);
                entryValues.add(mapValue);
            }
        }

        private ContainsRestriction(ColumnMetadata columnDef)
        {
            super(columnDef);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        boolean canBeConvertedToMultiColumnRestriction()
        {
            return false;
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isContains()
        {
            return true;
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            // A CONTAINS ELEMENT group on the same column is an independent conjunct (each group may be satisfied
            // by a different element and never merges, see NestedElementRestriction#shouldMerge); everything else
            // keeps the historical merging behaviour.
            return !(other instanceof NestedElementRestriction);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            checkTrue(otherRestriction.isContains(),
                      "Collection column %s can only be restricted by CONTAINS, CONTAINS KEY, or map-entry equality",
                      columnDef.name);

            SingleColumnRestriction.ContainsRestriction newContains = new ContainsRestriction(columnDef);
            copyKeysAndValues(this, newContains);
            copyKeysAndValues((ContainsRestriction) otherRestriction, newContains);

            return newContains;
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (ByteBuffer value : bindAndGet(values, options))
                filter.add(columnDef, Operator.CONTAINS, value);
            for (ByteBuffer key : bindAndGet(keys, options))
                filter.add(columnDef, Operator.CONTAINS_KEY, key);
            for (ByteBuffer value : bindAndGet(negativeValues, options))
                filter.add(columnDef, Operator.NOT_CONTAINS, value);
            for (ByteBuffer key : bindAndGet(negativeKeys, options))
                filter.add(columnDef, Operator.NOT_CONTAINS_KEY, key);

            List<ByteBuffer> eks = bindAndGet(entryKeys, options);
            List<ByteBuffer> evs = bindAndGet(entryValues, options);
            assert eks.size() == evs.size();
            for (int i = 0; i < eks.size(); i++)
                filter.addMapComparison(columnDef, eks.get(i), Operator.EQ, evs.get(i));

            List<ByteBuffer> neks = bindAndGet(negativeEntryKeys, options);
            List<ByteBuffer> nevs = bindAndGet(negativeEntryValues, options);
            assert neks.size() == nevs.size();
            for (int i = 0; i < neks.size(); i++)
                filter.addMapComparison(columnDef, neks.get(i), Operator.NEQ, nevs.get(i));

        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            boolean supported = false;

            if (numberOfValues() > 0)
                supported |= index.supportsExpression(columnDef, Operator.CONTAINS);

            if (numberOfKeys() > 0)
                supported |= index.supportsExpression(columnDef, Operator.CONTAINS_KEY);

            if (numberOfNegativeValues() > 0)
                supported |= index.supportsExpression(columnDef, Operator.NOT_CONTAINS);

            if (numberOfNegativeKeys() > 0)
                supported |= index.supportsExpression(columnDef, Operator.NOT_CONTAINS_KEY);

            if (numberOfEntries() > 0)
                supported |= index.supportsExpression(columnDef, Operator.EQ);

            if (numberOfNegativeEntries() > 0)
                supported |= index.supportsExpression(columnDef, Operator.NEQ);

            return supported;
        }

        public boolean needsFiltering(Index.Group indexGroup)
        {
            // multiple contains might require filtering on some indexes, since that is equivalent to a disjunction (or)
            boolean hasMultipleContains = (numberOfValues() + numberOfKeys() + numberOfEntries()) > 1;

            for (Index index : indexGroup.getIndexes())
            {
                if (isSupportedBy(index) && !(hasMultipleContains && index.filtersMultipleContains()))
                    return false;
            }

            return true;
        }

        public int numberOfValues()
        {
            return values.size();
        }

        public int numberOfNegativeValues()
        {
            return negativeValues.size();
        }

        public int numberOfKeys()
        {
            return keys.size();
        }

        public int numberOfNegativeKeys()
        {
            return negativeKeys.size();
        }

        public int numberOfEntries()
        {
            return entryKeys.size();
        }

        public int numberOfNegativeEntries()
        {
            return negativeEntryKeys.size();
        }

        @Override
        public Index findSupportingIndex(IndexRegistry indexRegistry, IndexHints indexHints)
        {
            Index bestIndex = super.findSupportingIndex(indexRegistry, indexHints);

            // If there is no index, or the best index is explicitly included by the user-provided hints,
            // we don't need to do anything but return the best index.
            if (bestIndex == null || indexHints.includes(bestIndex))
                return bestIndex;

            // If there are multiple supporting indexes, we prefer those without an analyzer (see CNDB-13925).
            // This is done by the call to findSupportingIndex() above, but we also check it here to throw a client warning.
            boolean hasNotAnalyzedIndex = false;
            boolean hasAnalyzedIndex = false;
            for (Index index : indexRegistry.listNotExcludedIndexes(indexHints))
            {
                if (isSupportedBy(index))
                {
                    if (index.isAnalyzed())
                        hasAnalyzedIndex = true;
                    else
                        hasNotAnalyzedIndex = true;
                }
            }

            // We use a client warning key so the warning is emitted just once per query.
            if (hasNotAnalyzedIndex && hasAnalyzedIndex)
            {
                String msg = String.format(MULTIPLE_INDEXES_WARNING, columnDef.name, bestIndex.getIndexMetadata().name);
                ClientWarn.instance.warn(msg, "multiple_indexes_for_contains_on_" + columnDef.name);
            }

            return bestIndex;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            Terms.addFunctions(values, functions);
            Terms.addFunctions(keys, functions);
            Terms.addFunctions(entryKeys, functions);
            Terms.addFunctions(entryValues, functions);

            Terms.addFunctions(negativeValues, functions);
            Terms.addFunctions(negativeKeys, functions);
            Terms.addFunctions(negativeEntryKeys, functions);
            Terms.addFunctions(negativeEntryValues, functions);
        }

        @Override
        public String toString()
        {
            return String.format("CONTAINS(values=%s, keys=%s, entryKeys=%s, entryValues=%s)",
                                 values, keys, entryKeys, entryValues);
        }

        @Override
        public boolean hasBound(Bound b)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MultiClusteringBuilder appendBoundTo(MultiClusteringBuilder builder, Bound bound, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isInclusive(Bound b)
        {
            throw new UnsupportedOperationException();
        }

        /**
         * Binds the query options to the specified terms and returns the resulting values.
         *
         * @param terms the terms
         * @param options the query options
         * @return the value resulting from binding the query options to the specified terms
         */
        private static List<ByteBuffer> bindAndGet(List<Term> terms, QueryOptions options)
        {
            List<ByteBuffer> buffers = new ArrayList<>(terms.size());
            for (Term value : terms)
                buffers.add(value.bindAndGet(options));
            return buffers;
        }

        /**
         * Copies the keys and value from the first <code>Contains</code> to the second one.
         *
         * @param from the <code>Contains</code> to copy from
         * @param to the <code>Contains</code> to copy to
         */
        private static void copyKeysAndValues(ContainsRestriction from, ContainsRestriction to)
        {
            to.values.addAll(from.values);
            to.negativeValues.addAll(from.negativeValues);
            to.keys.addAll(from.keys);
            to.negativeKeys.addAll(from.negativeKeys);
            to.entryKeys.addAll(from.entryKeys);
            to.entryValues.addAll(from.entryValues);
            to.negativeEntryKeys.addAll(from.negativeEntryKeys);
            to.negativeEntryValues.addAll(from.negativeEntryValues);

        }

        public Index findSupportingIndex(IndexRegistry indexRegistry)
        {
            // if there are multiple supporting indexes, we prefer those without an analyzer (see CNDB-13925)
            Index notAnalyzedIndex = null;
            Index analyzedIndex = null;
            for (Index index : indexRegistry.listIndexes())
            {
                if (isSupportedBy(index))
                {
                    if (index.getAnalyzer(null).isPresent())
                        analyzedIndex = index;
                    else
                        notAnalyzedIndex = index;
                }
            }

            if (notAnalyzedIndex != null)
            {
                // We prefer the not analyzed index, but if there was also an analyzed index, we warn the user.
                // We use a client warning key so the warning is emitted just once per query.
                if (analyzedIndex != null)
                {
                    String msg = String.format(MULTIPLE_INDEXES_WARNING, columnDef.name, notAnalyzedIndex.getIndexMetadata().name);
                    ClientWarn.instance.warn(msg, "multiple_indexes_for_contains_on_" + columnDef.name);
                }
                return notAnalyzedIndex;
            }

            return analyzedIndex;
        }
    }


    public static final class IsNotNullRestriction extends SingleColumnRestriction
    {
        public IsNotNullRestriction(ColumnMetadata columnDef)
        {
            super(columnDef);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
        }

        @Override
        public boolean isNotNull()
        {
            return true;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            return new MultiColumnRestriction.NotNullRestriction(Collections.singletonList(columnDef));
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            throw new UnsupportedOperationException("Secondary indexes do not support IS NOT NULL restrictions");
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException("Cannot use IS NOT NULL restriction for slicing");
        }

        @Override
        public String toString()
        {
            return "IS NOT NULL";
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest("%s cannot be restricted by a relation if it includes an IS NOT NULL", columnDef.name);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.IS_NOT);
        }
    }

    public static final class LikeRestriction extends SingleColumnRestriction
    {
        public static final String INDEX_ONLY_SUPPORTS_PREFIX_LIKE_MESSAGE =
        "Index on column %s only supports prefix LIKE restrictions, e.g. LIKE '<term>%%'. Suffix (LIKE '%%<term>'), " +
        "contains (LIKE '%%<term>%%') and generic pattern (LIKE '<term>%%<term>') restrictions are not supported.";

        private static final ByteBuffer LIKE_WILDCARD = ByteBufferUtil.bytes("%");
        private final Operator operator;
        private final Term value;

        public LikeRestriction(ColumnMetadata columnDef, Operator operator, Term value)
        {
            super(columnDef);
            this.operator = operator;
            this.value = value;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
        }

        @Override
        public boolean isLIKE()
        {
            return true;
        }

        @Override
        public boolean canBeConvertedToMultiColumnRestriction()
        {
            return false;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            Pair<Operator, ByteBuffer> operation = makeSpecific(value.bindAndGet(options));

            // there must be a suitable INDEX for LIKE_XXX expressions
            RowFilter.SimpleExpression expression = filter.add(columnDef, operation.left, operation.right);
            Index index =
            indexRegistry.getBestIndexFor(expression, indexHints)
                         .orElseThrow(() -> {
                             // If the column has an index that only supports prefix LIKE restrictions (e.g. SAI),
                             // give a more specific error message for the unsupported LIKE variants.
                             if (operation.left != Operator.LIKE_PREFIX
                                 && indexRegistry.getBestIndexFor(columnDef, Operator.LIKE_PREFIX, indexHints).isPresent())
                                 return invalidRequest(INDEX_ONLY_SUPPORTS_PREFIX_LIKE_MESSAGE, columnDef.name);
                             return invalidRequest("%s is only supported on properly indexed columns", expression);
                         });

            // SAI serves the suffix/contains/matches LIKE variants through a compiled automaton (LIKE_PREFIX
            // keeps its dedicated bounded range scan). Compile (and cache) the automaton eagerly, mirroring
            // PatternFunctionRestriction, so a pattern that is too complex to determinize fails here, at the
            // coordinator, with a clear InvalidRequestException instead of first compiling on the replicas and
            // surfacing as a generic read failure. Gated on the selected index being SAI: a custom index
            // implementation may serve LIKE with its own pattern semantics and must not be subjected to the
            // automaton engine's determinization limit.
            if (index instanceof StorageAttachedIndex && isAutomatonServedLike(operation.left))
                AutomatonQueries.forPatternOperator(operation.left, operation.right, columnDef.name);
        }

        /** The LIKE variants the SAI automaton engine serves (see {@code Expression.Op#valueOf}). */
        private static boolean isAutomatonServedLike(Operator operator)
        {
            return operator == Operator.LIKE_SUFFIX
                   || operator == Operator.LIKE_CONTAINS
                   || operator == Operator.LIKE_MATCHES;
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            // LIKE can be used with clustering columns, but as it doesn't
            // represent an actual clustering value, it can't be used in a
            // clustering filter.
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return operator.toString();
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest("%s cannot be restricted by more than one relation if it includes a %s", columnDef.name, operator);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, operator);
        }

        /**
         * As the specific subtype of LIKE (LIKE_PREFIX, LIKE_SUFFIX, LIKE_CONTAINS, LIKE_MATCHES) can only be
         * determined by examining the value, which in turn can only be known after binding, all LIKE restrictions
         * are initially created with the generic LIKE operator. This function takes the bound value, trims the
         * wildcard '%' chars from it and returns a tuple of the inferred operator subtype and the final value
         * @param value the bound value for the LIKE operation
         * @return  Pair containing the inferred LIKE subtype and the value with wildcards removed
         */
        static Pair<Operator, ByteBuffer> makeSpecific(ByteBuffer value)
        {
            Operator operator;
            int beginIndex = value.position();
            int endIndex = value.limit() - 1;
            if (ByteBufferUtil.endsWith(value, LIKE_WILDCARD))
            {
                if (ByteBufferUtil.startsWith(value, LIKE_WILDCARD))
                {
                    operator = Operator.LIKE_CONTAINS;
                    beginIndex =+ 1;
                }
                else
                {
                    operator = Operator.LIKE_PREFIX;
                }
            }
            else if (ByteBufferUtil.startsWith(value, LIKE_WILDCARD))
            {
                operator = Operator.LIKE_SUFFIX;
                beginIndex += 1;
                endIndex += 1;
            }
            else
            {
                operator = Operator.LIKE_MATCHES;
                endIndex += 1;
            }

            if (endIndex == 0 || beginIndex == endIndex)
                throw invalidRequest("LIKE value can't be empty.");

            ByteBuffer newValue = value.duplicate();
            newValue.position(beginIndex);
            newValue.limit(endIndex);
            return Pair.create(operator, newValue);
        }
    }

    /**
     * For now, index based ordering is represented as a restriction.
     */
    public static final class OrderRestriction extends SingleColumnRestriction
    {
        private final SingleColumnRestriction otherRestriction;
        private final Operator direction;

        public OrderRestriction(ColumnMetadata columnDef, Operator direction)
        {
            this(columnDef, null, direction);
        }

        private OrderRestriction(ColumnMetadata columnDef, SingleColumnRestriction otherRestriction, Operator direction)
        {
            super(columnDef);
            this.otherRestriction = otherRestriction;
            this.direction = direction;

            if (direction != Operator.ORDER_BY_ASC && direction != Operator.ORDER_BY_DESC)
                throw new IllegalArgumentException("Ordering restriction must be ASC or DESC");
        }

        public Operator getDirection()
        {
            return direction;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            if (otherRestriction != null)
                otherRestriction.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            filter.add(columnDef, direction, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            if (otherRestriction != null)
                otherRestriction.addToRowFilter(filter, indexRegistry, options, annOptions, indexHints);
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("ORDER BY %s %s", columnDef.name, direction);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (!(otherRestriction instanceof SingleColumnRestriction))
                throw invalidRequest("%s cannot be restricted by both ORDER BY and %s",
                                     columnDef.name,
                                     otherRestriction.toString());
            var otherSingleColumnRestriction = (SingleColumnRestriction) otherRestriction;
            if (this.otherRestriction == null)
                return new OrderRestriction(columnDef, otherSingleColumnRestriction, direction);
            var mergedOtherRestriction = this.otherRestriction.doMergeWith(otherSingleColumnRestriction);
            return new OrderRestriction(columnDef, (SingleColumnRestriction) mergedOtherRestriction, direction);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, direction)
                   && (otherRestriction == null || otherRestriction.isSupportedBy(index));
        }

        @Override
        public boolean isIndexBasedOrdering()
        {
            return true;
        }
    }

    public static final class AnnRestriction extends SingleColumnRestriction
    {
        private final Term value;
        // This is the only kind of restriction that can be merged into an AnnRestriction because all Ann
        // are on vector columns, and the only other valid restriction on vector columns is BOUNDED_ANN.
        private final BoundedAnnRestriction boundedAnnRestriction;

        public AnnRestriction(ColumnMetadata columnDef, Term value)
        {
            this(columnDef, value, null);
        }

        private AnnRestriction(ColumnMetadata columnDef, Term value, BoundedAnnRestriction boundedAnnRestriction)
        {
            super(columnDef);
            this.value = value;
            this.boundedAnnRestriction = boundedAnnRestriction;
        }

        public ByteBuffer value(QueryOptions options)
        {
            return value.bindAndGet(options);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
            if (boundedAnnRestriction != null)
                boundedAnnRestriction.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            filter.addANNExpression(columnDef, value.bindAndGet(options), annOptions);
            if (boundedAnnRestriction != null)
                boundedAnnRestriction.addToRowFilter(filter, indexRegistry, options, annOptions, indexHints);
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("ANN(%s)", value);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (otherRestriction.isIndexBasedOrdering())
                throw invalidRequest("%s cannot be restricted by multiple ANN restrictions", columnDef.name);

            if (!otherRestriction.isBoundedAnn())
                throw invalidRequest("%s cannot be restricted by both BOUNDED_ANN and %s", columnDef.name, otherRestriction.toString());

            if (boundedAnnRestriction == null)
                return new AnnRestriction(columnDef, value, (BoundedAnnRestriction) otherRestriction);

            var mergedAnnRestriction = boundedAnnRestriction.doMergeWith(otherRestriction);
            return new AnnRestriction(columnDef, value, (BoundedAnnRestriction) mergedAnnRestriction);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.ANN) && (boundedAnnRestriction == null || boundedAnnRestriction.isSupportedBy(index));
        }

        @Override
        public boolean isIndexBasedOrdering()
        {
            return true;
        }

        @Override
        public boolean isBoundedAnn()
        {
            return boundedAnnRestriction != null;
        }
    }

    public static final class Bm25Restriction extends SingleColumnRestriction
    {
        private final Term value;

        public Bm25Restriction(ColumnMetadata columnDef, Term value)
        {
            super(columnDef);
            this.value = value;
        }

        public ByteBuffer value(QueryOptions options)
        {
            return value.bindAndGet(options);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            var index = findSupportingIndex(indexRegistry, indexHints);
            var valueBytes = value.bindAndGet(options);
            var terms = index.getAnalyzer(valueBytes).get().queriedTokens();
            if (terms.isEmpty())
                throw invalidRequest("BM25 query must contain at least one term (perhaps your analyzer is discarding tokens you didn't expect)");
            filter.add(columnDef, Operator.BM25, valueBytes);
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("BM25(%s)", value);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest("%s cannot be restricted by both BM25 and %s", columnDef.name, otherRestriction.toString());
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.BM25);
        }

        @Override
        public boolean isIndexBasedOrdering()
        {
            return true;
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            // we don't want to merge MATCH restrictions with ORDER BY BM25
            // so shouldMerge = false for that scenario, and true for others
            // (because even though we can't meaningfully merge with others, we want doMergeWith to be called to throw)
            //
            // (Note that because ORDER BY is processed before WHERE, we only need this check in the BM25 class)
            return !other.isAnalyzerMatches();
        }
    }

    /**
     * A Bounded ANN Restriction is one that uses a similarity score as the limiting factor for ANN instead of a number
     * of results.
     */
    public static final class BoundedAnnRestriction extends SingleColumnRestriction
    {
        private final Term value;
        private final Term distance;
        private final boolean isInclusive;

        public BoundedAnnRestriction(ColumnMetadata columnDef, Term value, Term distance, boolean isInclusive)
        {
            super(columnDef);
            this.value = value;
            this.distance = distance;
            this.isInclusive = isInclusive;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
            distance.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            // only used by partition and clustering restrictions
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            filter.addGeoDistanceExpression(columnDef, value.bindAndGet(options), isInclusive ? Operator.LTE : Operator.LT, distance.bindAndGet(options));
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("BOUNDED_ANN(%s)", value);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (!otherRestriction.isBoundedAnn())
                throw invalidRequest("%s cannot be restricted by both BOUNDED_ANN and %s", columnDef.name, otherRestriction.toString());
            throw invalidRequest("%s cannot be restricted by multiple BOUNDED_ANN restrictions", columnDef.name, otherRestriction.toString());
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.BOUNDED_ANN);
        }

        @Override
        public boolean isBoundedAnn()
        {
            return true;
        }
    }

    public static final class AnalyzerMatchesRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR = "%s cannot be restricted by other operators if it includes analyzer match (:)";
        public static final String CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR =
        "Cannot restrict column '%s' by analyzer match (:) because it is a clustering column. Equals (=) can be used " +
        "instead of match, but it will produce incomplete results due to clustering column post filtering.";

        private final List<Term> values;

        public AnalyzerMatchesRestriction(ColumnMetadata columnDef, Term value)
        {
            this(columnDef, Collections.singletonList(value));
        }

        public AnalyzerMatchesRestriction(ColumnMetadata columnDef, List<Term> values)
        {
            super(columnDef);
            // If we don't fail here, we would alternatively fail with the call to this::appendTo, which produces
            // an unhelpful error message.
            if (columnDef.isClusteringColumn())
                throw invalidRequest(CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, columnDef.name);
            this.values = values;
        }

        @Override
        public boolean isAnalyzerMatches()
        {
            return true;
        }

        List<Term> getValues()
        {
            return values;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            for (Term value : values)
            {
                value.addFunctionsTo(functions);
            }
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (Term value : values)
            {
                filter.add(columnDef, Operator.ANALYZER_MATCHES, value.bindAndGet(options));
            }
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("ANALYZER_MATCHES(%s)", values);
        }

        /**
         * Merges this restriction with another restriction. Only called for conjuctive restrictions.
         */
        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (!otherRestriction.isAnalyzerMatches())
                throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);

            // MATCH_ANY (': any()') has OR-of-tokens semantics, so folding its value into the AND-of-tokens value
            // list of this restriction would silently change its meaning (opensearch-catchup W3-T5).
            if (otherRestriction instanceof MatchAnyRestriction)
                throw invalidRequest(MatchAnyRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, columnDef.name);

            // PHRASE (': phrase()') has positional adjacency semantics, so it cannot be folded into the
            // AND-of-tokens value list either (opensearch-catchup W3-phrase).
            if (otherRestriction instanceof PhraseRestriction)
                throw invalidRequest(PhraseRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, columnDef.name);

            List<Term> otherValues = otherRestriction instanceof AnalyzerMatchesRestriction
                                   ? ((AnalyzerMatchesRestriction) otherRestriction).getValues()
                                   : List.of(((EQRestriction) otherRestriction).term);
            List<Term> newValues = new ArrayList<>(values.size() + otherValues.size());
            newValues.addAll(values);
            newValues.addAll(otherValues);
            return new AnalyzerMatchesRestriction(columnDef, newValues);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.ANALYZER_MATCHES);
        }
    }

    /**
     * A restriction produced by the {@code col : any('...')} pseudo-function relation
     * ({@link org.apache.cassandra.cql3.AnalyzerFunctionRelation}, opensearch-catchup W3-T5): the OR-of-tokens
     * counterpart of {@link AnalyzerMatchesRestriction}. Each value becomes an independent
     * {@link Operator#MATCH_ANY} row filter expression whose analyzed tokens are unioned by the index.
     */
    public static final class MatchAnyRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR =
        "%s cannot be restricted by both ': any()' and other operators";
        public static final String CANNOT_BE_MERGED_WITH_MATCHES_ERROR =
        "%s cannot be restricted by both analyzer match (: / all()) and ': any()' in the same conjunction; " +
        "combine them with OR, or use separate columns";

        private final List<Term> values;

        public MatchAnyRestriction(ColumnMetadata columnDef, Term value)
        {
            this(columnDef, Collections.singletonList(value));
        }

        public MatchAnyRestriction(ColumnMetadata columnDef, List<Term> values)
        {
            super(columnDef);
            // Same reasoning as AnalyzerMatchesRestriction: fail early with a helpful message.
            if (columnDef.isClusteringColumn())
                throw invalidRequest(AnalyzerMatchesRestriction.CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, columnDef.name);
            this.values = values;
        }

        @Override
        public boolean isAnalyzerMatches()
        {
            // MATCH_ANY belongs to the analyzer-match family: it is only computable through an analyzed index,
            // and BM25 ordering may coexist with it just like with ':'. AND-merging with ':'/all() is rejected
            // explicitly in the doMergeWith implementations.
            return true;
        }

        List<Term> getValues()
        {
            return values;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            for (Term value : values)
                value.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (Term value : values)
                filter.add(columnDef, Operator.MATCH_ANY, value.bindAndGet(options));
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("MATCH_ANY(%s)", values);
        }

        /**
         * Merges this restriction with another restriction. Only called for conjunctive restrictions.
         */
        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            // Two any() restrictions on the same column keep their independent OR-of-tokens semantics: each value
            // stays a separate MATCH_ANY row filter expression and the expressions are intersected (ANDed).
            if (otherRestriction instanceof MatchAnyRestriction)
            {
                List<Term> otherValues = ((MatchAnyRestriction) otherRestriction).getValues();
                List<Term> newValues = new ArrayList<>(values.size() + otherValues.size());
                newValues.addAll(values);
                newValues.addAll(otherValues);
                return new MatchAnyRestriction(columnDef, newValues);
            }

            if (otherRestriction instanceof PhraseRestriction)
                throw invalidRequest(PhraseRestriction.CANNOT_BE_MERGED_WITH_MATCHES_ERROR, columnDef.name);

            if (otherRestriction.isAnalyzerMatches())
                throw invalidRequest(CANNOT_BE_MERGED_WITH_MATCHES_ERROR, columnDef.name);

            throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.MATCH_ANY);
        }
    }

    /**
     * A restriction produced by the {@code col : phrase('...')} pseudo-function relation
     * ({@link org.apache.cassandra.cql3.AnalyzerFunctionRelation}, opensearch-catchup W3-phrase, text-queries
     * Area 2): Lucene {@code match_phrase}-style exact-adjacency matching over an analyzed index that stores
     * token positions ({@code 'index_positions': 'true'}). Each phrase becomes an independent
     * {@link Operator#PHRASE} row filter expression carrying the raw phrase text; analysis happens wherever the
     * phrase is evaluated.
     */
    public static final class PhraseRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR =
        "%s cannot be restricted by both ': phrase()' and other operators";
        public static final String CANNOT_BE_MERGED_WITH_MATCHES_ERROR =
        "%s cannot be restricted by both ': phrase()' and other analyzer matching operators (: / all() / any()) " +
        "in the same conjunction; combine them with OR, or use separate columns";

        private final List<Term> values;

        public PhraseRestriction(ColumnMetadata columnDef, Term value)
        {
            this(columnDef, Collections.singletonList(value));
        }

        public PhraseRestriction(ColumnMetadata columnDef, List<Term> values)
        {
            super(columnDef);
            // Same reasoning as AnalyzerMatchesRestriction: fail early with a helpful message.
            if (columnDef.isClusteringColumn())
                throw invalidRequest(AnalyzerMatchesRestriction.CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, columnDef.name);
            this.values = values;
        }

        @Override
        public boolean isAnalyzerMatches()
        {
            // PHRASE belongs to the analyzer-match family: it is only computable through an analyzed index.
            // AND-merging with the other analyzer-match restrictions is rejected explicitly in the doMergeWith
            // implementations.
            return true;
        }

        List<Term> getValues()
        {
            return values;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            for (Term value : values)
                value.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (Term value : values)
            {
                RowFilter.SimpleExpression expression = filter.add(columnDef, Operator.PHRASE, value.bindAndGet(options));
                // Analyze eagerly (the expression's analyzer memoizes the queried tokens anyway) so that empty
                // and over-long phrases fail here, at the coordinator, with a clear InvalidRequestException.
                Index.Analyzer analyzer = expression.analyzer();
                if (analyzer != null)
                {
                    List<ByteBuffer> tokens = analyzer.queriedTokens();
                    if (tokens == null || tokens.isEmpty())
                        throw invalidRequest(PhraseQueries.EMPTY_PHRASE_ERROR, columnDef.name);
                    if (tokens.size() > PhraseQueries.MAX_PHRASE_TOKENS)
                        throw invalidRequest(PhraseQueries.TOO_MANY_PHRASE_TOKENS_ERROR,
                                             columnDef.name, tokens.size(), PhraseQueries.MAX_PHRASE_TOKENS);
                }
            }
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("PHRASE(%s)", values);
        }

        /**
         * Merges this restriction with another restriction. Only called for conjunctive restrictions. Two phrase
         * restrictions on the same column keep their independent semantics: each phrase stays a separate row
         * filter expression and the expressions are intersected (ANDed).
         */
        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (otherRestriction instanceof PhraseRestriction)
            {
                List<Term> otherValues = ((PhraseRestriction) otherRestriction).getValues();
                List<Term> newValues = new ArrayList<>(values.size() + otherValues.size());
                newValues.addAll(values);
                newValues.addAll(otherValues);
                return new PhraseRestriction(columnDef, newValues);
            }

            if (otherRestriction.isAnalyzerMatches())
                throw invalidRequest(CANNOT_BE_MERGED_WITH_MATCHES_ERROR, columnDef.name);

            throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.PHRASE);
        }
    }

    /**
     * A restriction produced by the pattern-matching pseudo-function relations {@code col : fuzzy(...)},
     * {@code col : regexp(...)} and {@code col : wildcard(...)}
     * ({@link org.apache.cassandra.cql3.AnalyzerFunctionRelation}, opensearch-catchup W3-T8, text-queries Area 3).
     * Each pattern becomes an independent row filter expression with its {@link Operator} ({@link Operator#FUZZY},
     * {@link Operator#REGEXP} or {@link Operator#WILDCARD}), served by automaton intersection with a non-analyzed
     * SAI terms dictionary. The maxEdits argument of {@code fuzzy} is folded into the expression value (see
     * {@link AutomatonQueries#encodeFuzzy}) so it survives {@code RowFilter} serialization.
     */
    public static final class PatternFunctionRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR =
        "%s cannot be restricted by both a pattern matching function (fuzzy/regexp/wildcard) and other operators";

        /** A single {@code (operator, pattern term, maxEdits)} predicate; merged conjunctions carry several. */
        private static final class Pattern
        {
            private final Operator operator;
            private final Term value;
            private final int maxEdits;

            Pattern(Operator operator, Term value, int maxEdits)
            {
                this.operator = operator;
                this.value = value;
                this.maxEdits = maxEdits;
            }
        }

        private final List<Pattern> patterns;

        public PatternFunctionRestriction(ColumnMetadata columnDef, Operator operator, Term value, int maxEdits)
        {
            this(columnDef, Collections.singletonList(new Pattern(operator, value, maxEdits)));
        }

        private PatternFunctionRestriction(ColumnMetadata columnDef, List<Pattern> patterns)
        {
            super(columnDef);
            // Same reasoning as AnalyzerMatchesRestriction: fail early with a helpful message.
            if (columnDef.isClusteringColumn())
                throw invalidRequest(AnalyzerMatchesRestriction.CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, columnDef.name);
            this.patterns = patterns;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            for (Pattern pattern : patterns)
                pattern.value.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (Pattern pattern : patterns)
            {
                ByteBuffer value = pattern.value.bindAndGet(options);
                // Validate the bound value BEFORE touching it (with the same messages as the generic
                // RowFilter.SimpleExpression#validate(), which only runs after filter.add()): encodeFuzzy and
                // forPatternOperator below dereference the buffer, so a null bind would NPE, and encodeFuzzy
                // re-allocates it, so an UNSET bind would lose the sentinel identity checkBindValueSet relies on
                // and silently execute as fuzzy('').
                RequestValidations.checkNotNull(value, "Unsupported null value for column %s", columnDef.name);
                checkBindValueSet(value, "Unsupported unset value for column %s", columnDef.name);
                if (pattern.operator == Operator.FUZZY)
                    value = AutomatonQueries.encodeFuzzy(value, pattern.maxEdits);
                // Compile (and cache) the automaton eagerly so that syntactically invalid or too-complex patterns
                // fail here, at the coordinator, with a clear InvalidRequestException.
                AutomatonQueries.forPatternOperator(pattern.operator, value, columnDef.name);
                filter.add(columnDef, pattern.operator, value);
            }
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            StringBuilder sb = new StringBuilder("PATTERN(");
            for (int i = 0; i < patterns.size(); i++)
            {
                if (i > 0)
                    sb.append(", ");
                sb.append(patterns.get(i).operator.name());
            }
            return sb.append(')').toString();
        }

        /**
         * Merges this restriction with another restriction. Only called for conjunctive restrictions. Two pattern
         * function restrictions on the same column keep their independent semantics: each pattern stays a separate
         * row filter expression and the expressions are intersected (ANDed).
         */
        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (otherRestriction instanceof PatternFunctionRestriction)
            {
                List<Pattern> otherPatterns = ((PatternFunctionRestriction) otherRestriction).patterns;
                List<Pattern> newPatterns = new ArrayList<>(patterns.size() + otherPatterns.size());
                newPatterns.addAll(patterns);
                newPatterns.addAll(otherPatterns);
                return new PatternFunctionRestriction(columnDef, newPatterns);
            }

            throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            for (Pattern pattern : patterns)
            {
                if (!index.supportsExpression(columnDef, pattern.operator))
                    return false;
            }
            return true;
        }
    }

    /**
     * A restriction on a field nested inside a UDT column, of the form
     * {@code column.field[.field]* OPERATOR value}, e.g. {@code address.city = 'Paris'} or
     * {@code address.geo.lat >= 48.0} (opensearch-catchup W2-T3, nested-data stage N1).
     * <p>
     * These restrictions produce {@link RowFilter.FieldPathExpression}s. They are index-supported iff some index
     * (SAI on the same column + path) supports that expression; otherwise they require {@code ALLOW FILTERING},
     * in which case the expression is evaluated by the row filter alone.
     */
    public static abstract class UdtFieldRestriction extends SingleColumnRestriction
    {
        /** The field names, only used for error messages and {@code toString}. */
        protected final List<FieldIdentifier> path;

        /** The positions of the addressed fields inside their enclosing UDT, from the column type down. */
        protected final int[] fieldPositions;

        /** The type of the terminal field. */
        protected final AbstractType<?> fieldType;

        protected UdtFieldRestriction(ColumnMetadata columnDef, List<FieldIdentifier> path)
        {
            super(columnDef);
            assert path != null && !path.isEmpty();
            this.path = path;
            // Field restrictions are evaluated by the row filter; they cannot be turned into partition key
            // bounds or clusterings, so reject them on primary key columns with a clean error rather than
            // letting the key/clustering restriction machinery hit appendTo (which throws) or silently drop them.
            checkFalse(columnDef.isPrimaryKeyColumn(),
                       "UDT field-path restrictions are only supported on regular and static columns: %s",
                       pathAsString());
            this.fieldPositions = IndexTarget.resolvePathPositions(columnDef.type, path, columnDef.name);
            this.fieldType = IndexTarget.resolvePathType(columnDef.type, path, columnDef.name);
        }

        protected String pathAsString()
        {
            StringBuilder sb = new StringBuilder(columnDef.name.toCQLString());
            for (FieldIdentifier field : path)
                sb.append('.').append(ColumnIdentifier.maybeQuote(field.toString()));
            return sb.toString();
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            // Only merge with another field restriction addressing the same path: restrictions on different
            // field paths of the same column (e.g. address.city = ... AND address.zip = ...) are independent
            // conjuncts, as are a whole-column restriction and a field restriction.
            return other instanceof UdtFieldRestriction
                   && Arrays.equals(fieldPositions, ((UdtFieldRestriction) other).fieldPositions);
        }

        @Override
        boolean canBeConvertedToMultiColumnRestriction()
        {
            return false;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        /**
         * @return a value-less {@link RowFilter.FieldPathExpression} with the given operator, used only to probe
         * {@link Index#supportsExpression(RowFilter.Expression)}.
         */
        protected RowFilter.FieldPathExpression probe(Operator operator)
        {
            return new RowFilter.FieldPathExpression(columnDef, fieldPositions, operator, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        }

        /**
         * @return the analyzer of the index best supporting the given expression, if any, so that
         * coordinator-side filtering stays consistent with the index behaviour (e.g. case-insensitive indexes).
         */
        @Nullable
        protected Index.Analyzer analyzerFor(IndexRegistry indexRegistry, IndexHints indexHints, RowFilter.FieldPathExpression expression)
        {
            return indexHints.getBestIndexFor(indexRegistry.listIndexes(), index -> index.supportsExpression(expression), false)
                             .flatMap(index -> index.getAnalyzer(expression.getIndexValue()))
                             .orElse(null);
        }

        /**
         * Adds a {@link RowFilter.FieldPathExpression} with the given operator and value to the filter, attaching
         * the analyzer of the index best supporting it, if any, so that coordinator-side post-filtering stays
         * consistent with the index behaviour (the field-path counterpart of what
         * {@link RowFilter.Builder#add(ColumnMetadata, Operator, ByteBuffer)} does for whole columns).
         */
        protected void addFieldPathExpression(RowFilter.Builder filter,
                                              IndexRegistry indexRegistry,
                                              IndexHints indexHints,
                                              Operator operator,
                                              ByteBuffer value)
        {
            RowFilter.FieldPathExpression expression = new RowFilter.FieldPathExpression(columnDef, fieldPositions, operator, value);
            Index.Analyzer analyzer = analyzerFor(indexRegistry, indexHints, expression);
            filter.add(analyzer == null
                       ? expression
                       : new RowFilter.FieldPathExpression(columnDef, fieldPositions, operator, value, analyzer));
        }

        /**
         * An equality restriction on a UDT field path: {@code column.field[.field]* = value}.
         */
        public static final class Eq extends UdtFieldRestriction
        {
            private final Term term;

            public Eq(ColumnMetadata columnDef, List<FieldIdentifier> path, Term term)
            {
                super(columnDef, path);
                this.term = term;
            }

            @Override
            public boolean isEQ()
            {
                return true;
            }

            @Override
            public void addFunctionsTo(List<Function> functions)
            {
                term.addFunctionsTo(functions);
            }

            @Override
            public void addToRowFilter(RowFilter.Builder filter,
                                       IndexRegistry indexRegistry,
                                       QueryOptions options,
                                       ANNOptions annOptions,
                                       IndexHints indexHints)
            {
                addFieldPathExpression(filter, indexRegistry, indexHints, Operator.EQ, term.bindAndGet(options));
            }

            @Override
            public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
            {
                throw invalidRequest(EQRestriction.CANNOT_BE_MERGED_ERROR, pathAsString());
            }

            @Override
            protected boolean isSupportedBy(Index index)
            {
                return index.supportsExpression(probe(Operator.EQ));
            }

            @Override
            public String toString()
            {
                return String.format("EQ(%s)", pathAsString());
            }
        }

        /**
         * A slice and/or exclusion (NEQ) restriction on a UDT field path, e.g.
         * {@code column.field > x AND column.field <= y AND column.field != z}.
         */
        public static final class Slice extends UdtFieldRestriction
        {
            private final TermSlice slice;
            private final List<MarkerOrTerms> skippedValues; // values passed in !=

            private Slice(ColumnMetadata columnDef, List<FieldIdentifier> path, TermSlice slice, List<MarkerOrTerms> skippedValues)
            {
                super(columnDef, path);
                this.slice = slice;
                this.skippedValues = skippedValues;
            }

            public static Slice fromBound(ColumnMetadata columnDef, List<FieldIdentifier> path, Bound bound, boolean inclusive, Term term)
            {
                return new Slice(columnDef, path, TermSlice.newInstance(bound, inclusive, term), Collections.emptyList());
            }

            public static Slice fromSkippedValues(ColumnMetadata columnDef, List<FieldIdentifier> path, MarkerOrTerms skippedValues)
            {
                return new Slice(columnDef, path, TermSlice.UNBOUNDED, Collections.singletonList(skippedValues));
            }

            @Override
            public boolean isSlice()
            {
                return true;
            }

            @Override
            public boolean hasBound(Bound b)
            {
                return slice.hasBound(b);
            }

            @Override
            public boolean isInclusive(Bound b)
            {
                return slice.isInclusive(b);
            }

            @Override
            public void addFunctionsTo(List<Function> functions)
            {
                slice.addFunctionsTo(functions);
            }

            @Override
            public void addToRowFilter(RowFilter.Builder filter,
                                       IndexRegistry indexRegistry,
                                       QueryOptions options,
                                       ANNOptions annOptions,
                                       IndexHints indexHints)
            {
                // Attach the analyzer of the serving index to slice/NEQ expressions like Eq does, so that
                // coordinator-side post-filtering of e.g. a normalized index stays consistent with the index.
                for (Bound b : Bound.values())
                    if (hasBound(b))
                        addFieldPathExpression(filter, indexRegistry, indexHints, slice.getIndexOperator(b), slice.bound(b).bindAndGet(options));

                for (MarkerOrTerms markerOrTerms : skippedValues)
                {
                    for (ByteBuffer value : markerOrTerms.bindAndGet(options, columnDef.name))
                        addFieldPathExpression(filter, indexRegistry, indexHints, Operator.NEQ, value);
                }
            }

            @Override
            public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
            {
                checkTrue(otherRestriction.isSlice(),
                          "Column \"%s\" cannot be restricted by both an equality and an inequality relation",
                          pathAsString());

                // shouldMerge only allows merging with a UdtFieldRestriction on the same path
                Slice otherSlice = (Slice) otherRestriction;

                checkFalse(hasBound(Bound.START) && otherSlice.hasBound(Bound.START),
                           "More than one restriction was found for the start bound on %s", pathAsString());

                checkFalse(hasBound(Bound.END) && otherSlice.hasBound(Bound.END),
                           "More than one restriction was found for the end bound on %s", pathAsString());

                List<MarkerOrTerms> newSkippedValues = new ArrayList<>(skippedValues.size() + otherSlice.skippedValues.size());
                newSkippedValues.addAll(skippedValues);
                newSkippedValues.addAll(otherSlice.skippedValues);
                return new Slice(columnDef, path, slice.merge(otherSlice.slice), newSkippedValues);
            }

            @Override
            protected boolean isSupportedBy(Index index)
            {
                boolean supportsSlice = (slice.hasBound(Bound.START) && index.supportsExpression(probe(slice.getIndexOperator(Bound.START))))
                                        || (slice.hasBound(Bound.END) && index.supportsExpression(probe(slice.getIndexOperator(Bound.END))));
                boolean supportsNeq = index.supportsExpression(probe(Operator.NEQ));
                return supportsSlice || !skippedValues.isEmpty() && supportsNeq;
            }

            @Override
            public String toString()
            {
                return String.format("SLICE{%s, %s, NOT IN %s}", pathAsString(), slice, skippedValues);
            }
        }

        /**
         * A LIKE restriction on a UDT field path: {@code column.field[.field]* LIKE 'prefix%'}. Like whole-column
         * LIKE restrictions, these strictly require a supporting index.
         */
        public static final class Like extends UdtFieldRestriction
        {
            private final Operator operator;
            private final Term value;

            public Like(ColumnMetadata columnDef, List<FieldIdentifier> path, Operator operator, Term value)
            {
                super(columnDef, path);
                this.operator = operator;
                this.value = value;
            }

            @Override
            public boolean isLIKE()
            {
                return true;
            }

            @Override
            public void addFunctionsTo(List<Function> functions)
            {
                value.addFunctionsTo(functions);
            }

            @Override
            public void addToRowFilter(RowFilter.Builder filter,
                                       IndexRegistry indexRegistry,
                                       QueryOptions options,
                                       ANNOptions annOptions,
                                       IndexHints indexHints)
            {
                Pair<Operator, ByteBuffer> operation = LikeRestriction.makeSpecific(value.bindAndGet(options));

                RowFilter.FieldPathExpression expression =
                    new RowFilter.FieldPathExpression(columnDef, fieldPositions, operation.left, operation.right);

                // there must be a suitable index for LIKE_XXX expressions
                Index index =
                    indexHints.getBestIndexFor(indexRegistry.listIndexes(), idx -> idx.supportsExpression(expression), false)
                              .orElseThrow(() -> {
                                  // If the path has an index that only supports prefix LIKE restrictions (e.g. SAI),
                                  // give a more specific error message for the unsupported LIKE variants.
                                  if (operation.left != Operator.LIKE_PREFIX
                                      && indexHints.getBestIndexFor(indexRegistry.listIndexes(),
                                                                    idx -> idx.supportsExpression(probe(Operator.LIKE_PREFIX)),
                                                                    false).isPresent())
                                      return invalidRequest(LikeRestriction.INDEX_ONLY_SUPPORTS_PREFIX_LIKE_MESSAGE, pathAsString());
                                  return invalidRequest("%s is only supported on properly indexed columns", expression);
                              });

                // SAI serves the suffix/contains/matches LIKE variants through a compiled automaton (LIKE_PREFIX
                // keeps its dedicated bounded range scan). Compile (and cache) the automaton eagerly, mirroring
                // LikeRestriction#addToRowFilter, so a pattern that is too complex to determinize fails here, at
                // the coordinator, with a clear InvalidRequestException instead of first compiling on the replicas
                // and surfacing as a generic read failure. Gated on the selected index being SAI, like the
                // whole-column path, so custom index implementations keep their own pattern semantics.
                if (index instanceof StorageAttachedIndex && LikeRestriction.isAutomatonServedLike(operation.left))
                    AutomatonQueries.forPatternOperator(operation.left, operation.right, pathAsString());

                // Attach the analyzer of the serving index, if any, so that coordinator-side post-filtering of
                // e.g. a case-insensitive index stays consistent with the index behaviour and with replica-side
                // deserialization (which re-derives the analyzer), like addFieldPathExpression does for the other
                // operators (the helper isn't reused here only because LIKE must fail when no index exists).
                Index.Analyzer analyzer = index.getAnalyzer(expression.getIndexValue()).orElse(null);
                filter.add(analyzer == null
                           ? expression
                           : new RowFilter.FieldPathExpression(columnDef, fieldPositions, operation.left, operation.right, analyzer));
            }

            @Override
            public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
            {
                throw invalidRequest("%s cannot be restricted by more than one relation if it includes a %s", pathAsString(), operator);
            }

            @Override
            protected boolean isSupportedBy(Index index)
            {
                return index.supportsExpression(probe(operator));
            }

            @Override
            public String toString()
            {
                return String.format("%s(%s)", operator, pathAsString());
            }
        }
    }

    /**
     * A same-element restriction on a collection of (frozen) UDT elements:
     * {@code column CONTAINS ELEMENT (field OP value [AND field OP value]*)}
     * (opensearch-catchup W2-T7, nested-data stage N3a).
     * <p>
     * The restriction produces a single {@link RowFilter.NestedExpression} carrying all the sub-predicates of the
     * group; per-element evaluation of the merged row happens there. It is index-supported iff some SAI index on
     * a {@code values(column).path} target can serve at least one sub-predicate (the index intersection is then a
     * row-level AND, a superset of the per-element matches, corrected by post-filtering); otherwise it requires
     * {@code ALLOW FILTERING}. Multiple {@code CONTAINS ELEMENT} groups on the same column never merge: each group
     * is an independent conjunct that may be satisfied by a different element.
     */
    public static final class NestedElementRestriction extends SingleColumnRestriction
    {
        /** A prepared 'field OP value' sub-predicate of the group. */
        public static final class SubPredicate
        {
            /** The field names, only used for error messages and {@code toString}. */
            private final List<FieldIdentifier> path;

            /** The positions of the addressed fields inside the element UDT, from the element type down. */
            private final int[] fieldPositions;

            private final Operator operator;
            private final Term term;

            /** The type of the terminal field. */
            private final AbstractType<?> terminalType;

            public SubPredicate(List<FieldIdentifier> path, int[] fieldPositions, Operator operator, Term term, AbstractType<?> terminalType)
            {
                assert operator == Operator.EQ || operator.isSlice() : "Unsupported CONTAINS ELEMENT operator " + operator;
                this.path = path;
                this.fieldPositions = fieldPositions;
                this.operator = operator;
                this.term = term;
                this.terminalType = terminalType;
            }

            @Override
            public String toString()
            {
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < path.size(); i++)
                {
                    if (i > 0)
                        sb.append('.');
                    sb.append(ColumnIdentifier.maybeQuote(path.get(i).toString()));
                }
                return sb.append(' ').append(operator).append(" <value>").toString();
            }
        }

        private final List<SubPredicate> subPredicates;
        private final AbstractType<?> elementType;

        public NestedElementRestriction(ColumnMetadata columnDef, List<SubPredicate> subPredicates)
        {
            super(columnDef);
            assert !subPredicates.isEmpty();
            // CONTAINS ELEMENT groups are evaluated by the row filter; they cannot be turned into partition key
            // bounds or clusterings, so reject them on primary key columns with a clean error rather than
            // letting the key/clustering restriction machinery hit appendTo (which throws) or silently drop them.
            checkFalse(columnDef.isPrimaryKeyColumn(),
                       "CONTAINS ELEMENT restrictions are only supported on regular and static columns, cannot restrict %s",
                       columnDef.name);
            this.subPredicates = subPredicates;
            this.elementType = RowFilter.NestedExpression.elementType(columnDef);
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            // Each CONTAINS ELEMENT group is an independent conjunct, both with respect to other groups on the
            // same column (each may be satisfied by a different element) and to whole-column restrictions
            // (e.g. a plain CONTAINS).
            return false;
        }

        @Override
        boolean canBeConvertedToMultiColumnRestriction()
        {
            return false;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            for (SubPredicate subPredicate : subPredicates)
                subPredicate.term.addFunctionsTo(functions);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            // unreachable: shouldMerge is always false
            throw invalidRequest("%s cannot be merged with other restrictions on column %s", this, columnDef.name);
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            List<RowFilter.NestedExpression.SubPredicate> subs = new ArrayList<>(subPredicates.size());
            for (SubPredicate subPredicate : subPredicates)
            {
                ByteBuffer value = subPredicate.term.bindAndGet(options);
                if (value == null)
                    throw invalidRequest("Unsupported null value in CONTAINS ELEMENT predicate on %s", columnDef.name);
                checkBindValueSet(value, "Unsupported unset value in CONTAINS ELEMENT predicate on %s", columnDef.name);
                subs.add(new RowFilter.NestedExpression.SubPredicate(elementType,
                                                                     subPredicate.fieldPositions,
                                                                     subPredicate.operator,
                                                                     value));
            }
            filter.add(new RowFilter.NestedExpression(columnDef, subs));
        }

        /**
         * @return a value-less {@link RowFilter.NestedExpression} carrying all sub-predicates, used only to probe
         * {@link Index#supportsExpression(RowFilter.Expression)}: an index supporting any sub-predicate of the
         * group can serve candidates for the whole group (row-level AND, corrected by post-filtering).
         */
        private RowFilter.NestedExpression probe()
        {
            List<RowFilter.NestedExpression.SubPredicate> subs = new ArrayList<>(subPredicates.size());
            for (SubPredicate subPredicate : subPredicates)
                subs.add(new RowFilter.NestedExpression.SubPredicate(elementType,
                                                                     subPredicate.fieldPositions,
                                                                     subPredicate.operator,
                                                                     ByteBufferUtil.EMPTY_BYTE_BUFFER));
            return new RowFilter.NestedExpression(columnDef, subs);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(probe());
        }

        @Override
        public String toString()
        {
            return String.format("CONTAINS ELEMENT(%s, %s)", columnDef.name, subPredicates);
        }
    }
}
