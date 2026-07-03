/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.index.sai.disk.v9;

import java.util.EnumSet;
import java.util.Set;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v8.V8OnDiskFormat;
import org.apache.cassandra.index.sai.utils.TypeUtil;

/**
 * On-disk format for {@code Version.GA}.
 * <p>
 * This is the shared format bump for the SAI-vs-OpenSearch parity workstreams (see {@code docs/sai-parity/}):
 * index-assisted aggregations ({@code IndexComponentType.COLUMN_VALUES}), phrase queries
 * ({@code IndexComponentType.POSITIONS}) and nested data.
 * <p>
 * Compared to {@link V8OnDiskFormat}, it adds:
 * <ul>
 *     <li>the per-index {@link IndexComponentType#COLUMN_VALUES} forward index (rowId -> numeric value, a
 *         "doc values" analog) for numeric, non-collection indexes; see
 *         {@link org.apache.cassandra.index.sai.disk.v1.ColumnValuesWriter} for the format;</li>
 *     <li>the per-index {@link IndexComponentType#POSITIONS} component (per-(term, rowId) token positions) for
 *         analyzed, non-collection literal indexes that opt in with {@code 'index_positions': 'true'}; see
 *         {@link org.apache.cassandra.index.sai.disk.v1.PositionsWriter} for the format;</li>
 *     <li>element-ordinal-bearing posting lists (nested-data stage N3.2, {@code Version.NESTED_EARLIEST}) for
 *         {@code values(col).field} indexes over non-frozen collections of frozen UDT elements with a literal
 *         terminal type: each posting interleaves the Murmur-hash ordinal of the element the term came from
 *         ({@code [delta][ordinal]}, repeated row ids allowed), enabling the per-element intersection of
 *         {@code CONTAINS ELEMENT} groups. This needs no new {@link IndexComponentType}: the ordinals live
 *         inside {@link IndexComponentType#POSTING_LISTS} and their presence is a per-segment metadata
 *         attribute ({@code HAS_ORDINALS}, see
 *         {@link org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter}), so pre-GA segments simply
 *         read as ordinal-free and fall back to row-level intersection.</li>
 * </ul>
 * Other feature components are not written yet; the corresponding feature tasks add them on top of this format
 * so that all workstreams share a single version bump.
 */
public class V9OnDiskFormat extends V8OnDiskFormat
{
    public static final V9OnDiskFormat instance = new V9OnDiskFormat();

    private static final Set<IndexComponentType> NUMERIC_COMPONENTS_WITH_COLUMN_VALUES =
            EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                       IndexComponentType.META,
                       IndexComponentType.KD_TREE,
                       IndexComponentType.KD_TREE_POSTING_LISTS,
                       IndexComponentType.COLUMN_VALUES);

    private static final Set<IndexComponentType> LITERAL_COMPONENTS_WITH_POSITIONS =
            EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                       IndexComponentType.META,
                       IndexComponentType.TERMS_DATA,
                       IndexComponentType.POSTING_LISTS,
                       IndexComponentType.DOC_LENGTHS,
                       IndexComponentType.POSITIONS);

    private static final Set<IndexComponentType> LITERAL_COMPONENTS_WITHOUT_DOC_LENGTHS_WITH_POSITIONS =
            EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                       IndexComponentType.META,
                       IndexComponentType.TERMS_DATA,
                       IndexComponentType.POSTING_LISTS,
                       IndexComponentType.POSITIONS);

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(IndexContext indexContext)
    {
        // Note that this intentionally overrides the IndexContext variant and not the AbstractType one: for
        // collection indexes the validator is the (possibly numeric) element type, but the forward index only
        // supports single-valued rows, so eligibility needs the context, not just the validator.
        if (supportsColumnValues(indexContext))
            return NUMERIC_COMPONENTS_WITH_COLUMN_VALUES;
        // POSITIONS is declared for opted-in ('index_positions': 'true') analyzed literal indexes. Whether DOC_LENGTHS
        // is also part of the build follows the same rule as V7 (skipped when term frequencies are disabled).
        if (supportsPositions(indexContext))
            return indexContext.termFrequenciesEnabled()
                   ? LITERAL_COMPONENTS_WITH_POSITIONS
                   : LITERAL_COMPONENTS_WITHOUT_DOC_LENGTHS_WITH_POSITIONS;
        return super.perIndexComponentTypes(indexContext);
    }

    /**
     * Whether the given index gets the {@link IndexComponentType#POSITIONS} component on this format: analyzed,
     * non-collection literal indexes that enabled the {@code 'index_positions'} option. Unlike
     * {@code COLUMN_VALUES}, this is opt-in: positions cost extra space per posting, so they are only stored
     * when a positions consumer (phrase matching) is wanted.
     */
    public static boolean supportsPositions(IndexContext context)
    {
        if (context == null)
            return false;

        AbstractType<?> validator = context.getValidator();
        return context.isAnalyzed()
               && context.positionsEnabled()
               && !context.isCollection()
               && !validator.isVector()
               && TypeUtil.isLiteral(validator);
    }

    /**
     * Whether the given index gets the {@link IndexComponentType#COLUMN_VALUES} forward index on this format:
     * numeric (kd-tree indexed), non-collection indexes whose fixed-width index encoding fits in a long. Types with
     * larger (or truncated, hence lossy) encodings - uuid, inet, varint, decimal - are excluded, as are collections
     * (multiple values per row) and vectors.
     * <p>
     * There is deliberately no index-option gating: numeric + version-gated is the rule.
     */
    public static boolean supportsColumnValues(IndexContext context)
    {
        if (context == null)
            return false;

        AbstractType<?> validator = context.getValidator();
        return !context.isCollection()
               && !validator.isVector()
               && !TypeUtil.isLiteral(validator)
               && TypeUtil.fixedSizeOf(validator) <= Long.BYTES;
    }
}
