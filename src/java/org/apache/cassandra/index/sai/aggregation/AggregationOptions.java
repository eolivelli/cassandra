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

package org.apache.cassandra.index.sai.aggregation;

import java.util.Locale;
import java.util.Map;

import org.apache.cassandra.exceptions.InvalidRequestException;

/**
 * Options controlling how a {@code GROUP BY} on a SAI-indexed non-primary-key column is executed, provided through
 * the {@code SELECT ... WITH aggregation_options = {...}} clause (see {@code SelectOptions}):
 *
 * <pre>
 * SELECT category, count(*) FROM t GROUP BY category
 * WITH aggregation_options = {'mode':'index', 'staleness':'assume_immutable', 'max_groups':'10000'};
 * </pre>
 *
 * Supported options:
 * <ul>
 *   <li>{@code mode}: {@code 'auto'} (default, currently the same as {@code 'rows'}), {@code 'rows'} ("Mode R":
 *   the index streams the matching rows in grouped-column order and the coordinator folds them into groups; exact
 *   under any workload), or {@code 'index'} ("Mode P": the replicas compute per-group partial counts directly from
 *   the index term dictionaries and postings, without materializing rows).</li>
 *   <li>{@code staleness} (mode {@code 'index'}): {@code 'exact'} (default) or {@code 'assume_immutable'}. With
 *   {@code 'exact'} the replicas verify possibly-stale postings (rows that may have been updated, deleted or
 *   expired since the posting was written) by materializing the affected rows, so results are always exact; with
 *   {@code 'assume_immutable'} the user asserts the indexed data is append-only (no updates, deletes or TTL) and
 *   no verification happens. If the assertion is violated, per-group counts may over-count, because per-sstable
 *   index postings are immutable and are not invalidated by newer versions of a row.</li>
 *   <li>{@code max_groups}: maximum number of distinct groups the query may produce (default
 *   {@value #DEFAULT_MAX_GROUPS}); the query fails when exceeded.</li>
 *   <li>{@code max_conflict_rows} (any mode {@code 'index'} staleness on GROUP BY pushdown; {@code FACET}
 *   accepts it only with staleness {@code 'exact'}): maximum number of rows the replicas may resolve through
 *   the reconciling read path — possibly-stale postings with staleness {@code 'exact'}, and metric values not
 *   covered by a {@code COLUMN_VALUES} component in either staleness (default
 *   {@value #DEFAULT_MAX_CONFLICT_ROWS}); the query fails when exceeded, suggesting mode {@code 'rows'}.</li>
 *   <li>{@code max_buckets} ({@code FACET} queries only): maximum total number of facet buckets the query may
 *   produce, enforced replica-side and in the coordinator's final reduce (default {@value #DEFAULT_MAX_BUCKETS},
 *   matching the OpenSearch {@code search.max_buckets} default); the query fails when exceeded. For facet queries
 *   {@code staleness} applies as for GROUP BY pushdown, while {@code mode} and {@code max_groups} do not apply.</li>
 * </ul>
 */
public class AggregationOptions
{
    public static final String MODE_OPTION = "mode";
    public static final String STALENESS_OPTION = "staleness";
    public static final String MAX_GROUPS_OPTION = "max_groups";
    public static final String MAX_CONFLICT_ROWS_OPTION = "max_conflict_rows";
    public static final String MAX_BUCKETS_OPTION = "max_buckets";

    public static final int DEFAULT_MAX_GROUPS = 65536;
    public static final int DEFAULT_MAX_CONFLICT_ROWS = 65536;

    /** Default facet bucket budget, matching the OpenSearch {@code search.max_buckets} default. */
    public static final int DEFAULT_MAX_BUCKETS = 65536;

    public static final String UNKNOWN_OPTION_ERROR = "Unknown aggregation_options key '%s'; supported keys are: mode, staleness, max_groups, max_conflict_rows, max_buckets";
    public static final String INVALID_MODE_ERROR = "Invalid aggregation_options mode '%s'; supported values are: auto, rows, index";
    public static final String INVALID_STALENESS_ERROR = "Invalid aggregation_options staleness '%s'; supported values are: exact, assume_immutable";
    public static final String INVALID_MAX_GROUPS_ERROR = "Invalid aggregation_options max_groups '%s'; must be a positive integer";
    public static final String INVALID_MAX_CONFLICT_ROWS_ERROR = "Invalid aggregation_options max_conflict_rows '%s'; must be a positive integer";
    public static final String INVALID_MAX_BUCKETS_ERROR = "Invalid aggregation_options max_buckets '%s'; must be a positive integer";
    public static final String MAX_CONFLICT_ROWS_REQUIRES_EXACT_INDEX_ERROR =
        "aggregation_options max_conflict_rows only applies to mode 'index' (it bounds the rows verified " +
        "through the reconciling read path: possibly-stale postings with staleness 'exact', and metric values " +
        "not covered by a COLUMN_VALUES component in either staleness)";
    public static final String MAX_BUCKETS_REQUIRES_FACETS_ERROR =
        "aggregation_options max_buckets only applies to SELECT statements with FACET clauses";

    public enum Mode
    {
        AUTO, ROWS, INDEX
    }

    public enum Staleness
    {
        EXACT, ASSUME_IMMUTABLE
    }

    public final Mode mode;
    public final Staleness staleness;
    public final int maxGroups;
    public final int maxConflictRows;
    public final int maxBuckets;

    /** Whether {@code mode} was explicitly provided (it does not apply to facet queries). */
    public final boolean modeSpecified;

    /** Whether {@code max_groups} was explicitly provided (it does not apply to facet queries). */
    public final boolean maxGroupsSpecified;

    /** Whether {@code max_conflict_rows} was explicitly provided (its applicability is statement-dependent). */
    public final boolean maxConflictRowsSpecified;

    /** Whether {@code max_buckets} was explicitly provided (it only applies to facet queries). */
    public final boolean maxBucketsSpecified;

    private AggregationOptions(Mode mode,
                               boolean modeSpecified,
                               Staleness staleness,
                               int maxGroups,
                               boolean maxGroupsSpecified,
                               int maxConflictRows,
                               boolean maxConflictRowsSpecified,
                               int maxBuckets,
                               boolean maxBucketsSpecified)
    {
        this.mode = mode;
        this.modeSpecified = modeSpecified;
        this.staleness = staleness;
        this.maxGroups = maxGroups;
        this.maxGroupsSpecified = maxGroupsSpecified;
        this.maxConflictRows = maxConflictRows;
        this.maxConflictRowsSpecified = maxConflictRowsSpecified;
        this.maxBuckets = maxBuckets;
        this.maxBucketsSpecified = maxBucketsSpecified;
    }

    /**
     * Parses and validates the {@code aggregation_options} map of a {@code SELECT ... WITH} clause. Option
     * combination checks that depend on the statement shape (GROUP BY pushdown vs FACET) are done by
     * {@code SelectStatement}/{@code FacetQueryPlan} at preparation time.
     *
     * @param map the user-provided options
     * @return the parsed options
     * @throws InvalidRequestException if any option is unknown or invalid
     */
    public static AggregationOptions fromMap(Map<String, String> map)
    {
        Mode mode = Mode.AUTO;
        Staleness staleness = Staleness.EXACT;
        Integer maxGroups = null;
        Integer maxConflictRows = null;
        Integer maxBuckets = null;
        boolean modeSpecified = false;

        for (Map.Entry<String, String> entry : map.entrySet())
        {
            String key = entry.getKey().toLowerCase(Locale.US);
            String value = entry.getValue();
            switch (key)
            {
                case MODE_OPTION:
                    mode = parseEnum(Mode.class, value, INVALID_MODE_ERROR);
                    modeSpecified = true;
                    break;
                case STALENESS_OPTION:
                    staleness = parseEnum(Staleness.class, value, INVALID_STALENESS_ERROR);
                    break;
                case MAX_GROUPS_OPTION:
                    maxGroups = parsePositiveInt(value, INVALID_MAX_GROUPS_ERROR);
                    break;
                case MAX_CONFLICT_ROWS_OPTION:
                    maxConflictRows = parsePositiveInt(value, INVALID_MAX_CONFLICT_ROWS_ERROR);
                    break;
                case MAX_BUCKETS_OPTION:
                    maxBuckets = parsePositiveInt(value, INVALID_MAX_BUCKETS_ERROR);
                    break;
                default:
                    throw new InvalidRequestException(String.format(UNKNOWN_OPTION_ERROR, entry.getKey()));
            }
        }

        return new AggregationOptions(mode,
                                      modeSpecified,
                                      staleness,
                                      maxGroups == null ? DEFAULT_MAX_GROUPS : maxGroups,
                                      maxGroups != null,
                                      maxConflictRows == null ? DEFAULT_MAX_CONFLICT_ROWS : maxConflictRows,
                                      maxConflictRows != null,
                                      maxBuckets == null ? DEFAULT_MAX_BUCKETS : maxBuckets,
                                      maxBuckets != null);
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> clazz, String value, String error)
    {
        try
        {
            return Enum.valueOf(clazz, value.toUpperCase(Locale.US));
        }
        catch (IllegalArgumentException | NullPointerException e)
        {
            throw new InvalidRequestException(String.format(error, value));
        }
    }

    private static int parsePositiveInt(String value, String error)
    {
        try
        {
            int parsed = Integer.parseInt(value);
            if (parsed <= 0)
                throw new InvalidRequestException(String.format(error, value));
            return parsed;
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(String.format(error, value));
        }
    }
}
