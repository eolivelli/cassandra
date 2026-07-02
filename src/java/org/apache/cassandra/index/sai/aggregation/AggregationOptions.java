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
 *   <li>{@code max_conflict_rows} (staleness {@code 'exact'} only): maximum number of possibly-stale rows the
 *   replicas may verify (default {@value #DEFAULT_MAX_CONFLICT_ROWS}); the query fails when exceeded, suggesting
 *   mode {@code 'rows'}.</li>
 * </ul>
 */
public class AggregationOptions
{
    public static final String MODE_OPTION = "mode";
    public static final String STALENESS_OPTION = "staleness";
    public static final String MAX_GROUPS_OPTION = "max_groups";
    public static final String MAX_CONFLICT_ROWS_OPTION = "max_conflict_rows";

    public static final int DEFAULT_MAX_GROUPS = 65536;
    public static final int DEFAULT_MAX_CONFLICT_ROWS = 65536;

    public static final String UNKNOWN_OPTION_ERROR = "Unknown aggregation_options key '%s'; supported keys are: mode, staleness, max_groups, max_conflict_rows";
    public static final String INVALID_MODE_ERROR = "Invalid aggregation_options mode '%s'; supported values are: auto, rows, index";
    public static final String INVALID_STALENESS_ERROR = "Invalid aggregation_options staleness '%s'; supported values are: exact, assume_immutable";
    public static final String INVALID_MAX_GROUPS_ERROR = "Invalid aggregation_options max_groups '%s'; must be a positive integer";
    public static final String INVALID_MAX_CONFLICT_ROWS_ERROR = "Invalid aggregation_options max_conflict_rows '%s'; must be a positive integer";
    public static final String MAX_CONFLICT_ROWS_REQUIRES_EXACT_INDEX_ERROR =
        "aggregation_options max_conflict_rows only applies to mode 'index' with staleness 'exact'";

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

    private AggregationOptions(Mode mode, Staleness staleness, int maxGroups, int maxConflictRows)
    {
        this.mode = mode;
        this.staleness = staleness;
        this.maxGroups = maxGroups;
        this.maxConflictRows = maxConflictRows;
    }

    /**
     * Parses and validates the {@code aggregation_options} map of a {@code SELECT ... WITH} clause.
     *
     * @param map the user-provided options
     * @return the parsed options
     * @throws InvalidRequestException if any option is unknown or invalid, or if the option combination is invalid
     */
    public static AggregationOptions fromMap(Map<String, String> map)
    {
        Mode mode = Mode.AUTO;
        Staleness staleness = Staleness.EXACT;
        int maxGroups = DEFAULT_MAX_GROUPS;
        Integer maxConflictRows = null;

        for (Map.Entry<String, String> entry : map.entrySet())
        {
            String key = entry.getKey().toLowerCase(Locale.US);
            String value = entry.getValue();
            switch (key)
            {
                case MODE_OPTION:
                    mode = parseEnum(Mode.class, value, INVALID_MODE_ERROR);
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
                default:
                    throw new InvalidRequestException(String.format(UNKNOWN_OPTION_ERROR, entry.getKey()));
            }
        }

        if (maxConflictRows != null && (mode != Mode.INDEX || staleness != Staleness.EXACT))
            throw new InvalidRequestException(MAX_CONFLICT_ROWS_REQUIRES_EXACT_INDEX_ERROR);

        return new AggregationOptions(mode, staleness, maxGroups,
                                      maxConflictRows == null ? DEFAULT_MAX_CONFLICT_ROWS : maxConflictRows);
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
