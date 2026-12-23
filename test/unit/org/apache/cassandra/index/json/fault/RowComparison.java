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

package org.apache.cassandra.index.json.fault;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;

/** Compares the rows of an index with those of its base table. */
public final class RowComparison
{
    private static final int MAX_REPORTED = 20;

    /** The keys of the table that the index does not have. */
    public final List<String> missing = new ArrayList<>();
    /** The keys of the index that the table does not have. */
    public final List<String> unexpected = new ArrayList<>();
    /** The keys that both have, with another content. */
    public final List<String> different = new ArrayList<>();
    public final int tableRows;
    public final int indexRows;

    private RowComparison(SortedMap<String, String> table, SortedMap<String, String> index)
    {
        tableRows = table.size();
        indexRows = index.size();
        for (Map.Entry<String, String> row : table.entrySet())
        {
            String digest = index.get(row.getKey());
            if (digest == null)
                missing.add(row.getKey());
            else if (!digest.equals(row.getValue()))
                different.add(row.getKey());
        }
        for (String key : index.keySet())
        {
            if (!table.containsKey(key))
                unexpected.add(key);
        }
    }

    public static RowComparison compare(SortedMap<String, String> table, SortedMap<String, String> index)
    {
        return new RowComparison(table, index);
    }

    /**
     * Fails with the differences when the index does not have exactly the rows of the table, and when both are empty,
     * which a wrong source also gives.
     */
    public static RowComparison assertSame(RowSource table, RowSource index) throws IOException
    {
        RowComparison comparison = assertSameOrEmpty(table, index);
        if (comparison.tableRows == 0)
            throw new AssertionError("The table and the index are empty");
        return comparison;
    }

    /** As {@link #assertSame}, for a table that can be empty. */
    public static RowComparison assertSameOrEmpty(RowSource table, RowSource index) throws IOException
    {
        RowComparison comparison = compare(table.scan(), index.scan());
        if (!comparison.isSame())
            throw new AssertionError(comparison.toString());
        return comparison;
    }

    public boolean isSame()
    {
        return missing.isEmpty() && unexpected.isEmpty() && different.isEmpty();
    }

    @Override
    public String toString()
    {
        StringBuilder report = new StringBuilder();
        report.append("The table has ").append(tableRows).append(" rows, the index ").append(indexRows);
        if (isSame())
            return report.append(", with the same content").toString();
        append(report, "missing in the index", missing);
        append(report, "only in the index", unexpected);
        append(report, "with another content", different);
        return report.toString();
    }

    private static void append(StringBuilder report, String what, List<String> keys)
    {
        if (keys.isEmpty())
            return;
        report.append('\n').append(keys.size()).append(' ').append(what).append(':');
        for (String key : keys.subList(0, Math.min(MAX_REPORTED, keys.size())))
            report.append("\n  ").append(key);
        if (keys.size() > MAX_REPORTED)
            report.append("\n  and ").append(keys.size() - MAX_REPORTED).append(" more");
    }
}
