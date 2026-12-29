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

package org.apache.cassandra.index.json.status;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BiFunction;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexSettings;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.lifecycle.LiveShards;
import org.apache.cassandra.index.json.read.UnbuiltTokens;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The operations of the JSON indexes of this node, registered also while it has none.
 */
public final class JsonIndexOperations implements JsonIndexOperationsMBean
{
    public static final JsonIndexOperations instance = new JsonIndexOperations(DatabaseDescriptor.getRawConfig());

    /** The token ranges written out for one index and one kind of report. */
    @VisibleForTesting
    static final int MAX_RANGES = 100;

    private static final String REFRESH_INTERVAL = "refresh_interval_ms";

    private final JsonIndexSettings settings;

    @VisibleForTesting
    JsonIndexOperations(Config config)
    {
        settings = new JsonIndexSettings(config);
    }

    @Override
    public List<Map<String, String>> status(@Nullable String table)
    {
        List<Map<String, String>> indexes = new ArrayList<>();
        for (ColumnFamilyStore store : tables(table))
        {
            JsonIndex documents = documentIndex(store);
            LiveShards shards = documents == null ? null : documents.lifecycle().shards();
            for (Map<String, Object> columns : IndexStatusTable.indexes(store))
            {
                Map<String, String> index = new LinkedHashMap<>();
                index.put("keyspace_name", store.getKeyspaceName());
                index.put("table_name", store.name);
                for (Map.Entry<String, Object> column : columns.entrySet())
                {
                    if (column.getValue() != null)
                        index.put(column.getKey(), text(column.getValue()));
                }
                if (shards != null)
                    addRanges(index, shards);
                indexes.add(index);
            }
        }
        return indexes;
    }

    private static void addRanges(Map<String, String> index, LiveShards shards)
    {
        UnbuiltTokens unbuilt = shards.unbuilt();
        if (!unbuilt.notIndexed().intervals().isEmpty())
            index.put("not_indexed", ranges(unbuilt.notIndexed()));
        if (!unbuilt.incomplete().intervals().isEmpty())
            index.put("incomplete", ranges(unbuilt.incomplete()));
        String waiting = waitingRows(shards.pending());
        if (!waiting.isEmpty())
            index.put("to_build", waiting);
    }

    /**
     * @return the tokens of the ranges, one range on each line
     */
    @VisibleForTesting
    static String ranges(TokenIntervals tokens)
    {
        StringBuilder text = new StringBuilder();
        int written = 0;
        for (TokenIntervals.Interval interval : tokens.intervals())
        {
            if (written == MAX_RANGES)
            {
                text.append("\nand ").append(tokens.intervals().size() - written).append(" more");
                break;
            }
            if (written++ > 0)
                text.append('\n');
            text.append(interval);
        }
        return text.toString();
    }

    /**
     * @return on each line how many of the entries have a cause and a report, and since when the first of them
     */
    @VisibleForTesting
    static String waitingRows(List<PendingEntry> entries)
    {
        Map<String, long[]> groups = new TreeMap<>();
        for (PendingEntry entry : entries)
        {
            String group = lowerCase(entry.cause() + ", " + entry.report());
            long[] countAndSince = groups.computeIfAbsent(group, name -> new long[]{ 0, Long.MAX_VALUE });
            countAndSince[0]++;
            countAndSince[1] = Math.min(countAndSince[1], entry.since());
        }
        StringBuilder text = new StringBuilder();
        for (Map.Entry<String, long[]> group : groups.entrySet())
        {
            if (text.length() > 0)
                text.append('\n');
            text.append(group.getKey()).append(": ").append(group.getValue()[0]).append(" since ")
                .append(Instant.ofEpochMilli(group.getValue()[1]));
        }
        return text.toString();
    }

    private static String text(Object value)
    {
        return value instanceof Map ? new TreeMap<>((Map<?, ?>) value).toString() : value.toString();
    }

    private static String lowerCase(String constants)
    {
        return constants.toLowerCase(Locale.ROOT).replace('_', ' ');
    }

    /**
     * @return that of the document index of the table, null when it has none
     */
    @Nullable
    private static JsonIndex documentIndex(ColumnFamilyStore table)
    {
        for (Index index : table.indexManager.listIndexes())
        {
            if (index instanceof JsonIndex && ((JsonIndex) index).lifecycle().view().handlesDocuments())
                return (JsonIndex) index;
        }
        return null;
    }

    private static boolean hasJsonIndex(ColumnFamilyStore table)
    {
        for (Index index : table.indexManager.listIndexes())
        {
            if (index instanceof JsonIndex)
                return true;
        }
        return false;
    }

    /**
     * @param name null for every table with a JSON index
     */
    private static List<ColumnFamilyStore> tables(@Nullable String name)
    {
        if (name != null)
            return List.of(table(name));
        List<ColumnFamilyStore> tables = new ArrayList<>();
        for (String keyspaceName : Schema.instance.getUserKeyspaces())
        {
            Keyspace keyspace = Schema.instance.getKeyspaceInstance(keyspaceName);
            // null when it is dropped meanwhile
            if (keyspace == null)
                continue;
            for (ColumnFamilyStore table : keyspace.getColumnFamilyStores())
            {
                if (hasJsonIndex(table))
                    tables.add(table);
            }
        }
        return tables;
    }

    private static ColumnFamilyStore table(String name)
    {
        // neither name can have a dot
        int dot = name.indexOf('.');
        if (dot < 0)
            throw new IllegalArgumentException("A table is given as <keyspace>.<table>, not as " + name);
        TableMetadata metadata = Schema.instance.getTableMetadata(name.substring(0, dot), name.substring(dot + 1));
        ColumnFamilyStore table = metadata == null ? null : ColumnFamilyStore.getIfExists(metadata.id);
        if (table == null)
            throw new IllegalArgumentException("There is no table " + name);
        if (!hasJsonIndex(table))
            throw new IllegalArgumentException("The table " + name + " has no JSON index");
        return table;
    }

    @Override
    public List<String> disableReads(@Nullable String table)
    {
        return onIndexes(table, (store, index) -> {
            if (index.lifecycle().disableReads())
                return "reads disabled";
            return "reads disabled, but it is not recorded yet: a restart may enable them again. Run the command " +
                   "again to record it";
        });
    }

    @Override
    public List<String> enableReads(@Nullable String table)
    {
        return onIndexes(table, (store, index) -> {
            index.lifecycle().enableReads();
            String reason = IndexStatusTable.whyNotQueryable(store, index);
            return reason == null ? "reads enabled" : "reads enabled, but the index cannot be queried yet: " + reason;
        });
    }

    /**
     * @param operation on the document index of a table, which tells what it did
     */
    private static List<String> onIndexes(@Nullable String name,
                                          BiFunction<ColumnFamilyStore, JsonIndex, String> operation)
    {
        List<String> results = new ArrayList<>();
        boolean hasFailed = false;
        for (ColumnFamilyStore table : tables(name))
        {
            String result;
            try
            {
                JsonIndex index = documentIndex(table);
                if (index == null)
                    throw new IllegalStateException("it has no document index");
                result = operation.apply(table, index);
            }
            catch (RuntimeException e)
            {
                hasFailed = true;
                result = "failed: " + e.getMessage();
            }
            results.add(table.getKeyspaceName() + '.' + table.name + ": " + result);
        }
        if (hasFailed)
            throw new IllegalStateException(String.join("\n", results));
        return results;
    }

    @Override
    public List<Map<String, String>> settings(@Nullable String setting)
    {
        List<Map<String, String>> values = new ArrayList<>();
        List<JsonIndexSettings.Setting> all = setting == null ? settings.settings()
                                                              : List.of(settings.setting(setting));
        for (JsonIndexSettings.Setting read : all)
        {
            Map<String, String> value = new LinkedHashMap<>();
            value.put("setting", read.name());
            value.put("value", valueText(read.value()));
            value.put("origin", lowerCase(read.origin().name()));
            value.put("start_value", valueText(read.startValue()));
            value.put("change", read.canChange() ? "runtime" : "restart");
            value.put("note", read.hasEffect() ? "" : "no effect in this release");
            values.add(value);
        }
        return values;
    }

    @Override
    public String setSetting(String setting, String value)
    {
        return changed(settings.set(setting, value));
    }

    @Override
    public String resetSetting(String setting)
    {
        return changed(settings.reset(setting));
    }

    private String changed(JsonIndexSettings.Setting before)
    {
        JsonIndexSettings.Setting now = settings.setting(before.name());
        if (now.name().equals(REFRESH_INTERVAL))
            RefreshScheduler.intervalChanged();
        String change = before.name() + " was " + valueText(before.value()) + " and is " + valueText(now.value()) +
                        " on this node";
        if (now.origin() == JsonIndexSettings.Origin.RUNTIME)
            change += " until it stops";
        return now.hasEffect() ? change : change + ". Nothing reads this setting in this release";
    }

    private static String valueText(@Nullable Object value)
    {
        return value == null ? "the default of each data directory" : value.toString();
    }
}
