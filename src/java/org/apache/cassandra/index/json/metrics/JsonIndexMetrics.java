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

package org.apache.cassandra.index.json.metrics;

import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;

import com.codahale.metrics.Gauge;
import com.codahale.metrics.Metric;

import org.apache.cassandra.metrics.CassandraMetricsRegistry.MetricName;
import org.apache.cassandra.metrics.DefaultNameFactory;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Metrics of the JSON indexes, of the type {@code JsonIndex}: of a table, or of the node.
 */
abstract class JsonIndexMetrics
{
    private static final String TYPE = "JsonIndex";

    @Nullable
    private final String keyspace;
    @Nullable
    private final String table;
    private final Map<MetricName, Metric> registered = new LinkedHashMap<>();

    /** The keyspace and the table are null for the metrics of the node. */
    JsonIndexMetrics(@Nullable String keyspace, @Nullable String table)
    {
        this.keyspace = keyspace;
        this.table = table;
    }

    /**
     * Takes the name from the metric that has it, if any: when the document role of a table goes to another index, the
     * one that lost it still has its metrics.
     */
    final void register(String name, Metric metric)
    {
        MetricName metricName = name(name);
        Metrics.remove(metricName);
        Metrics.register(metricName, metric);
        registered.put(metricName, metric);
    }

    final void gauge(String name, Gauge<Number> gauge)
    {
        register(name, gauge);
    }

    /**
     * Removes the metrics, but those whose names another index of the table has taken since.
     */
    public final void release()
    {
        for (Map.Entry<MetricName, Metric> metric : registered.entrySet())
        {
            MetricName name = metric.getKey();
            if (Metrics.getMetrics().get(name.getMetricName()) == metric.getValue())
                Metrics.remove(name);
        }
        registered.clear();
    }

    private MetricName name(String name)
    {
        String scope = table == null ? null : keyspace + '.' + table;
        String owner = table == null ? "" : ",keyspace=" + keyspace + ",table=" + table;
        return new MetricName(DefaultNameFactory.GROUP_NAME, TYPE, name, scope,
                              DefaultNameFactory.GROUP_NAME + ":type=" + TYPE + owner + ",name=" + name);
    }
}
