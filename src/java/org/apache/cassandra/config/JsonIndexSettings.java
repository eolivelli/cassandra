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

package org.apache.cassandra.config;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import com.google.common.base.Throwables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.yaml.snakeyaml.introspector.Property;

/**
 * Reads and changes the {@link JsonIndexOptions} of the running node. A change checks the whole section as the start of
 * the node does, and lasts until the node stops.
 */
public final class JsonIndexSettings
{
    private static final Logger logger = LoggerFactory.getLogger(JsonIndexSettings.class);

    /** The settings that nothing reads in this release. */
    static final Set<String> WITHOUT_EFFECT = Set.of("bootstrap_index_wait",
                                                     "degraded_index_reads",
                                                     "disabled_on_startup",
                                                     "enable_rebuild_percent",
                                                     "filter_max_concurrent",
                                                     "gap_flush_min_interval",
                                                     "index_gc_grace",
                                                     "max_shards_per_node",
                                                     "max_unindexed_percent",
                                                     "min_free_space",
                                                     "orphan_retention",
                                                     "purge_full_interval",
                                                     "purge_interval",
                                                     "purge_max_clock_jump",
                                                     "range_status_ttl",
                                                     "rebuild_marks_index_building",
                                                     "shard_rebuild_max_attempts",
                                                     "shard_relocation_imbalance",
                                                     "shard_stall_timeout",
                                                     "shard_target_documents",
                                                     "truncate_marker_timeout");

    private final Config config;

    public JsonIndexSettings(Config config)
    {
        this.config = config;
    }

    /** Where the value of a setting comes from. */
    public enum Origin
    {
        DEFAULT, YAML, RUNTIME
    }

    /**
     * A setting and its value when it was read.
     */
    public static final class Setting
    {
        private final String name;
        @Nullable
        private final Object value;
        @Nullable
        private final Object startValue;
        private final boolean isSetByUser;
        private final boolean canChange;

        private Setting(String name, @Nullable Object value, @Nullable Object startValue, boolean isSetByUser,
                        boolean canChange)
        {
            this.name = name;
            this.value = value;
            this.startValue = startValue;
            this.isSetByUser = isSetByUser;
            this.canChange = canChange;
        }

        public String name()
        {
            return name;
        }

        /** @return null for {@code min_free_space} when each data directory has a default of its own */
        @Nullable
        public Object value()
        {
            return value;
        }

        /** @return the value that the node started with */
        @Nullable
        public Object startValue()
        {
            return startValue;
        }

        public Origin origin()
        {
            if (!Objects.equals(value, startValue))
                return Origin.RUNTIME;
            return isSetByUser ? Origin.YAML : Origin.DEFAULT;
        }

        /** @return whether it can change while the node runs */
        public boolean canChange()
        {
            return canChange;
        }

        /** @return whether something reads it in this release */
        public boolean hasEffect()
        {
            return !WITHOUT_EFFECT.contains(name);
        }
    }

    /**
     * @return every setting, by name
     */
    public List<Setting> settings()
    {
        List<Setting> settings = new ArrayList<>();
        for (Map.Entry<String, Property> entry : new TreeMap<>(JsonIndexOptions.properties()).entrySet())
            settings.add(setting(entry.getKey(), entry.getValue()));
        return settings;
    }

    /**
     * @throws IllegalArgumentException when there is no such setting
     */
    public Setting setting(String name)
    {
        return setting(name, property(name));
    }

    /**
     * Changes a setting of this node until it stops.
     *
     * @param value as in {@code cassandra.yaml}
     * @return the setting before the change
     * @throws IllegalArgumentException when the setting cannot have the value, or cannot change on a running node
     */
    public Setting set(String name, String value)
    {
        Property property = changeable(name);
        JsonIndexOptions parsed = new JsonIndexOptions();
        Object converted;
        try
        {
            YamlConfigurationLoader.updateFromMap(Map.of(name, value), true, parsed);
            converted = property.get(parsed);
        }
        catch (RuntimeException e)
        {
            throw new IllegalArgumentException("json_index." + name + " cannot be '" + value + "': " +
                                               Throwables.getRootCause(e).getMessage());
        }
        if (converted == null)
            throw new IllegalArgumentException("json_index." + name + " needs a value");
        return change(property, converted);
    }

    /**
     * Puts back the value that the node started with.
     *
     * @return the setting before the change
     * @throws IllegalArgumentException when another setting that changed does not allow that value, or the setting
     * cannot change on a running node
     */
    public Setting reset(String name)
    {
        return change(changeable(name), config.json_index.startValue(name));
    }

    private synchronized Setting change(Property property, @Nullable Object value)
    {
        JsonIndexOptions options = config.json_index;
        JsonIndexOptions changed = options.copy();
        changed.set(property, value);
        try
        {
            changed.validateChange(property.getName(), options, config.native_transport_max_threads);
        }
        catch (ConfigurationException e)
        {
            throw new IllegalArgumentException(e.getMessage());
        }
        Setting before = setting(property.getName(), property);
        options.set(property, value);
        logger.info("json_index.{} changed from {} to {}", property.getName(), before.value(), value);
        return before;
    }

    private Setting setting(String name, Property property)
    {
        JsonIndexOptions options = config.json_index;
        return new Setting(name, property.get(options), options.startValue(name),
                           config.isSetByUser("json_index." + name), canChange(name));
    }

    private static Property changeable(String name)
    {
        Property property = property(name);
        if (!canChange(name))
            throw new IllegalArgumentException("json_index." + name + " is read at the start of the node: change it " +
                                               "in cassandra.yaml and restart the node");
        return property;
    }

    private static Property property(String name)
    {
        Property property = JsonIndexOptions.properties().get(name);
        if (property == null)
            throw new IllegalArgumentException("There is no setting json_index." + name);
        return property;
    }

    private static boolean canChange(String name)
    {
        try
        {
            return Modifier.isVolatile(JsonIndexOptions.class.getField(name).getModifiers());
        }
        catch (NoSuchFieldException e)
        {
            throw new AssertionError(e);
        }
    }
}
