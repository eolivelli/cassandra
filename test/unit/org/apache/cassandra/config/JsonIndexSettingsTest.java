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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.config.JsonIndexSettings.Origin;
import org.apache.cassandra.config.JsonIndexSettings.Setting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonIndexSettingsTest
{
    private static final long GIB = 1L << 30;

    private final Config config = started(ImmutableMap.of("build_share", 30, "fetch_window", 128,
                                                          "min_free_space", "1024GiB"));
    private final JsonIndexSettings settings = new JsonIndexSettings(config);

    private static Config started(ImmutableMap<String, Object> section)
    {
        Config config = YamlConfigurationLoader.fromMap(ImmutableMap.of("json_index", section), Config.class);
        config.data_file_directories = new String[1];
        config.native_transport_max_threads = 128;
        config.json_index.applyDefaults(config, 4 * GIB, 8);
        config.json_index.validate();
        config.json_index.keepStartValues();
        return config;
    }

    private void assertSetting(String name, Object value, Origin origin)
    {
        Setting setting = settings.setting(name);
        assertThat(setting.name()).isEqualTo(name);
        assertThat(setting.value()).as(name).isEqualTo(value);
        assertThat(setting.origin()).as(name).isEqualTo(origin);
    }

    private void assertRefused(String name, String value, String... message)
    {
        Object before = settings.setting(name).value();
        assertThatThrownBy(() -> settings.set(name, value)).isInstanceOf(IllegalArgumentException.class)
                                                           .hasMessageContainingAll(message);
        assertThat(settings.setting(name).value()).isEqualTo(before);
    }

    @Test
    public void testSetAndResetKnowWhereAValueComesFrom()
    {
        assertSetting("build_share", 30, Origin.YAML);
        // the yaml gives the default
        assertSetting("fetch_window", 128, Origin.YAML);
        assertSetting("refresh_share", 10, Origin.DEFAULT);

        assertThat(settings.set("build_share", "40").value()).isEqualTo(30);
        assertSetting("build_share", 40, Origin.RUNTIME);
        assertThat(config.json_index.build_share).isEqualTo(40);
        settings.set("build_share", "50");
        settings.set("refresh_share", "11");
        assertSetting("refresh_share", 11, Origin.RUNTIME);

        assertThat(settings.reset("build_share").value()).isEqualTo(50);
        assertSetting("build_share", 30, Origin.YAML);
        settings.reset("refresh_share");
        assertSetting("refresh_share", 10, Origin.DEFAULT);
        assertThat(config.json_index.refresh_share).isEqualTo(10);
    }

    /** Every type, written as in the yaml. */
    @Test
    public void testValuesAreReadAsInTheYaml()
    {
        settings.set("skip_validation", "true");
        assertThat(config.json_index.skip_validation).isTrue();
        settings.set("max_docs_visited", "5000000000");
        assertThat(config.json_index.max_docs_visited).isEqualTo(5_000_000_000L);
        settings.set("search_max_statements", "20");
        assertThat(config.json_index.search_max_statements).isEqualTo(20);
        settings.set("shard_target_size", "32GiB");
        assertThat(config.json_index.shard_target_size.toBytes()).isEqualTo(32 * GIB);
        settings.set("flush_wait_timeout", "1m");
        assertThat(config.json_index.flush_wait_timeout.toMilliseconds()).isEqualTo(60_000);
        settings.set("index_gc_grace", "1h");
        assertThat(config.json_index.index_gc_grace.toSeconds()).isEqualTo(3600);
        settings.set("merge_throughput", "100MiB/s");
        assertThat(config.json_index.merge_throughput.toBytesPerSecond()).isEqualTo(100 << 20);
    }

    @Test
    public void testEverySettingThatChangesAtRuntimeIsSetAndReset()
    {
        int changed = 0;
        for (Setting setting : settings.settings())
        {
            if (!setting.canChange())
                continue;
            changed++;
            settings.set(setting.name(), setting.value().toString());
            assertThat(settings.setting(setting.name()).value()).isEqualTo(setting.value());
            assertThat(settings.reset(setting.name()).value()).isEqualTo(setting.value());
        }
        assertThat(changed).isGreaterThan(60);
    }

    @Test
    public void testRefusals()
    {
        assertThatThrownBy(() -> settings.set("no_such_thing", "1"))
        .isInstanceOf(IllegalArgumentException.class).hasMessage("There is no setting json_index.no_such_thing");
        assertThatThrownBy(() -> settings.reset("no_such_thing")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> settings.setting("no_such_thing")).isInstanceOf(IllegalArgumentException.class);

        assertRefused("queue_space", "1GiB", "json_index.queue_space is read at the start of the node", "restart");
        assertThatThrownBy(() -> settings.reset("queue_space")).isInstanceOf(IllegalArgumentException.class)
                                                               .hasMessageContaining("is read at the start");

        assertRefused("build_share", "many", "json_index.build_share cannot be 'many'");
        assertRefused("build_share", "", "json_index.build_share");
        assertRefused("search_max_statements", "", "json_index.search_max_statements");
        assertRefused("build_share", "99999999999", "json_index.build_share cannot be '99999999999'");
        assertRefused("skip_validation", "perhaps", "json_index.skip_validation");
        assertRefused("skip_validation", "", "json_index.skip_validation");
        assertRefused("shard_target_size", "64", "json_index.shard_target_size cannot be '64'");
        for (String words : new String[]{ "0", "513" })
            assertRefused("search_max_sort_words", words,
                          "json_index.search_max_sort_words must be between 1 and 512, but was " + words);
        assertRefused("build_share", "101", "json_index.build_share must be between 0 and 100, but was 101");
    }

    @Test
    public void testNamesOfAnalyzers()
    {
        assertRefused("allowed_token_filters", "stop, hunspellStem",
                      "json_index.allowed_token_filters has the name 'hunspellStem'");
        settings.set("allowed_token_filters", "stop, nGram");
        assertSetting("allowed_token_filters", "stop, nGram", Origin.RUNTIME);
        settings.set("allowed_analyzers", "");
        assertSetting("allowed_analyzers", "", Origin.RUNTIME);
        settings.reset("allowed_analyzers");
        assertThat(config.json_index.allowed_analyzers).startsWith("standard, ");
    }

    @Test
    public void testAChangeIsCheckedAgainstTheOtherSettings()
    {
        assertRefused("refresh_interval_ms", "6000",
                      "refresh_max_interval_ms must be at least refresh_interval_ms (6000)");
        settings.set("refresh_max_interval_ms", "8000");
        settings.set("refresh_interval_ms", "6000");
        assertThatThrownBy(() -> settings.reset("refresh_max_interval_ms"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least refresh_interval_ms (6000)");
        assertSetting("refresh_max_interval_ms", 8000, Origin.RUNTIME);
        settings.reset("refresh_interval_ms");
        settings.reset("refresh_max_interval_ms");
        assertSetting("refresh_max_interval_ms", 5000, Origin.DEFAULT);
    }

    /** The start of a node lowers them instead. */
    @Test
    public void testStatementsThatWouldHoldTooManyThreads()
    {
        settings.set("search_max_statements", "56");
        assertRefused("search_max_statements", "57", "at most half of native_transport_max_threads (128)", "57 and 8");
        assertRefused("aggregation_max_statements", "9", "56 and 9");

        // the threads can change too: a lower number is a step in the right direction
        config.native_transport_max_threads = 32;
        settings.set("search_max_statements", "40");
        settings.set("build_share", "31");
        assertRefused("search_max_statements", "41", "native_transport_max_threads (32)");
    }

    /** The start of a node raises it instead. */
    @Test
    public void testFreeSpaceBelowTheMerges()
    {
        // two threads and segments of 1 GiB
        assertRefused("min_free_space", "2047MiB", "json_index.min_free_space must be at least max_segment_size * " +
                                                   "merge_threads", "but was 2047MiB");
        settings.set("min_free_space", "2GiB");
        settings.reset("min_free_space");
        assertSetting("min_free_space", new DataStorageSpec.LongBytesBound("1024GiB"), Origin.YAML);

        JsonIndexSettings unset = new JsonIndexSettings(started(ImmutableMap.of()));
        assertThat(unset.setting("min_free_space").value()).isNull();
        unset.set("min_free_space", "2GiB");
        assertThat(unset.setting("min_free_space").origin()).isEqualTo(Origin.RUNTIME);
        unset.reset("min_free_space");
        assertThat(unset.setting("min_free_space").value()).isNull();
        assertThat(unset.setting("min_free_space").origin()).isEqualTo(Origin.DEFAULT);
    }

    /** The first use of one of the others in the code must remove it from the set. */
    @Test
    public void testSettingsWithoutEffectAreThoseThatNothingReads() throws IOException
    {
        List<String> sources = new ArrayList<>();
        try (Stream<Path> files = Files.walk(Paths.get("src", "java", "org", "apache", "cassandra")))
        {
            for (Path file : (Iterable<Path>) files::iterator)
            {
                if (file.toString().endsWith(".java") && !file.endsWith("JsonIndexOptions.java"))
                    sources.add(Files.readString(file, StandardCharsets.UTF_8));
            }
        }
        assertThat(sources).isNotEmpty();
        Set<String> unread = new TreeSet<>();
        for (Setting setting : settings.settings())
        {
            Pattern use = Pattern.compile("\\." + setting.name() + "\\b");
            boolean isRead = false;
            for (String source : sources)
                isRead |= source.contains(setting.name()) && use.matcher(source).find();
            if (!isRead)
                unread.add(setting.name());
        }
        assertThat(JsonIndexSettings.WITHOUT_EFFECT).containsExactlyInAnyOrderElementsOf(unread);
        assertThat(settings.setting("purge_interval").hasEffect()).isFalse();
        assertThat(settings.setting("build_share").hasEffect()).isTrue();
    }
}
