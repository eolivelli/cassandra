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
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.common.collect.ImmutableMap;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.introspector.Property;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonIndexOptionsTest
{
    private static final Path DOCUMENT = Paths.get("docs", "json-index", "09-OPERATIONS.md");
    private static final Path YAML = Paths.get("conf", "cassandra.yaml");

    private static final long MIB = 1L << 20;
    private static final long GIB = 1L << 30;

    /** Documented settings that this release does not have. */
    private static final Pattern NOT_IN_THIS_RELEASE =
        Pattern.compile("generation_build_.*|search_(?!space$|merge_space$|max_moved$|move_after$|queue_timeout$|" +
                        "returning_node_after$|threads$|max_concurrent$|max_limit$|max_sort_words$|max_statements$).*|" +
                        "fetch_margin|fetch_min_time|" +
                        "aggregation_(?!timeout$|max_statements$|max_concurrent$|max_queued$).*|" +
                        "verify_max_rows|vector_.*");

    /** Its default is different for each data directory, so it has no value. */
    private static final String MIN_FREE_SPACE = "min_free_space";

    private static final Pattern QUOTED = Pattern.compile("`([^`]+)`");
    private static final Pattern LITERAL = Pattern.compile("([\\d,]+)( million)?(%| ?(?:KiB|MiB|GiB|ms|s|minutes?|hours?|days?))?");

    private static final Map<String, Long> UNITS = ImmutableMap.<String, Long>builder()
                                                               .put("%", 1L)
                                                               .put("KiB", 1L << 10)
                                                               .put("MiB", MIB)
                                                               .put("GiB", GIB)
                                                               .put("ms", 1L)
                                                               .put("s", 1000L)
                                                               .put("minute", 60_000L)
                                                               .put("hour", 3_600_000L)
                                                               .put("day", 86_400_000L)
                                                               .build();

    /** The defaults that are not a plain value in the document. */
    private static final Map<String, Default> DESCRIBED = new HashMap<>();

    static
    {
        // the text of the document, then the value on each node of NODES
        described("max_shards_per_node", "heap / 256 MB", 16, 124, 124);
        described("max_indexed_tables", "the lower of 32 and half of `queue_space` / 4 MiB (16 on a 4 GB heap)", 16, 32, 32);
        described("indexer_threads", "cores / 2, at least 2, at most 32", 4, 8, 32);
        described("commit_threads", "the larger of data directories × 2 and cores / 4, at most 16", 2, 4, 16);
        described("queue_space", "1/32 of the heap, at most 2 GiB", 128 * MIB, 992 * MIB, 992 * MIB);
        described("parse_space", "30/1024 of the heap, at least 120 MiB", 120 * MIB, 930 * MIB, 930 * MIB);
        described("refresh_queue_space", "1/128 of the heap", 32 * MIB, 248 * MIB, 248 * MIB);
        described("refresh_wait_delay_ms", "50, at most `refresh_interval_ms`", 50, 50, 50);
        described("build_queue_space", "1/32 of the heap", 128 * MIB, 992 * MIB, 992 * MIB);
        described("build_share", "20% of indexer time", 20, 20, 20);
        described("indexing_buffer_space", "1/16 of the heap", 256 * MIB, 1984 * MIB, 1984 * MIB);
        described("version_map_space", "1/64 of the heap", 64 * MIB, 496 * MIB, 496 * MIB);
        described("flush_wait_timeout", "30 s, at least 15 s", 30_000, 30_000, 30_000);
        described("merge_threads", "cores / 4, at least 2, at most 16", 2, 4, 16);
        described("merge_throughput", "per data directory: 400 MiB/s, or 100 MiB/s when `disk_optimization_strategy` is `spinning`", 400 * MIB, 400 * MIB, 400 * MIB);
        described("max_segment_size", "5 GiB; 1 GiB when the heap is below 8 GB", GIB, 5 * GIB, 5 * GIB);
        described("build_threads", "cores / 4, at least 2, at most 16", 2, 4, 16);
        described("bootstrap_index_wait", "0 (no wait)", 0, 0, 0);
        described("filter_max_concurrent", "half of `concurrent_reads`", 16, 16, 16);
        described("filter_read_space", "64 MiB, at most 1/256 of the heap", 16 * MIB, 64 * MIB, 64 * MIB);
        described("search_threads", "cores / 2, at least 2, at most 32", 4, 8, 32);
        described("search_max_concurrent", "2 × `search_threads`", 8, 16, 64);
        described("search_max_statements", "a quarter of `native_transport_max_threads` (32), at least 1", 32, 32, 32);
        described("aggregation_max_statements",
                  "8, at most an eighth of `native_transport_max_threads`, at least 1", 8, 8, 8);
        described("search_space", "1/32 of the heap", 128 * MIB, 992 * MIB, 992 * MIB);
        described("search_merge_space", "64 MiB, at most a quarter of `search_space`", 32 * MIB, 64 * MIB, 64 * MIB);
        DESCRIBED.put(MIN_FREE_SPACE, new Default("5% of the disk but at most 100 GiB, and never less than `max_segment_size` × `merge_threads`", null));
    }

    private static final List<JsonIndexOptions> NODES = List.of(defaults(4 * GIB, 8, 1),
                                                                defaults(31 * GIB, 16, 1),
                                                                defaults(31 * GIB, 128, 4));

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void settingsAreDocumentedWithTheirDefaults() throws Exception
    {
        Map<String, String> changes = new HashMap<>();
        Map<String, String> documented = documentedDefaults(changes);
        Map<String, Property> settings = settings();

        assertThat(settings.keySet()).isEqualTo(documented.keySet());

        for (Map.Entry<String, String> entry : documented.entrySet())
        {
            String name = entry.getKey();
            String text = entry.getValue();

            assertThat(changes.get(name)).as(name).isIn("restart", "runtime", "override");
            assertThat(Modifier.isVolatile(JsonIndexOptions.class.getField(name).getModifiers()))
            .as("%s can change at runtime", name).isEqualTo(!changes.get(name).equals("restart"));

            Default described = DESCRIBED.get(name);
            if (described != null)
                assertThat(text).as(name).isEqualTo(described.text);

            for (int i = 0; i < NODES.size(); i++)
            {
                Object actual = settings.get(name).get(NODES.get(i));
                if (name.equals(MIN_FREE_SPACE))
                    assertThat(actual).as(name).isNull();
                else if (text.equals("true") || text.equals("false"))
                    assertThat(actual).as(name).isEqualTo(Boolean.valueOf(text));
                else if (actual instanceof String)
                    assertThat(actual).as(name).isEqualTo(text.equals("no name") ? "" : text);
                else
                    assertThat(toLong(actual)).as(name).isEqualTo(described == null ? parse(name, text) : described.values[i]);
            }
        }
    }

    @Test
    public void yamlListsEverySettingCommentedOut() throws IOException
    {
        List<String> lines = Files.readAllLines(YAML);
        assertThat(lines).noneMatch(line -> line.startsWith("json_index"));

        int start = lines.indexOf("# json_index:");
        assertThat(start).as("start of the section").isNotNegative();

        lines.set(start, "json_index:");
        Pattern setting = Pattern.compile("  # (\\w+):( .+)?");
        Set<String> names = new TreeSet<>();
        for (int i = start + 1; !lines.get(i).isEmpty(); i++)
        {
            String line = lines.get(i);
            Matcher matcher = setting.matcher(line);
            if (matcher.matches())
            {
                assertThat(names.add(matcher.group(1))).as(line).isTrue();
                lines.set(i, line.replaceFirst("# ", ""));
            }
            else
            {
                assertThat(line).startsWith("  ##");
            }
        }
        assertThat(names).isEqualTo(settings().keySet());

        Path yaml = Files.write(temporaryFolder.newFile("cassandra.yaml").toPath(), lines);
        Config config = new YamlConfigurationLoader().loadConfig(yaml.toUri().toURL());
        JsonIndexOptions defaults = defaults(8 * GIB, 8, 1);
        for (Map.Entry<String, Property> entry : settings().entrySet())
        {
            String name = entry.getKey();
            assertThat(entry.getValue().get(config.json_index)).as(name).isEqualTo(entry.getValue().get(defaults));
            assertThat(config.isSetByUser("json_index." + name)).as(name).isEqualTo(!name.equals(MIN_FREE_SPACE));
        }
    }

    @Test
    public void settingsOfTheUserAreKnownAfterTheDefaults()
    {
        Map<String, Object> section = new HashMap<>();
        section.put("build_share", 20); // the default
        section.put("queue_space", "80MiB");
        section.put("parse_space", null);
        Config config = YamlConfigurationLoader.fromMap(ImmutableMap.of("json_index", section,
                                                                        "json_index.fetch_window", 64), Config.class);
        config.json_index.applyDefaults(config, 4 * GIB, 8);

        assertThat(config.isSetByUser("json_index.build_share")).isTrue();
        assertThat(config.isSetByUser("json_index.queue_space")).isTrue();
        assertThat(config.isSetByUser("json_index.fetch_window")).isTrue();
        assertThat(config.isSetByUser("json_index.parse_space")).isFalse();
        assertThat(config.isSetByUser("json_index.search_space")).isFalse();
        assertThat(config.isSetByUser("queue_space")).isFalse();
    }

    @Test
    public void defaultsAreAppliedAtStartup()
    {
        List<ILoggingEvent> events = logged(DatabaseDescriptor.class, DatabaseDescriptor::daemonInitialization);
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        assertThat(events).extracting(ILoggingEvent::getFormattedMessage).contains("JSON index settings: " + options);
        for (Map.Entry<String, Property> entry : settings().entrySet())
        {
            if (!entry.getKey().equals(MIN_FREE_SPACE))
                assertThat(entry.getValue().get(options)).as(entry.getKey()).isNotNull();
        }
    }

    @Test
    public void keysOfAReplacedSectionAreForgotten()
    {
        Config config = YamlConfigurationLoader.fromMap(ImmutableMap.of("json_index.fetch_window", 64,
                                                                        "json_index", ImmutableMap.of("build_share", 30)), Config.class);
        assertThat(config.json_index.fetch_window).isEqualTo(128);
        assertThat(config.isSetByUser("json_index.fetch_window")).isFalse();
        assertThat(config.isSetByUser("json_index.build_share")).isTrue();
    }

    @Test
    public void defaultsKeepConfiguredValues()
    {
        Config config = config(1);
        config.json_index.indexer_threads = 3;
        config.json_index.queue_space = new DataStorageSpec.LongBytesBound("80MiB");
        config.json_index.search_space = new DataStorageSpec.LongBytesBound("40MiB");
        config.json_index.applyDefaults(config, 31 * GIB, 16);

        assertThat(config.json_index.indexer_threads).isEqualTo(3);
        assertThat(config.json_index.queue_space.toBytes()).isEqualTo(80 * MIB);
        // these follow from the configured spaces
        assertThat(config.json_index.max_indexed_tables).isEqualTo(10);
        assertThat(config.json_index.search_merge_space.toBytes()).isEqualTo(10 * MIB);
    }

    @Test
    public void mergeThroughputOfSpinningDisks()
    {
        Config config = config(1);
        config.disk_optimization_strategy = Config.DiskOptimizationStrategy.spinning;
        config.json_index.applyDefaults(config, 31 * GIB, 16);
        assertThat(toLong(config.json_index.merge_throughput)).isEqualTo(100 * MIB);
    }

    @Test
    public void defaultsAreValidOnSmallNodes()
    {
        defaults(64 * MIB, 1, 1).validate();
    }

    @Test
    public void defaultsAreValidWithoutHeapLimit()
    {
        defaults(Long.MAX_VALUE, 8, 1).validate();
    }

    @Test
    public void lowMinFreeSpaceIsRaisedWithAWarning()
    {
        assertMinFreeSpace("3GiB", "3GiB");
        assertMinFreeSpace("3071MiB", "3GiB",
                           "json_index.min_free_space of 3071MiB is lower than max_segment_size * merge_threads, using 3221225472B");
    }

    private static void assertMinFreeSpace(String configured, String expected, String... warnings)
    {
        Config config = config(1);
        config.json_index.max_segment_size = new DataStorageSpec.LongBytesBound("1GiB");
        config.json_index.merge_threads = 3;
        config.json_index.min_free_space = new DataStorageSpec.LongBytesBound(configured);

        List<ILoggingEvent> events = logged(JsonIndexOptions.class, () -> config.json_index.applyDefaults(config, 4 * GIB, 8));
        config.json_index.validate();
        assertThat(config.json_index.min_free_space).isEqualTo(new DataStorageSpec.LongBytesBound(expected));
        assertThat(events).allMatch(event -> event.getLevel() == Level.WARN)
                          .extracting(ILoggingEvent::getFormattedMessage).containsExactly(warnings);
    }

    @Test
    public void statementsHoldHalfOfTheClientThreadsAtMost()
    {
        assertMaxStatements(128, null, null, 32, 8);
        assertMaxStatements(128, 56, 8, 56, 8);
        assertMaxStatements(128, 32, 32, 32, 32);
        assertMaxStatements(32, null, null, 8, 4);
        assertMaxStatements(4, null, null, 1, 1);
        assertMaxStatements(128, 100, null, 56, 8, "100 and aggregation_max_statements of 8", "56 and 8");
        assertMaxStatements(128, null, 60, 32, 16, "32 and aggregation_max_statements of 60", "32 and 16");
        // the node starts all the same
        assertMaxStatements(2, null, null, 1, 1, "1 and aggregation_max_statements of 1", "1 and 1");
        assertMaxStatements(1, 5, 5, 1, 1, "5 and aggregation_max_statements of 5", "1 and 1");
    }

    /**
     * @param warning the values before and after, none when they stay
     */
    private static void assertMaxStatements(int threads, Integer searches, Integer aggregations,
                                            int expectedSearches, int expectedAggregations, String... warning)
    {
        Config config = config(1);
        config.native_transport_max_threads = threads;
        config.json_index.search_max_statements = searches;
        config.json_index.aggregation_max_statements = aggregations;
        List<ILoggingEvent> events = logged(JsonIndexOptions.class,
                                            () -> config.json_index.applyDefaults(config, 4 * GIB, 8));
        config.json_index.validate();
        assertThat(config.json_index.search_max_statements).isEqualTo(expectedSearches);
        assertThat(config.json_index.aggregation_max_statements).isEqualTo(expectedAggregations);
        List<String> expected = warning.length == 0
                                ? List.of()
                                : List.of("json_index.search_max_statements of " + warning[0] + " are more than half " +
                                          "of native_transport_max_threads (" + threads + "), using " + warning[1]);
        assertThat(events).extracting(ILoggingEvent::getFormattedMessage).isEqualTo(expected);
    }

    private static List<ILoggingEvent> logged(Class<?> loggerClass, Runnable action)
    {
        Logger logger = (Logger) LoggerFactory.getLogger(loggerClass);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            action.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        return appender.list;
    }

    @Test
    public void toStringListsTheValues()
    {
        assertThat(new JsonIndexOptions().toString()).contains("allow_create=false").doesNotContain("null");
        assertThat(defaults(4 * GIB, 8, 1).toString()).contains("allow_create=false", "indexer_threads=4");
    }

    @Test
    public void invalidValuesAreRejected()
    {
        assertInvalid("admission_high_mark", 0, "json_index.admission_high_mark must be between 1 and 100, but was 0");
        assertInvalid("purge_max_clock_jump", "0s", "json_index.purge_max_clock_jump must be at least 1ms, but was 0s");
        assertInvalid("refresh_interval_ms", 5001, "json_index.refresh_max_interval_ms must be at least refresh_interval_ms (5001), but was 5000");
        assertInvalid("refresh_wait_delay_ms", 1001, "json_index.refresh_wait_delay_ms must be between 0 and 1000, but was 1001");
        assertInvalid("max_recheck_bytes", "0MiB", "json_index.max_recheck_bytes must be positive, but was 0MiB");
        assertInvalid("max_filter_patterns", 17, "json_index.max_filter_patterns must be between 1 and 16, but was 17");
        assertInvalid("max_pattern_bytes", 1001, "json_index.max_pattern_bytes must be between 1 and 1000, but was 1001");
        assertInvalid("max_pattern_terms", 999_999,
                      "json_index.max_pattern_terms must be between 1000000 and 100000000, but was 999999");
        assertInvalid("search_move_after", "0s", "json_index.search_move_after must be at least 1ms, but was 0s");
        assertInvalid("search_threads", 0, "json_index.search_threads must be at least 1, but was 0");
        assertInvalid("search_max_concurrent", 0, "json_index.search_max_concurrent must be at least 1, but was 0");
        assertInvalid("search_max_limit", 0, "json_index.search_max_limit must be at least 1, but was 0");
        assertInvalid("search_max_sort_words", 0,
                      "json_index.search_max_sort_words must be between 1 and 512, but was 0");
        assertInvalid("search_max_sort_words", 513,
                      "json_index.search_max_sort_words must be between 1 and 512, but was 513");
        assertInvalid("search_max_statements", 0, "json_index.search_max_statements must be at least 1, but was 0");
        assertInvalid("aggregation_timeout", "0s", "json_index.aggregation_timeout must be at least 1ms, but was 0s");
        assertInvalid("aggregation_max_statements", 0,
                      "json_index.aggregation_max_statements must be at least 1, but was 0");
        assertInvalid("aggregation_max_concurrent", 0,
                      "json_index.aggregation_max_concurrent must be at least 1, but was 0");
        assertInvalid("aggregation_max_queued", -1, "json_index.aggregation_max_queued must be at least 0, but was -1");
        assertInvalid("indexer_threads", 0, "json_index.indexer_threads must be at least 1, but was 0");
        assertInvalid("queue_space", "0MiB", "json_index.queue_space must be positive, but was 0MiB");
        assertInvalid("search_space", "63KiB", "json_index.search_space must be at least 64KiB, but was 63KiB");
        assertInvalid("flush_wait_timeout", "14s", "json_index.flush_wait_timeout must be at least 15s, but was 14s");
        assertInvalid("merge_throughput", "0MiB/s", "json_index.merge_throughput must be positive, but was 0MiB/s");
        assertInvalid("admission_high_mark", 101, "json_index.admission_high_mark must be between 1 and 100, but was 101");
        assertInvalid("max_merge_backlog_segments", 29, "json_index.max_merge_backlog_segments must be at least 30, but was 29");
        assertInvalid("deletes_percent_allowed", 4, "json_index.deletes_percent_allowed must be between 5 and 50, but was 4");
        assertInvalid("max_in_values", 1001, "json_index.max_in_values must be between 1 and 1000, but was 1001");
        assertInvalid("max_filter_properties", 101, "json_index.max_filter_properties must be between 1 and 100, but was 101");
        assertInvalid("max_filter_objects", 1001, "json_index.max_filter_objects must be between 1 and 1000, but was 1001");
        assertInvalid("gossip_status_max_bytes", 32768,
                      "json_index.gossip_status_max_bytes must be between 0 and 32767, but was 32768");
    }

    /** The settings only choose among the names that the index supports. */
    @Test
    public void namesOfAnalyzersThatAreNotSupportedAreRejected()
    {
        assertInvalidName("allowed_analyzers", "standard, thai", "thai", "english, estonian");
        assertInvalidName("allowed_tokenizers", "classic", "classic",
                          "edgeNGram, keyword, letter, nGram, standard, uax29UrlEmail, whitespace");
        assertInvalidName("allowed_token_filters", "lowercase, stop words, stop", "stop words", "stop, ");
        assertInvalidName("allowed_token_filters", "synonymGraph", "synonymGraph", "stop, ");
        assertInvalidName("allowed_char_filters", "htmlStrip", "htmlStrip", "cjkWidth, persian");

        started(Map.of("allowed_analyzers", "", "allowed_tokenizers", " EDGENGRAM ,, letter,",
                       "allowed_token_filters", "PorterStem,shingle", "allowed_char_filters", "cjkwidth")).validate();
    }

    private static void assertInvalidName(String setting, String list, String name, String supported)
    {
        assertThatThrownBy(() -> started(Map.of(setting, list)).validate())
        .isInstanceOf(ConfigurationException.class)
        .hasMessageStartingWith("json_index." + setting + " has the name '" + name + "', but a JSON index supports " +
                                "only ")
        .hasMessageContaining(supported);
    }

    private static JsonIndexOptions started(Map<String, Object> section)
    {
        Config config = YamlConfigurationLoader.fromMap(Map.of("json_index", section), Config.class);
        config.data_file_directories = new String[1];
        config.json_index.applyDefaults(config, 4 * GIB, 8);
        return config.json_index;
    }

    @Test
    public void delayOfTheWaitsFollowsTheRefreshInterval()
    {
        Config config = YamlConfigurationLoader.fromMap(ImmutableMap.of("json_index", ImmutableMap.of("refresh_interval_ms", 20)), Config.class);
        config.data_file_directories = new String[1];
        config.json_index.applyDefaults(config, 4 * GIB, 8);
        config.json_index.validate();
        assertThat(config.json_index.refresh_wait_delay_ms).isEqualTo(20);
    }

    private static void assertInvalid(String name, Object value, String message)
    {
        Config config = YamlConfigurationLoader.fromMap(ImmutableMap.of("json_index", ImmutableMap.of(name, value)), Config.class);
        config.data_file_directories = new String[1];
        config.json_index.applyDefaults(config, 4 * GIB, 8);
        assertThatThrownBy(() -> config.json_index.validate()).isInstanceOf(ConfigurationException.class)
                                                              .hasMessage(message);
    }

    /**
     * @param changes receives the text of the column "Change" of each setting
     * @return the text of the default of each node-wide setting of this release
     */
    private static Map<String, String> documentedDefaults(Map<String, String> changes) throws IOException
    {
        Map<String, String> defaults = new TreeMap<>();
        Set<String> later = new TreeSet<>();
        boolean inTable = false;
        for (String line : Files.readAllLines(DOCUMENT))
        {
            if (line.equals("| Setting | Default | Change | Notes |"))
                inTable = true;
            else if (!line.startsWith("|"))
                inTable = false;
            else if (inTable && line.startsWith("| `"))
            {
                String[] cells = line.split(" \\| ", 4);
                List<String> names = new ArrayList<>();
                Matcher matcher = QUOTED.matcher(cells[0]);
                while (matcher.find())
                    names.add(matcher.group(1));

                String[] texts = names.size() == 1 ? new String[]{ cells[1] }
                                                   : cells[1].split(cells[1].contains(";") ? "; " : ", ");
                assertThat(texts).as(line).hasSameSizeAs(names);
                for (int i = 0; i < texts.length; i++)
                {
                    if (NOT_IN_THIS_RELEASE.matcher(names.get(i)).matches())
                    {
                        later.add(names.get(i));
                        continue;
                    }
                    assertThat(defaults.put(names.get(i), texts[i])).as(names.get(i)).isNull();
                    changes.put(names.get(i), cells[2]);
                }
            }
        }
        assertThat(defaults).isNotEmpty();
        assertThat(later).isNotEmpty();
        assertThat(defaults.keySet()).containsAll(DESCRIBED.keySet());
        return defaults;
    }

    private static Map<String, Property> settings()
    {
        return new TreeMap<>(Properties.defaultLoader().getProperties(JsonIndexOptions.class));
    }

    private static Config config(int dataDirectories)
    {
        Config config = new Config();
        config.data_file_directories = new String[dataDirectories];
        return config;
    }

    private static JsonIndexOptions defaults(long heap, int cores, int dataDirectories)
    {
        Config config = config(dataDirectories);
        config.json_index.applyDefaults(config, heap, cores);
        return config.json_index;
    }

    /**
     * @return the number in the text, in bytes or milliseconds when it has a unit
     */
    private static long parse(String name, String text)
    {
        Matcher matcher = LITERAL.matcher(text);
        assertThat(matcher.matches()).as("default of %s: %s", name, text).isTrue();
        long value = Long.parseLong(matcher.group(1).replace(",", ""));
        if (matcher.group(2) != null)
            value *= 1_000_000;
        if (matcher.group(3) != null)
            value *= UNITS.get(matcher.group(3).trim().replaceAll("(?<=minute|hour|day)s$", ""));
        return value;
    }

    private static long toLong(Object value)
    {
        if (value instanceof DataStorageSpec.LongBytesBound)
            return ((DataStorageSpec.LongBytesBound) value).toBytes();
        if (value instanceof DataRateSpec)
            return (long) ((DataRateSpec) value).toBytesPerSecond();
        if (value instanceof DurationSpec)
            return ((DurationSpec) value).to(TimeUnit.MILLISECONDS);
        return ((Number) value).longValue();
    }

    private static void described(String name, String text, long... values)
    {
        DESCRIBED.put(name, new Default(text, values));
    }

    private static class Default
    {
        private final String text;
        private final long[] values;

        private Default(String text, long[] values)
        {
            this.text = text;
            this.values = values;
        }
    }
}
