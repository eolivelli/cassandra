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

package org.apache.cassandra.schema;

import java.nio.file.Paths;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.config.YamlConfigurationLoader;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The default memtable of the shipped {@code conf/cassandra.yaml} (not the {@code test/conf} one the other tests read)
 * is pinned to {@code TrieMemtableStage2}, as HCD 2.0's docker images and tarball pin it, and not to the latest
 * {@code TrieMemtable}: a merge of the upstream file, which selects {@code skiplist}, must keep the pin.
 */
public class DefaultMemtableConfigurationTest
{
    @BeforeClass
    public static void setUp()
    {
        // MemtableParams reads the memtable configurations of the node when it initialises
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void shippedDefaultMemtableIsTrieMemtableStage2() throws Exception
    {
        Config config = new YamlConfigurationLoader().loadConfig(Paths.get("conf", "cassandra.yaml").toUri().toURL());
        assertThat(config.memtable.configurations.get("default").inherits).isEqualTo("trie_stage2");

        // the default resolved through its inheritance, as the node resolves it
        Map<String, ParameterizedClass> definitions = MemtableParams.expandDefinitions(config.memtable.configurations);
        assertThat(definitions.get("default").class_name).isEqualTo("TrieMemtableStage2");
    }
}
