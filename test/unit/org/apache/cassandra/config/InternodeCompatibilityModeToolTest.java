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

import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;

import static org.apache.cassandra.config.CassandraRelevantProperties.CONFIG_ALLOW_SYSTEM_PROPERTIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Offline tools (sstablescrub, sstableupgrade, sstablesplit, ...) reading a cassandra.yaml that says
 * {@code internode_compatibility_mode: DSE_6} do not speak the internode protocol, so for them the mode is
 * {@code NONE}, but they inherit its on-disk half: what they write stays readable by DSE 6. In a class of its own:
 * {@code toolInitialization} and the trie version of {@code BtiFormat} happen once per JVM.
 */
public class InternodeCompatibilityModeToolTest
{
    @Test
    public void toolsInheritTheOnDiskHalfOfDse6()
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CONFIG_ALLOW_SYSTEM_PROPERTIES, true)
                                                             .with("cassandra.settings.internode_compatibility_mode", "DSE_6",
                                                                   "cassandra.settings.uuid_sstable_identifiers_enabled", "true",
                                                                   // the daemon would refuse both; a tool does not check them
                                                                   "cassandra.settings.storage_compatibility_mode", "NONE",
                                                                   "cassandra.settings.paxos_variant", "v2"))
        {
            DatabaseDescriptor.toolInitialization();

            assertThat(DatabaseDescriptor.getInternodeCompatibilityMode()).isEqualTo(InternodeCompatibilityMode.NONE);
            assertThat(DatabaseDescriptor.isDse6CompatibilityMode()).isFalse();
            assertThat(TRIE_INDEX_FORMAT_VERSION.getString()).isEqualTo(InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION);
            assertThat(BtiFormat.getInstance().getLatestVersion().version).isEqualTo(InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION);
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version).isEqualTo(InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION);
            assertThat(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled()).isFalse();
            assertThat(DatabaseDescriptor.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v2);
        }
    }
}
