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

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code internode_compatibility_mode} setting: how it is read, and what {@code DSE_6} requires
 * and forces. The trie index format version of this JVM is whatever {@code BtiFormat} initialised
 * with; the tests only check the outcome that applies to it.
 */
public class InternodeCompatibilityModeTest
{
    private static String trieVersionOfThisJvm;
    private StorageCompatibilityMode storageModeBefore;
    private InternodeCompatibilityMode internodeModeBefore;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
        trieVersionOfThisJvm = BtiFormat.getInstance().getLatestVersion().version;
    }

    @Before
    public void save()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        internodeModeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        DatabaseDescriptor.setInternodeCompatibilityMode(internodeModeBefore);
    }

    private static Config dse6Config()
    {
        Config config = new Config();
        config.internode_compatibility_mode = InternodeCompatibilityMode.DSE_6;
        config.storage_compatibility_mode = StorageCompatibilityMode.HCD_1;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        return config;
    }

    @Test
    public void defaultIsNoneAndChangesNothing()
    {
        Config config = new Config();
        boolean uuidIds = config.uuid_sstable_identifiers_enabled;
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.applyInternodeCompatibilityMode(config);
        assertThat(DatabaseDescriptor.getInternodeCompatibilityMode()).isEqualTo(InternodeCompatibilityMode.NONE);
        assertThat(DatabaseDescriptor.isDse6CompatibilityMode()).isFalse();
        assertThat(config.uuid_sstable_identifiers_enabled).isEqualTo(uuidIds);
        assertThat(config.paxos_variant).isEqualTo(Config.PaxosVariant.v1);
    }

    @Test
    public void nullConfigMeansNone()
    {
        DatabaseDescriptor.applyInternodeCompatibilityMode(null);
        assertThat(DatabaseDescriptor.getInternodeCompatibilityMode()).isEqualTo(InternodeCompatibilityMode.NONE);
    }

    @Test
    public void dse6RequiresHcd1StorageMode()
    {
        for (StorageCompatibilityMode storage : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE, StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.CASSANDRA_4 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storage);
            assertThatThrownBy(() -> DatabaseDescriptor.applyInternodeCompatibilityMode(dse6Config()))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("requires storage_compatibility_mode HCD_1")
            .hasMessageContaining(storage.name());
            assertThat(DatabaseDescriptor.getInternodeCompatibilityMode()).isEqualTo(internodeModeBefore);
        }
    }

    @Test
    public void dse6RequiresBtiFormat()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        Config config = dse6Config();
        config.sstable.selected_format = "big";
        assertThatThrownBy(() -> DatabaseDescriptor.applyInternodeCompatibilityMode(config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("requires sstable.selected_format bti")
        .hasMessageContaining("big");
    }

    @Test
    public void dse6RequiresPaxosV1()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        Config config = dse6Config();
        config.paxos_variant = Config.PaxosVariant.v2;
        assertThatThrownBy(() -> DatabaseDescriptor.applyInternodeCompatibilityMode(config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("requires paxos_variant v1");
    }

    @Test
    public void dse6RefusesAnotherTrieVersionProperty()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "cc"))
        {
            assertThatThrownBy(() -> DatabaseDescriptor.applyInternodeCompatibilityMode(dse6Config()))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("requires trie index format version bb");
        }
    }

    @Test
    public void dse6WithMatchingSettings()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        Config config = dse6Config();
        config.uuid_sstable_identifiers_enabled = true;
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION))
        {
            DatabaseDescriptor.applyInternodeCompatibilityMode(config);
            assertThat(DatabaseDescriptor.isDse6CompatibilityMode()).isTrue();
            assertThat(DatabaseDescriptor.getInternodeCompatibilityMode()).isEqualTo(InternodeCompatibilityMode.DSE_6);
            // forced, not refused
            assertThat(config.uuid_sstable_identifiers_enabled).isFalse();

            if (InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION.equals(trieVersionOfThisJvm))
            {
                DatabaseDescriptor.verifyDse6SSTableFormat();
            }
            else
            {
                // the format of this JVM was initialised with another version: the property came too late and the node must say so
                assertThatThrownBy(DatabaseDescriptor::verifyDse6SSTableFormat)
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("already initialised with " + trieVersionOfThisJvm)
                .hasMessageContaining("-Dcassandra.trie_index_format_version=bb");
            }
        }
    }

    @Test
    public void formatVerificationIsSilentInNoneMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        DatabaseDescriptor.verifyDse6SSTableFormat();
    }

    @Test
    public void propertyOverridesYaml()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        Config config = dse6Config();
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE, "NONE"))
        {
            DatabaseDescriptor.applyInternodeCompatibilityMode(config);
            assertThat(DatabaseDescriptor.getInternodeCompatibilityMode()).isEqualTo(InternodeCompatibilityMode.NONE);
            // and the DSE_6 requirements are not enforced when the property says NONE
            config.paxos_variant = Config.PaxosVariant.v2;
            DatabaseDescriptor.applyInternodeCompatibilityMode(config);
            assertThat(DatabaseDescriptor.isDse6CompatibilityMode()).isFalse();
        }
    }

    @Test
    public void propertyCanRequestDse6()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        Config config = new Config();
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE, "DSE_6"))
        {
            // the requirements apply to the property route too: storage mode NONE is refused
            assertThatThrownBy(() -> DatabaseDescriptor.applyInternodeCompatibilityMode(config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("requires storage_compatibility_mode HCD_1");
        }
    }
}
