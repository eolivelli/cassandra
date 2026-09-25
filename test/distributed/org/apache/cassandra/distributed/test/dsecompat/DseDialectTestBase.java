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

package org.apache.cassandra.distributed.test.dsecompat;

import java.lang.reflect.Field;
import java.util.Set;
import java.util.function.Predicate;

import com.google.common.collect.ImmutableSet;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.distributed.api.ICluster;
import org.apache.cassandra.distributed.api.IInstance;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.impl.AbstractCluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.upgrade.UpgradeTestBase;

/**
 * In-JVM harness for the DSE 6 compatibility mode without any DSE binary.
 * <p>
 * HCD 1.2 (the 4.0 line, branch {@code hcd-1.2.3}) still speaks the pre-4.0 internode dialect DSE uses
 * with non-DSE peers: started with {@code -Dds.current_messaging_version=11} it sends the plain pre-4.0
 * handshake at version 11 and serializes every message in the Cassandra 3.0.14 layout, and started with
 * {@code -Dcassandra.trie_index_format_version=bb} it writes DSE's own sstable version. A cluster of such
 * nodes stands in for a DSE cluster for the handshake at version 11, the 3.0-layout messages and the on-disk
 * formats. It does not stand in for DSE's gossip: HCD 1.2 exchanges its own 4.0 application-state ordinals at
 * version 11 without translation (DSE's differ from ordinal 15 on), and it has none of DSE's handshake flags,
 * gossip JSON or schema-compatibility rules. Those are covered by unit tests against captured DSE bytes and by the
 * lab with real DSE.
 * <p>
 * Tests extend this class and build a {@link TestCase} with {@link #dse6TestCase(int)}: every node starts
 * as HCD 1.2 at version 11, and the nodes selected for upgrade are restarted as this software with
 * {@code internode_compatibility_mode: DSE_6}. The HCD 1.2 dtest jar is built by
 * {@code test/bin/build-hcd12-dtest-jar.sh} into {@code build/dtest-4.0.11.0.jar}, and the upgraded nodes run
 * from the dtest jar of this build ({@code ant dtest-jar}, rebuilt by the {@code test-jvm-dtest-dse} target;
 * with {@code test-jvm-dtest-some} rebuild it by hand after every product change, or the test runs stale code).
 * Without either jar the tests fail with "No … versions found".
 */
public abstract class DseDialectTestBase extends UpgradeTestBase
{
    /** The messaging version DSE uses with non-DSE peers, and HCD 1.2 is forced to here. */
    public static final int DSE_DIALECT = 11;

    private static final String MESSAGING_SERVICE = "org.apache.cassandra.net.MessagingService";
    private static final String HCD12_TRIE_FORMAT = "org.apache.cassandra.io.sstable.format.trieindex.TrieIndexFormat";
    /** Present only on the 4.0 line: how the initializer recognises an HCD 1.2 instance. */
    private static final String HCD12_MARKER_FIELD = "SUPPORTED_DSE_VERSION";

    /**
     * The native-library classes are shared between the instance class loaders of this build (one JNA registration
     * for the JVM), but HCD 1.2's {@code NativeLibrary} facade expects the 4.0-line shape of that interface: each
     * instance loads its own copies here.
     */
    private static final Set<String> ISOLATED_CLASSES = ImmutableSet.of("org.apache.cassandra.utils.NativeLibraryWrapper",
                                                                        "org.apache.cassandra.utils.NativeLibraryLinux",
                                                                        "org.apache.cassandra.utils.NativeLibraryDarwin",
                                                                        "org.apache.cassandra.utils.NativeLibraryWindows");
    /** Built lazily: touching {@code AbstractCluster} from a static initializer changes the class-initialisation order of the test JVM. */
    private static Predicate<String> sharedClasses()
    {
        Predicate<String> defaults = AbstractCluster.SHARED_PREDICATE;
        return name -> !ISOLATED_CLASSES.contains(name) && defaults.test(name);
    }

    /** A test case whose nodes start as HCD 1.2 at version 11 and are upgraded to this software in {@code DSE_6} mode. */
    protected static TestCase dse6TestCase(int nodes)
    {
        return new TestCase()
               .nodes(nodes)
               .singleUpgradeToCurrentFrom(v40)
               // the in-JVM defaults of this build include keys HCD 1.2 does not know; its yaml loader must ignore them
               // (with the check on, the node exits with the "wrong configuration" code before logging anything).
               // HCD 1.2 names sstables with UUIDs by default; DSE, and this software in DSE_6 mode, use numeric generations.
               .withConfig(config -> config.set(Constants.KEY_DTEST_API_CONFIG_CHECK, false)
                                           .set("enable_uuid_sstable_identifiers", false))
               .withBuilder(builder -> builder.withInstanceInitializer(DseDialectTestBase::initializeInstance)
                                              .withSharedClasses(sharedClasses()))
               .runBeforeNodeRestart((cluster, node) -> configureDse6(cluster.get(node).config()));
    }

    /** The configuration a former DSE node is started with. */
    protected static void configureDse6(IInstanceConfig config)
    {
        config.set("internode_compatibility_mode", InternodeCompatibilityMode.DSE_6.name())
              .set("storage_compatibility_mode", "HCD_1")
              .set("uuid_sstable_identifiers_enabled", false)
              .set("paxos_variant", "v1");
    }

    /**
     * Runs in every instance class loader before the instance starts. For an HCD 1.2 instance it pins the
     * messaging version to 11 and the trie sstable version to {@code bb} by initialising the two classes that
     * read those properties while the properties are set (the same trick as {@code StreamingTest}); for an
     * instance of this software it does nothing, the {@code DSE_6} mode sets the trie version itself.
     */
    static void initializeInstance(ClassLoader classLoader, int node)
    {
        try
        {
            Class<?> messagingService = Class.forName(MESSAGING_SERVICE, false, classLoader);
            if (!hasDeclaredField(messagingService, HCD12_MARKER_FIELD))
                return;
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION, DSE_DIALECT)
                                                                 .set(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION,
                                                                      InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION))
            {
                int version = Class.forName(MESSAGING_SERVICE, true, classLoader).getField("current_version").getInt(null);
                if (version != DSE_DIALECT)
                    throw new IllegalStateException("HCD 1.2 instance " + node + " initialised with messaging version " + version + " instead of " + DSE_DIALECT);
                Class.forName(HCD12_TRIE_FORMAT, true, classLoader);
            }
        }
        catch (ReflectiveOperationException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static boolean hasDeclaredField(Class<?> clazz, String name)
    {
        for (Field field : clazz.getDeclaredFields())
            if (field.getName().equals(name))
                return true;
        return false;
    }

    /** {@code nodetool compatstatus} of a node of this software, asserted successful. */
    protected static String compatStatus(ICluster<? extends IInstance> cluster, int node)
    {
        NodeToolResult result = cluster.get(node).nodetoolResult("compatstatus");
        result.asserts().success();
        return result.getStdout();
    }
}
