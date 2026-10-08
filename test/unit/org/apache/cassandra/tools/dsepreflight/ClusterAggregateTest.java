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

package org.apache.cassandra.tools.dsepreflight;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.fasterxml.jackson.core.type.TypeReference;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The aggregate mode of the preflight inspection ({@code --aggregate}): on reports of fixture nodes produced by the tool
 * itself, and on reports built here, one per rule of the cluster-wide check.
 */
public class ClusterAggregateTest
{
    private static final String RELEASE = "4.0.0.6865";
    private static final String SCHEMA = "78b1789d-6787-353b-9443-b33b3c0d7120";

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void initialise()
    {
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "bb"))
        {
            DatabaseDescriptor.clientInitialization();
        }
    }

    /** The result of {@code dsepreflight --aggregate <directory> --json <file>}. */
    private static final class Aggregate
    {
        final int exitCode;
        final String out;
        final Map<String, Object> json;

        Aggregate(int exitCode, String out, Map<String, Object> json)
        {
            this.exitCode = exitCode;
            this.out = out;
            this.json = json;
        }

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> findings()
        {
            return (List<Map<String, Object>>) json.get("findings");
        }

        Set<String> codes(String severity)
        {
            return findings().stream().filter(f -> severity.equals(f.get("severity"))).map(f -> (String) f.get("code")).collect(Collectors.toSet());
        }

        String messages(String code)
        {
            return findings().stream().filter(f -> code.equals(f.get("code"))).map(f -> (String) f.get("message")).collect(Collectors.joining("\n"));
        }
    }

    private Aggregate aggregate(Path directory) throws IOException
    {
        return aggregate(directory, temporaryFolder.newFolder().toPath().resolve("aggregate.json"));
    }

    private static Aggregate aggregate(Path directory, Path json) throws IOException
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream stream = new PrintStream(out, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(new String[]{ "--aggregate", directory.toString(), "--json", json.toString() }, stream, stream);
        }
        Map<String, Object> parsed = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(json), new TypeReference<Map<String, Object>>() {});
        return new Aggregate(exitCode, out.toString(StandardCharsets.UTF_8), parsed);
    }

    // ---- reports of the fixture nodes ----

    @Test
    public void reportsOfTheLabNodesAgreeOnceTheyDescribeTheSameCluster() throws IOException
    {
        Path reports = temporaryFolder.newFolder("reports").toPath();
        DseNodeFixture first = DseNodeFixture.create(temporaryFolder.newFolder().toPath());
        DseNodeFixture second = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        assertThat(DsePreflightTest.run(reports.resolve("node2.json"), second.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(DsePreflightTest.run(reports.resolve("node1.json"), first.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);

        // node 1's files were taken a week before node 2's: another schema version, and node 3 still on DSE
        Aggregate stale = aggregate(reports);
        assertThat(stale.exitCode).as(stale.out).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(stale.codes("BLOCKING")).containsExactlyInAnyOrder("SCHEMA_DISAGREEMENT", "MISSING_REPORT");
        assertThat(stale.messages("MISSING_REPORT")).contains("192.168.57.13 (host id ed39c7b2-7f97-4a0a-91fc-71398afe1d12) listed by [192.168.57.11]");
        assertThat(stale.messages("UPGRADED_PEERS")).contains("192.168.57.13");

        // node 1 as it would be after node 3's upgrade, at node 2's schema version
        NodeReport secondReport = ClusterAggregate.READER.readValue(Files.readAllBytes(reports.resolve("node2.json")));
        first.editLocal(local -> local.put("schema_version", uuidAsDseWritesIt(secondReport.node.schemaVersion)));
        first.editPeers(peers -> peers.forEach(peer -> {
            if (secondReport.peers.stream().anyMatch(p -> p.upgraded && p.hostId.equals(hostId(peer))))
                peer.put("release_version", "5.0.7.0-SNAPSHOT");
            else
                peer.put("schema_version", uuidAsDseWritesIt(secondReport.node.schemaVersion));
        }));
        assertThat(DsePreflightTest.run(reports.resolve("node1.json"), first.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        Aggregate ready = aggregate(reports);
        assertThat(ready.exitCode).as(ready.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(ready.json).containsEntry("result", NodeReport.READY).containsEntry("reports_read", 2);
        assertThat(ready.codes("BLOCKING")).isEmpty();
        assertThat(ready.messages("UPGRADED_PEERS")).contains("192.168.57.13");
        assertThat(ready.out).contains("Result: READY").contains("AUTH_CONFIG_CHANGE: 192.168.57.11, 192.168.57.12");
    }

    /** A UUID as DSE writes it in its nodes files: an array of two longs. */
    private static List<Long> uuidAsDseWritesIt(String uuid)
    {
        UUID parsed = UUID.fromString(uuid);
        return List.of(parsed.getMostSignificantBits(), parsed.getLeastSignificantBits());
    }

    private static String hostId(Map<String, Object> entry)
    {
        List<?> parts = (List<?>) entry.get("host_id");
        return new UUID(((Number) parts.get(0)).longValue(), ((Number) parts.get(1)).longValue()).toString();
    }

    // ---- one rule at a time ----

    @Test
    public void aClusterOfReadyNodesThatListEachOtherIsReady() throws IOException
    {
        Path reports = cluster(3);
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).as(aggregate.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.json).containsEntry("reports_read", 3);
    }

    @Test
    public void aBlockedNodeBlocksTheCluster() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node2.json"), report -> {
            report.result = NodeReport.BLOCKED;
            report.findings.add(Finding.blocking("SEARCH_INDEX", "DSE Search indexes: ks.t.i", "drop it"));
        });
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.messages("NODE_BLOCKED")).contains("10.0.0.2 [SEARCH_INDEX]");
    }

    @Test
    public void releasesSchemaVersionsAndClusterNamesMustAgree() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> report.node.releaseVersion = "4.0.0.6926");
        rewrite(reports.resolve("node2.json"), report -> report.node.schemaVersion = "42be62c3-6cac-39ac-8412-42c8cbd3485c");
        rewrite(reports.resolve("node3.json"), report -> report.node.clusterName = "other");
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.codes("BLOCKING")).containsExactlyInAnyOrder("MIXED_RELEASES", "SCHEMA_DISAGREEMENT", "CLUSTER_NAMES");
        assertThat(aggregate.messages("MIXED_RELEASES")).contains("4.0.0.6926 on 10.0.0.1").contains(RELEASE + " on 10.0.0.2, 10.0.0.3");
    }

    @Test
    public void everyDsePeerNeedsAReportButUpgradedOnesDoNot() throws IOException
    {
        Path reports = cluster(3);
        Files.delete(reports.resolve("node3.json"));
        Aggregate missing = aggregate(reports);
        assertThat(missing.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(missing.messages("MISSING_REPORT")).contains("10.0.0.3 (host id 00000000-0000-0000-0000-000000000003) listed by [10.0.0.1, 10.0.0.2]");

        for (String file : List.of("node1.json", "node2.json"))
            rewrite(reports.resolve(file), report -> report.peers.stream().filter(p -> "10.0.0.3".equals(p.address)).forEach(p -> {
                p.upgraded = true;
                p.releaseVersion = "5.0.7.0";
            }));
        Aggregate upgraded = aggregate(reports);
        assertThat(upgraded.exitCode).as(upgraded.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(upgraded.messages("UPGRADED_PEERS")).contains("10.0.0.3");
    }

    @Test
    public void reportsThatCannotBeUsedBlock() throws IOException
    {
        Path reports = cluster(2);
        Files.copy(reports.resolve("node1.json"), reports.resolve("node1-again.json"));
        Files.write(reports.resolve("broken.json"), "{ not json".getBytes(StandardCharsets.UTF_8));
        Files.write(reports.resolve("other-tool.json"), "{\"tool\": \"something else\"}".getBytes(StandardCharsets.UTF_8));
        rewrite(reports.resolve("node2.json"), report -> report.formatVersion = NodeReport.FORMAT_VERSION + 1);
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.codes("BLOCKING")).contains("UNREADABLE_REPORT", "DUPLICATE_REPORT", "MISSING_REPORT");
        assertThat(aggregate.messages("UNREADABLE_REPORT")).contains("broken.json").contains("other-tool.json (not a report of dsepreflight)")
                                                          .contains("node2.json (report format " + (NodeReport.FORMAT_VERSION + 1));
        assertThat(aggregate.messages("DUPLICATE_REPORT")).contains("00000000-0000-0000-0000-000000000001");

        Aggregate empty = aggregate(temporaryFolder.newFolder().toPath());
        assertThat(empty.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(empty.codes("BLOCKING")).containsExactly("NO_REPORT");
    }

    @Test
    public void reportsOfDifferentBuildsBlockAndAggregateReportsAreSkipped() throws IOException
    {
        Path reports = cluster(2);
        rewrite(reports.resolve("node1.json"), report -> report.softwareVersion = "0.0.1-a");
        rewrite(reports.resolve("node2.json"), report -> report.softwareVersion = "0.0.2-b");
        // the aggregate report written into the directory of the node reports is skipped by the next run
        Aggregate first = aggregate(reports, reports.resolve("aggregate.json"));
        assertThat(first.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(first.messages("MIXED_TOOL_BUILDS")).contains("0.0.1-a on 10.0.0.1").contains("0.0.2-b on 10.0.0.2")
                                                       .contains("; this aggregate runs the build " + FBUtilities.getReleaseVersionString());
        assertThat(first.json).containsEntry("kind", NodeReport.AGGREGATE);
        Aggregate second = aggregate(reports, reports.resolve("aggregate.json"));
        assertThat(second.codes("BLOCKING")).containsExactly("MIXED_TOOL_BUILDS");
        assertThat(second.messages("AGGREGATE_REPORT_SKIPPED")).contains("aggregate.json");
        assertThat(second.json).containsEntry("reports_read", 2);

        // the aggregating build among the builds of the reports: not named again
        rewrite(reports.resolve("node2.json"), report -> report.softwareVersion = FBUtilities.getReleaseVersionString());
        Aggregate third = aggregate(reports);
        assertThat(third.messages("MIXED_TOOL_BUILDS")).contains("0.0.1-a on 10.0.0.1").doesNotContain("this aggregate runs the build");
    }

    /**
     * INTERNODE_TLS: DSE nodes that differ in internode_encryption (absent: none; case ignored) or, with encryption, in
     * ssl_storage_port (absent: 7001) are named; without encryption the port is not compared.
     */
    @Test
    public void internodeTlsSettingsMustAgree() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> {
            report.upgradePath.settings.put("server_encryption_options.internode_encryption", "none");
            report.upgradePath.settings.put("ssl_storage_port", "7001");
        });
        // the note a node report adds to a port DSE's cassandra.yaml does not set is not a difference
        rewrite(reports.resolve("node2.json"), report -> report.upgradePath.settings.put("ssl_storage_port", "7001 (DSE's cassandra.yaml sets none: the default of both products)"));
        // without encryption ssl_storage_port is not used, so it may differ
        rewrite(reports.resolve("node3.json"), report -> report.upgradePath.settings.put("ssl_storage_port", "7011"));
        Aggregate agreeing = aggregate(reports);
        assertThat(agreeing.exitCode).as(agreeing.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(agreeing.codes("WARNING")).doesNotContain("INTERNODE_TLS");

        // the same mode written in another case
        for (String file : List.of("node1.json", "node2.json", "node3.json"))
            rewrite(reports.resolve(file), report -> report.upgradePath.settings.put("ssl_storage_port", "7001"));
        rewrite(reports.resolve("node1.json"), report -> report.upgradePath.settings.put("server_encryption_options.internode_encryption", "ALL"));
        rewrite(reports.resolve("node2.json"), report -> report.upgradePath.settings.put("server_encryption_options.internode_encryption", "all"));
        rewrite(reports.resolve("node3.json"), report -> report.upgradePath.settings.put("server_encryption_options.internode_encryption", " all"));
        assertThat(aggregate(reports).codes("WARNING")).doesNotContain("INTERNODE_TLS");
        rewrite(reports.resolve("node1.json"), report -> report.upgradePath.settings.put("server_encryption_options.internode_encryption", "none"));

        rewrite(reports.resolve("node2.json"), report -> report.upgradePath.settings.put("server_encryption_options.internode_encryption", "all"));
        rewrite(reports.resolve("node3.json"), report -> {
            report.upgradePath.settings.put("server_encryption_options.internode_encryption", "all");
            report.upgradePath.settings.put("ssl_storage_port", "7443");
        });
        Aggregate differing = aggregate(reports);
        assertThat(differing.exitCode).as(differing.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(differing.codes("WARNING")).containsExactly("INTERNODE_TLS");
        assertThat(differing.messages("INTERNODE_TLS"))
        .isEqualTo("the DSE nodes differ in their internode TLS settings: internode_encryption all, ssl_storage_port 7001 on 10.0.0.2; " +
                   "internode_encryption all, ssl_storage_port 7443 on 10.0.0.3; internode_encryption none on 10.0.0.1");
    }

    /**
     * INTERNODE_TLS on a node of DSE 6.9.7+ without DSE's legacy TLS port is a blocking finding of that node, so the cluster
     * is not ready (NODE_BLOCKED names it); the same node with the setting true, a warning, leaves the cluster ready.
     */
    @Test
    public void aNodeWithoutDsesLegacyTlsPortBlocksTheCluster() throws IOException
    {
        Path nodeReports = temporaryFolder.newFolder().toPath();
        Path without = nodeReports.resolve("without.json");
        Path with = nodeReports.resolve("with.json");
        DseNodeFixture withoutPort = DsePreflightTest.withInternodeTls(DseNodeFixture.create(temporaryFolder.newFolder().toPath()), "6.9.26", "all", null);
        DseNodeFixture withPort = DsePreflightTest.withInternodeTls(DseNodeFixture.create(temporaryFolder.newFolder().toPath()), "6.9.26", "all", true);
        assertThat(DsePreflightTest.run(without, withoutPort.args()).exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(DsePreflightTest.run(with, withPort.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        NodeReport blocked = ClusterAggregate.READER.readValue(Files.readAllBytes(without));
        NodeReport ready = ClusterAggregate.READER.readValue(Files.readAllBytes(with));
        assertThat(blocked.result).isEqualTo(NodeReport.BLOCKED);
        assertThat(ready.result).isEqualTo(NodeReport.READY);

        // node 2 of a three-node cluster takes the result and the INTERNODE_TLS finding of each run in turn
        Path reports = cluster(3);
        rewrite(reports.resolve("node2.json"), report -> {
            report.result = blocked.result;
            blocked.findings.stream().filter(f -> f.code.equals("INTERNODE_TLS")).forEach(report.findings::add);
        });
        Aggregate notReady = aggregate(reports);
        assertThat(notReady.exitCode).as(notReady.out).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(notReady.codes("BLOCKING")).containsExactly("NODE_BLOCKED");
        assertThat(notReady.messages("NODE_BLOCKED")).isEqualTo("nodes with blocking findings: 10.0.0.2 [INTERNODE_TLS]");

        Path readyReports = cluster(3);
        rewrite(readyReports.resolve("node2.json"), report -> {
            report.result = ready.result;
            ready.findings.stream().filter(f -> f.code.equals("INTERNODE_TLS")).forEach(report.findings::add);
        });
        Aggregate readyCluster = aggregate(readyReports);
        assertThat(readyCluster.exitCode).as(readyCluster.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(readyCluster.codes("BLOCKING")).isEmpty();
    }

    @Test
    public void noGrantReadAnywhereWhileDseChecksPermissionsWarns() throws IOException
    {
        Path reports = cluster(2);
        for (String file : List.of("node1.json", "node2.json"))
            rewrite(reports.resolve(file), report -> {
                report.accessControls.authorizationEnabled = true;
                report.accessControls.rolePermissionsRows = 0;
            });
        Aggregate none = aggregate(reports);
        assertThat(none.exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(none.codes("WARNING")).containsExactly("NO_GRANTS_READ");

        rewrite(reports.resolve("node2.json"), report -> report.accessControls.rolePermissionsRows = 3);
        assertThat(aggregate(reports).codes("WARNING")).isEmpty();

        // permissions not checked, or not known to be: nothing to warn about
        for (Boolean authorization : new Boolean[]{ false, null })
        {
            for (String file : List.of("node1.json", "node2.json"))
                rewrite(reports.resolve(file), report -> {
                    report.accessControls.authorizationEnabled = authorization;
                    report.accessControls.rolePermissionsRows = 0;
                });
            assertThat(aggregate(reports).codes("WARNING")).as("authorization %s", authorization).isEmpty();
        }
    }

    @Test
    public void reportsOfAnotherBuildThanTheAggregatingOneBlock() throws IOException
    {
        Path reports = cluster(2);
        for (String file : List.of("node1.json", "node2.json"))
            rewrite(reports.resolve(file), report -> report.softwareVersion = "4.9.9");
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.messages("MIXED_TOOL_BUILDS")).contains("the reports were written by the build 4.9.9 of the tool, and this aggregate runs the build " +
                                                                     FBUtilities.getReleaseVersionString());
    }

    // ---- helpers ----

    /** The reports of a ready cluster of {@code size} DSE nodes 10.0.0.1, 10.0.0.2, ..., each listing the others as DSE peers. */
    private Path cluster(int size) throws IOException
    {
        Path directory = temporaryFolder.newFolder().toPath();
        for (int i = 1; i <= size; i++)
        {
            NodeReport report = new NodeReport();
            report.result = NodeReport.READY;
            report.softwareVersion = FBUtilities.getReleaseVersionString();
            report.hostname = "host" + i;
            report.node.hostId = hostId(i);
            report.node.broadcastAddress = "10.0.0." + i;
            report.node.listenAddress = "10.0.0." + i;
            report.node.clusterName = "prod";
            report.node.releaseVersion = RELEASE;
            report.node.schemaVersion = SCHEMA;
            report.findings.add(Finding.warning("AUTH_CONFIG_CHANGE", "DSE security classes", "set them"));
            for (int j = 1; j <= size; j++)
            {
                if (j == i)
                    continue;
                NodeReport.Peer peer = new NodeReport.Peer();
                peer.address = "10.0.0." + j;
                peer.hostId = hostId(j);
                peer.releaseVersion = RELEASE;
                peer.schemaVersion = SCHEMA;
                report.peers.add(peer);
            }
            write(directory.resolve("node" + i + ".json"), report);
        }
        return directory;
    }

    private static String hostId(int i)
    {
        return String.format("00000000-0000-0000-0000-%012d", i);
    }

    private static void write(Path file, NodeReport report) throws IOException
    {
        Files.write(file, JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(report));
    }

    private static void rewrite(Path file, Consumer<NodeReport> edit) throws IOException
    {
        NodeReport report = ClusterAggregate.READER.readValue(Files.readAllBytes(file));
        edit.accept(report);
        write(file, report);
    }
}
