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

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;

import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.tools.dsepreflight.Finding.blocking;
import static org.apache.cassandra.tools.dsepreflight.Finding.info;
import static org.apache.cassandra.tools.dsepreflight.NodeInspector.list;

/**
 * The aggregate mode of the preflight inspection: reads the JSON reports of the nodes of a cluster (every
 * {@code *.json} file of one directory, as the operator collected them) and checks the cluster as a whole. It reads
 * nothing but the reports, so it runs anywhere, and in time linear in the number of nodes. The cluster is ready when:
 * every report reads and comes from this tool; no report has a blocking finding; every node runs the same DSE release,
 * with one schema version and one cluster name; no node is reported twice; and every node a report lists as a DSE peer
 * has a report of its own (a peer recorded with a release of this software is an upgraded node and needs none). It warns
 * when the DSE nodes differ in their internode TLS settings ({@code internode_encryption}, {@code ssl_storage_port}).
 */
final class ClusterAggregate
{
    static final ObjectReader READER = JsonUtils.JSON_OBJECT_MAPPER.readerFor(NodeReport.class).without(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    /** The aggregate report, written as JSON with {@code --json}. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static final class AggregateReport
    {
        @JsonProperty("tool")
        public String tool = NodeReport.TOOL;
        @JsonProperty("format_version")
        public int formatVersion = NodeReport.FORMAT_VERSION;
        @JsonProperty("kind")
        public String kind = NodeReport.AGGREGATE;
        @JsonProperty("software_version")
        public String softwareVersion;
        @JsonProperty("generated_at")
        public String generatedAt;
        /** {@link NodeReport#READY} or {@link NodeReport#BLOCKED} */
        @JsonProperty("result")
        public String result;
        @JsonProperty("reports_read")
        public int reportsRead;
        @JsonProperty("findings")
        public List<Finding> findings = new ArrayList<>();
        /** one line per node report: file, node, result, counts */
        @JsonProperty("nodes")
        public List<Map<String, Object>> nodes = new ArrayList<>();
        /** the warnings of the node reports, by code, with the nodes that have them */
        @JsonProperty("warnings_by_code")
        public Map<String, List<String>> warningsByCode = new TreeMap<>();
    }

    private ClusterAggregate()
    {
    }

    static AggregateReport aggregate(Path directory) throws IOException
    {
        return aggregate(directory, FBUtilities.getReleaseVersionString());
    }

    /**
     * @param build the release of the build that aggregates, which the builds of the reports must match
     */
    static AggregateReport aggregate(Path directory, String build) throws IOException
    {
        AggregateReport aggregate = new AggregateReport();
        Map<Path, NodeReport> reports = new TreeMap<>();
        List<String> unreadable = new ArrayList<>();
        List<String> skipped = new ArrayList<>();
        List<String> skippedPaxos = new ArrayList<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, "*.json"))
        {
            for (Path file : files)
            {
                if (!Files.isRegularFile(file))
                    continue;
                try
                {
                    NodeReport report = READER.readValue(Files.readAllBytes(file));
                    if (!NodeReport.TOOL.equals(report.tool))
                        unreadable.add(file.getFileName() + " (not a report of " + NodeReport.TOOL + ')');
                    else if (NodeReport.AGGREGATE.equals(report.kind))
                        skipped.add(file.getFileName().toString());
                    else if (PaxosRollbackReport.KIND.equals(report.kind))
                        skippedPaxos.add(file.getFileName().toString());
                    else if (report.node == null)
                        unreadable.add(file.getFileName() + " (no node section)");
                    else if (report.formatVersion > NodeReport.FORMAT_VERSION)
                        unreadable.add(file.getFileName() + " (report format " + report.formatVersion + ", newer than this tool's " + NodeReport.FORMAT_VERSION + ')');
                    else
                    {
                        if (report.peers == null)
                            report.peers = new ArrayList<>();
                        if (report.findings == null)
                            report.findings = new ArrayList<>();
                        reports.put(file, report);
                    }
                }
                catch (IOException | RuntimeException e)
                {
                    unreadable.add(file.getFileName() + " (" + e.getMessage() + ')');
                }
            }
        }
        aggregate.reportsRead = reports.size();
        List<Finding> findings = aggregate.findings;
        if (!unreadable.isEmpty())
            findings.add(blocking("UNREADABLE_REPORT", "reports that cannot be read: " + list(unreadable),
                                  "run the tool again on those nodes with --json, with the same build of HCD 2.0"));
        if (reports.isEmpty())
            findings.add(blocking("NO_REPORT", "no report in " + directory, "collect the --json report of every DSE node into one directory"));
        if (!skipped.isEmpty())
            findings.add(info("AGGREGATE_REPORT_SKIPPED", "aggregate reports in the directory, skipped: " + list(skipped)));
        if (!skippedPaxos.isEmpty())
            findings.add(info("PAXOS_ROLLBACK_REPORT_SKIPPED", "Paxos rollback reports (--paxos-rollback) in the directory, skipped: " + list(skippedPaxos)));

        Map<String, List<String>> releases = new TreeMap<>();
        Map<String, List<String>> schemaVersions = new TreeMap<>();
        Map<String, List<String>> clusterNames = new TreeMap<>();
        Map<String, List<String>> builds = new TreeMap<>();
        Map<String, List<String>> internodeTls = new TreeMap<>();
        boolean authorizationOn = false;
        long rolePermissionsRows = 0;
        Map<String, List<String>> hostIds = new TreeMap<>();
        Set<String> reportedHosts = new TreeSet<>();
        Set<String> reportedAddresses = new TreeSet<>();
        List<String> blockedNodes = new ArrayList<>();
        for (Map.Entry<Path, NodeReport> entry : reports.entrySet())
        {
            NodeReport report = entry.getValue();
            String node = describe(entry.getKey(), report);
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("file", entry.getKey().getFileName().toString());
            line.put("node", node);
            line.put("result", report.result);
            line.put("blocking", report.count(Finding.Severity.BLOCKING));
            line.put("warnings", report.count(Finding.Severity.WARNING));
            aggregate.nodes.add(line);
            if (report.blocked() || !NodeReport.READY.equals(report.result))
            {
                Set<String> codes = new TreeSet<>();
                report.findings.stream().filter(f -> f.severity == Finding.Severity.BLOCKING).forEach(f -> codes.add(f.code));
                blockedNodes.add(node + ' ' + codes);
            }
            for (Finding finding : report.findings)
                if (finding.severity == Finding.Severity.WARNING)
                    aggregate.warningsByCode.computeIfAbsent(finding.code, c -> new ArrayList<>()).add(node);
            releases.computeIfAbsent(String.valueOf(report.node.releaseVersion), r -> new ArrayList<>()).add(node);
            schemaVersions.computeIfAbsent(String.valueOf(report.node.schemaVersion), s -> new ArrayList<>()).add(node);
            clusterNames.computeIfAbsent(String.valueOf(report.node.clusterName), c -> new ArrayList<>()).add(node);
            builds.computeIfAbsent(String.valueOf(report.softwareVersion), b -> new ArrayList<>()).add(node);
            if (report.upgradePath != null && report.upgradePath.settings != null)
                internodeTls.computeIfAbsent(internodeTls(report.upgradePath.settings), t -> new ArrayList<>()).add(node);
            if (report.accessControls != null && Boolean.TRUE.equals(report.accessControls.authorizationEnabled))
                authorizationOn = true;
            if (report.accessControls != null && report.accessControls.rolePermissionsRows != null)
                rolePermissionsRows += report.accessControls.rolePermissionsRows;
            if (report.node.hostId != null)
            {
                hostIds.computeIfAbsent(report.node.hostId, h -> new ArrayList<>()).add(node);
                reportedHosts.add(report.node.hostId);
            }
            if (report.node.broadcastAddress != null)
                reportedAddresses.add(report.node.broadcastAddress);
            if (report.node.listenAddress != null)
                reportedAddresses.add(report.node.listenAddress);
        }
        aggregate.warningsByCode.values().forEach(nodes -> nodes.sort(null));

        if (!blockedNodes.isEmpty())
            findings.add(blocking("NODE_BLOCKED", "nodes with blocking findings: " + list(blockedNodes),
                                  "resolve the blocking findings of each node report, then run the tool on those nodes again"));
        if (releases.size() > 1)
            findings.add(blocking("MIXED_RELEASES", "the nodes run different DSE releases: " + groups(releases),
                                  "bring every DSE node to the same release (6.9 preferred) before the upgrade (runbook section 3a, P3)"));
        if (schemaVersions.size() > 1)
            findings.add(blocking("SCHEMA_DISAGREEMENT", "the nodes record different schema versions in nodes/local: " + groups(schemaVersions),
                                  "wait for schema agreement (nodetool describecluster shows one version), then run the tool on every node again"));
        if (authorizationOn && rolePermissionsRows == 0)
            findings.add(Finding.warning("NO_GRANTS_READ",
                                         "DSE checks permissions, but no report read a row of system_auth.role_permissions: the checks of the DSE access " +
                                         "controls (RESTRICT, row-level access control, lone grants) had nothing to check on any node",
                                         "check that every node was inspected with all its data directories, after nodetool flush system_auth"));
        if (builds.size() > 1)
            findings.add(blocking("MIXED_TOOL_BUILDS", "the reports come from different builds of the tool, whose rules may differ: " + groups(builds) +
                                                       (builds.containsKey(build) ? "" : "; this aggregate runs the build " + build),
                                  "run the tool of the HCD 2.0 build to be installed on every node again, and aggregate with that build"));
        else if (builds.size() == 1 && !builds.containsKey(build))
            findings.add(blocking("MIXED_TOOL_BUILDS", "the reports were written by the build " + builds.keySet().iterator().next() + " of the tool, and this " +
                                                       "aggregate runs the build " + build + ", whose rules may differ",
                                  "aggregate with the build that wrote the reports, or run the tool of this build on every node again"));
        if (internodeTls.size() > 1)
            findings.add(Finding.warning("INTERNODE_TLS", "the DSE nodes differ in their internode TLS settings: " + groups(internodeTls),
                                         "give every DSE node the same internode_encryption and ssl_storage_port before the upgrade: HCD 2.0 uses " +
                                         "its own ssl_storage_port for every DSE node, and DSE does the same"));
        if (clusterNames.size() > 1)
            findings.add(blocking("CLUSTER_NAMES", "the reports come from more than one cluster: " + groups(clusterNames),
                                  "aggregate the reports of one cluster at a time"));
        List<String> duplicates = new ArrayList<>();
        hostIds.forEach((hostId, nodes) -> {
            if (nodes.size() > 1)
                duplicates.add(hostId + ": " + nodes);
        });
        if (!duplicates.isEmpty())
            findings.add(blocking("DUPLICATE_REPORT", "more than one report for the same node (host id): " + list(duplicates),
                                  "keep the latest report of each node"));

        Map<String, Set<String>> missing = new TreeMap<>();
        Map<String, Set<String>> upgraded = new TreeMap<>();
        for (Map.Entry<Path, NodeReport> entry : reports.entrySet())
        {
            String node = describe(entry.getKey(), entry.getValue());
            for (NodeReport.Peer peer : entry.getValue().peers)
            {
                String key = (peer.address == null ? "(no address)" : peer.address) + (peer.hostId == null ? "" : " (host id " + peer.hostId + ')');
                boolean reported = (peer.hostId != null && reportedHosts.contains(peer.hostId)) ||
                                   (peer.hostId == null && peer.address != null && reportedAddresses.contains(peer.address));
                if (reported)
                    continue;
                if (peer.upgraded)
                    upgraded.computeIfAbsent(key, k -> new TreeSet<>()).add(node);
                else
                    missing.computeIfAbsent(key, k -> new TreeSet<>()).add(node);
            }
        }
        if (!missing.isEmpty())
        {
            List<String> items = new ArrayList<>();
            missing.forEach((peer, by) -> items.add(peer + " listed by " + by));
            findings.add(blocking("MISSING_REPORT", "DSE nodes without a report: " + list(items),
                                  "run the tool on each of them and add its report; an entry of a node that has left the cluster is stale: restart DSE " +
                                  "on the nodes listing it to refresh their nodes/peers"));
        }
        if (!upgraded.isEmpty())
            findings.add(info("UPGRADED_PEERS", "nodes already running HCD 2.0 (no report needed): " + list(upgraded.keySet())));

        findings.sort(Comparator.comparing(f -> f.severity));
        aggregate.result = findings.stream().anyMatch(f -> f.severity == Finding.Severity.BLOCKING) ? NodeReport.BLOCKED : NodeReport.READY;
        return aggregate;
    }

    /**
     * The internode TLS settings of a node report that must be equal on every DSE node, as one value to group by:
     * {@code internode_encryption} (lower case) and, unless it is {@code none}, {@code ssl_storage_port}, which nothing
     * uses without encryption.
     */
    private static String internodeTls(Map<String, String> settings)
    {
        String encryption = settings.getOrDefault("server_encryption_options.internode_encryption", "none").trim().toLowerCase(Locale.ROOT);
        if (encryption.equals("none"))
            return "internode_encryption none";
        String port = settings.getOrDefault("ssl_storage_port", NodeInspector.DEFAULT_SSL_STORAGE_PORT).trim();
        // the note the node report adds to a default port
        int note = port.indexOf(' ');
        return "internode_encryption " + encryption + ", ssl_storage_port " + (note < 0 ? port : port.substring(0, note));
    }

    private static String describe(Path file, NodeReport report)
    {
        String address = report.node.broadcastAddress != null ? report.node.broadcastAddress : report.node.listenAddress;
        if (address == null)
            address = report.hostname != null ? report.hostname : file.getFileName().toString();
        return address;
    }

    private static String groups(Map<String, List<String>> byValue)
    {
        List<String> items = new ArrayList<>();
        byValue.forEach((value, nodes) -> items.add(value + " on " + list(nodes)));
        return String.join("; ", items);
    }
}
