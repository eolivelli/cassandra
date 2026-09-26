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

package org.apache.cassandra.tools.nodetool;

import java.io.PrintStream;
import java.util.Map;
import java.util.TreeMap;

import io.airlift.airline.Command;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool;

/**
 * Shows the compatibility modes the node runs with and what it knows about its peers' messaging
 * versions: the operator's view during an in-place upgrade from DataStax Enterprise 6.
 */
@Command(name = "compatstatus", description = "Print the internode and storage compatibility modes, the sstable format written, the messaging version of every known peer and the requests refused during the upgrade")
public class CompatStatus extends NodeTool.NodeToolCmd
{
    @Override
    protected void execute(NodeProbe probe)
    {
        PrintStream out = probe.output().out;
        String mode = probe.getInternodeCompatibilityMode();
        out.printf("Internode compatibility mode : %s%n", mode);
        out.printf("Storage compatibility mode   : %s%n", probe.getStorageCompatibilityMode());
        out.printf("SSTable format written       : %s%n", probe.getSSTableFormatVersion());

        Map<String, Integer> versions = new TreeMap<>(probe.getEndpointMessagingVersions());
        int dsePeers = 0;
        for (int version : versions.values())
            if (version < MessagingService.VERSION_40)
                dsePeers++;
        out.printf("Peers with a known version   : %d (%d speaking the pre-4.0 dialect)%n", versions.size(), dsePeers);
        for (Map.Entry<String, Integer> e : versions.entrySet())
            out.printf("  %-45s %d%s%n", e.getKey(), e.getValue(), e.getValue() < MessagingService.VERSION_40 ? "  (pre-4.0 dialect)" : "");

        Map<String, Long> refusals = probe.getDseCompatRefusals();
        long total = 0;
        for (long count : refusals.values())
            total += count;
        out.printf("Requests refused (upgrade)   : %d%n", total);
        for (Map.Entry<String, Long> e : refusals.entrySet())
            out.printf("  %-45s %d%n", e.getKey(), e.getValue());
    }
}
