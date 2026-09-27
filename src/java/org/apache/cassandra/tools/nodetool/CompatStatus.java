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
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import io.airlift.airline.Command;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool;

/**
 * Shows the compatibility modes the node runs with, what it knows about its peers' messaging
 * versions and the DataStax Enterprise grants of UPDATE or TRUNCATE alone it drops: the operator's view
 * during an in-place upgrade from DataStax Enterprise 6.
 */
@Command(name = "compatstatus", description = "Print the internode and storage compatibility modes, the sstable format written, the messaging version of every known peer and the DSE grants of UPDATE or TRUNCATE alone that are dropped")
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

        // DSE's GRANT MODIFY is stored as UPDATE + TRUNCATE and read as MODIFY; one of them alone grants nothing here
        String loneGrantsSource = probe.getDseLoneWriteGrantsSource();
        if (loneGrantsSource == null)
        {
            out.printf("DSE UPDATE/TRUNCATE alone    : not tracked (the authorizer is not CassandraAuthorizer)%n");
            return;
        }
        List<String> loneGrants = probe.getDseLoneWriteGrants();
        out.printf("DSE UPDATE/TRUNCATE alone    : %d dropped, as last read on this node (%s)%n", loneGrants.size(), loneGrantsSource);
        for (String grant : loneGrants)
            out.printf("  %s%n", grant);
    }
}
