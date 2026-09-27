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
import java.lang.reflect.UndeclaredThrowableException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.management.AttributeNotFoundException;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.airline.Command;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool;

/**
 * Shows the compatibility modes the node runs with, the sstable format it writes, what it knows about its peers'
 * messaging versions, the DSE peers it sees in gossip or has identified by a handshake, the DataStax Enterprise
 * grants of UPDATE or TRUNCATE alone it drops and the requests it refused because of the upgrade: the operator's
 * view during an in-place upgrade from DataStax Enterprise 6.
 */
@Command(name = "compatstatus", description = "Print the internode and storage compatibility modes, the sstable format written, the messaging version of every known peer, the DSE peers seen in gossip or identified by a handshake, the DSE grants of UPDATE or TRUNCATE alone that are dropped and the requests refused during the upgrade")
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
        int dialectPeers = 0;
        for (int version : versions.values())
            if (version < MessagingService.VERSION_40)
                dialectPeers++;
        out.printf("Peers with a known version   : %d (%d speaking the pre-4.0 dialect)%n", versions.size(), dialectPeers);
        for (Map.Entry<String, Integer> e : versions.entrySet())
            out.printf("  %-45s %d%s%n", e.getKey(), e.getValue(), e.getValue() < MessagingService.VERSION_40 ? "  (pre-4.0 dialect)" : "");

        printDsePeers(probe, out);
        printDseLoneWriteGrants(probe, out);
        printDseCompatRefusals(probe, out);
    }

    @VisibleForTesting
    static void printDseCompatRefusals(NodeProbe probe, PrintStream out)
    {
        Map<String, Long> refusals;
        try
        {
            refusals = probe.getDseCompatRefusals();
        }
        catch (UndeclaredThrowableException e)
        {
            // a server of an earlier build of the DSE 6 compatibility work does not have this attribute
            if (!(e.getCause() instanceof AttributeNotFoundException))
                throw e;
            out.printf("Requests refused (upgrade)   : unknown (this node does not report them)%n");
            return;
        }
        long total = 0;
        for (long count : refusals.values())
            total += count;
        out.printf("Requests refused (upgrade)   : %d%n", total);
        for (Map.Entry<String, Long> e : refusals.entrySet())
            out.printf("  %-45s %d%n", e.getKey(), e.getValue());
    }

    @VisibleForTesting
    static void printDsePeers(NodeProbe probe, PrintStream out)
    {
        Map<String, String> dsePeers;
        try
        {
            dsePeers = new TreeMap<>(probe.getDsePeers());
        }
        catch (UndeclaredThrowableException e)
        {
            // a server of an earlier build of the DSE 6 compatibility work does not have this attribute
            if (!(e.getCause() instanceof AttributeNotFoundException))
                throw e;
            out.printf("DSE peers                    : unknown (this node does not report them)%n");
            return;
        }
        out.printf("DSE peers                    : %d%n", dsePeers.size());
        for (Map.Entry<String, String> e : dsePeers.entrySet())
            out.printf("  %-45s %s%n", e.getKey(), e.getValue());
    }

    /** DSE's GRANT MODIFY is stored as UPDATE + TRUNCATE and read as MODIFY; one of them alone grants nothing here. */
    @VisibleForTesting
    static void printDseLoneWriteGrants(NodeProbe probe, PrintStream out)
    {
        String loneGrantsSource;
        try
        {
            loneGrantsSource = probe.getDseLoneWriteGrantsSource();
        }
        catch (UndeclaredThrowableException e)
        {
            // a server of an earlier build of the DSE 6 compatibility work does not have this attribute
            if (!(e.getCause() instanceof AttributeNotFoundException))
                throw e;
            out.printf("DSE UPDATE/TRUNCATE alone    : unknown (this node does not report them)%n");
            return;
        }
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
