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
import java.util.function.Supplier;
import javax.management.AttributeNotFoundException;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.airline.Command;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.Dse6AccessControlCheck;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool;

/**
 * Shows the compatibility modes the node runs with, the sstable format it writes, what it knows about its peers'
 * messaging versions, the DSE peers it sees in gossip or has identified by a handshake, the DSE 6 peers it has on
 * record, the DSE access controls it does not enforce and the requests it refused because of the upgrade: the
 * operator's view during an in-place upgrade from DataStax Enterprise 6.
 */
@Command(name = "compatstatus", description = "Print the internode and storage compatibility modes, the sstable format written, the messaging version of every known peer, the DSE peers seen in gossip or identified by a handshake, the DSE 6 peers on record, the DSE access controls not enforced and the requests refused during the upgrade")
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

        // raw values: in DSE_6 mode a DSE peer is recorded at the dialect (11), by the handshake and by gossip alike; with
        // NONE, a DSE node gossiped by an upgraded peer is recorded at its own gossip value (256 or more)
        Map<String, Integer> versions = new TreeMap<>(probe.getEndpointMessagingVersions());
        int dialectPeers = 0;
        for (int version : versions.values())
            if (isDseDialect(version))
                dialectPeers++;
        out.printf("Peers with a known version   : %d (%d speaking the pre-4.0 dialect)%n", versions.size(), dialectPeers);
        for (Map.Entry<String, Integer> e : versions.entrySet())
            out.printf("  %-45s %d%s%n", e.getKey(), e.getValue(), isDseDialect(e.getValue()) ? "  (pre-4.0 dialect)" : "");

        printDsePeers(probe, out);

        List<String> onRecord = ifReported(probe::getDsePeersOnRecord);
        if (onRecord == null)
            out.printf("DSE 6 peers on record        : unknown (this node does not report them)%n");
        else
            out.printf("DSE 6 peers on record        : %d%s%n", onRecord.size(), onRecord.isEmpty() ? "" : " " + onRecord);

        // what a DSE node restricts but this node does not enforce (the last check in DSE_6 mode), and how it was found
        Map<String, List<String>> check = ifReported(probe::getDseAccessControlCheck);
        if (check == null)
        {
            out.printf("DSE access controls ignored  : unknown (this node does not report them)%n");
        }
        else
        {
            List<String> unenforced = check.isEmpty() ? List.of() : check.values().iterator().next();
            String source = check.isEmpty() ? null : check.keySet().iterator().next();
            if (source == null)
                out.printf("DSE access controls ignored  : %s%n", "DSE_6".equals(mode) ? "unknown (not checked yet)" : "0");
            else if (source.startsWith(Dse6AccessControlCheck.NOT_CHECKED))
                out.printf("DSE access controls ignored  : unknown (%s)%n", source);
            else
                out.printf("DSE access controls ignored  : %d (found by %s)%n", unenforced.size(), source);
            for (String finding : unenforced)
                out.printf("  %s%n", finding);
        }

        Map<String, Long> refusals = probe.getDseCompatRefusals();
        long total = 0;
        for (long count : refusals.values())
            total += count;
        out.printf("Requests refused (upgrade)   : %d%n", total);
        for (Map.Entry<String, Long> e : refusals.entrySet())
            out.printf("  %-45s %d%n", e.getKey(), e.getValue());
    }

    private static boolean isDseDialect(int rawVersion)
    {
        return DseCompat.messagingVersionFromGossip(rawVersion) < MessagingService.VERSION_40;
    }

    @VisibleForTesting
    static void printDsePeers(NodeProbe probe, PrintStream out)
    {
        Map<String, String> reported = ifReported(probe::getDsePeers);
        if (reported == null)
        {
            out.printf("DSE peers                    : unknown (this node does not report them)%n");
            return;
        }
        Map<String, String> dsePeers = new TreeMap<>(reported);
        out.printf("DSE peers                    : %d%n", dsePeers.size());
        for (Map.Entry<String, String> e : dsePeers.entrySet())
            out.printf("  %-45s %s%n", e.getKey(), e.getValue());
    }

    /**
     * The value of an attribute of the node's MessagingService, or null when the node does not have it: a server of an
     * earlier build of the DSE 6 compatibility work. Any other failure is thrown.
     */
    @VisibleForTesting
    static <T> T ifReported(Supplier<T> attribute)
    {
        try
        {
            return attribute.get();
        }
        catch (UndeclaredThrowableException e)
        {
            if (!(e.getCause() instanceof AttributeNotFoundException))
                throw e;
            return null;
        }
    }
}
