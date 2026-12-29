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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.google.common.base.Strings;

import io.airlift.airline.Arguments;
import io.airlift.airline.Command;
import io.airlift.airline.Option;
import org.apache.cassandra.index.json.status.JsonIndexOperationsMBean;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool.NodeToolCmd;
import org.apache.cassandra.tools.nodetool.formatter.TableBuilder;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * The commands on the JSON indexes of the node.
 */
public abstract class JsonIndexAdmin extends NodeToolCmd
{
    @Override
    protected void execute(NodeProbe probe)
    {
        execute(probe.getJsonIndexProxy(), probe.output().out);
    }

    abstract void execute(JsonIndexOperationsMBean node, PrintStream out);

    @Command(name = "status", description = "Print the state of the JSON indexes on this node, the token ranges that " +
                                            "they lack and why")
    public static class StatusCmd extends JsonIndexAdmin
    {
        @Arguments(usage = "[<keyspace>.<table>]", description = "The table, all of them by default")
        private List<String> args = new ArrayList<>();

        @Override
        void execute(JsonIndexOperationsMBean node, PrintStream out)
        {
            List<Map<String, String>> indexes = node.status(oneAtMost(args, "status takes one table at most"));
            if (indexes.isEmpty())
                out.println("There is no JSON index on this node");
            for (Map<String, String> index : indexes)
            {
                for (Map.Entry<String, String> line : index.entrySet())
                {
                    String start = Strings.padEnd(line.getKey(), 18, ' ') + ": ";
                    out.println(start + line.getValue().replace("\n", '\n' + Strings.repeat(" ", start.length())));
                }
                out.println();
            }
        }
    }

    @Command(name = "get", description = "Print the settings of the JSON index on this node, and whether each has " +
                                         "its default, was set in cassandra.yaml or was changed at runtime")
    public static class GetCmd extends JsonIndexAdmin
    {
        @Arguments(usage = "[<setting>]", description = "The setting, all of them by default")
        private List<String> args = new ArrayList<>();

        @Override
        void execute(JsonIndexOperationsMBean node, PrintStream out)
        {
            TableBuilder table = new TableBuilder();
            table.add("setting", "value", "origin", "value at start", "change", "note");
            for (Map<String, String> setting : node.settings(oneAtMost(args, "get takes one setting at most")))
                table.add(setting.get("setting"), setting.get("value"), setting.get("origin"),
                          setting.get("start_value"), setting.get("change"), setting.get("note"));
            table.printTo(out);
        }
    }

    @Command(name = "set", description = "Change a runtime setting of the JSON index on this node until it stops, or " +
                                         "put back the value that the node started with")
    public static class SetCmd extends JsonIndexAdmin
    {
        @Option(title = "reset", name = { "--reset" }, description = "Put back the value that the node started with")
        private boolean isReset = false;

        @Arguments(usage = "<setting> <value>", description = "The setting and its value as in cassandra.yaml; no " +
                                                              "value with --reset")
        private List<String> args = new ArrayList<>();

        @Override
        void execute(JsonIndexOperationsMBean node, PrintStream out)
        {
            checkArgument(args.size() == (isReset ? 1 : 2),
                          "set takes a setting and a value, or a setting and --reset");
            out.println(isReset ? node.resetSetting(args.get(0)) : node.setSetting(args.get(0), args.get(1)));
        }
    }

    @Command(name = "disable_reads", description = "Refuse the index queries on this node and end those that run: " +
                                                   "other replicas answer them. The writes are still indexed")
    public static class DisableReadsCmd extends JsonIndexAdmin
    {
        @Arguments(usage = "[<keyspace>.<table>]", description = "The table, all of them by default")
        private List<String> args = new ArrayList<>();

        @Override
        void execute(JsonIndexOperationsMBean node, PrintStream out)
        {
            for (String line : node.disableReads(oneAtMost(args, "disable_reads takes one table at most")))
                out.println(line);
        }
    }

    @Command(name = "enable_reads", description = "Answer the index queries on this node again")
    public static class EnableReadsCmd extends JsonIndexAdmin
    {
        @Arguments(usage = "[<keyspace>.<table>]", description = "The table, all of them by default")
        private List<String> args = new ArrayList<>();

        @Override
        void execute(JsonIndexOperationsMBean node, PrintStream out)
        {
            for (String line : node.enableReads(oneAtMost(args, "enable_reads takes one table at most")))
                out.println(line);
        }
    }

    /** @return the only argument, null when there is none */
    private static String oneAtMost(List<String> args, String message)
    {
        checkArgument(args.size() <= 1, message);
        return args.isEmpty() ? null : args.get(0);
    }
}
