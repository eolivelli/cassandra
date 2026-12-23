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

package org.apache.cassandra.test.microbench.index.json;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import javax.management.MBeanServerConnection;
import javax.management.ObjectName;

/**
 * What a process, or several, used of the machine since it started.
 */
class ProcessUsage
{
    static final ProcessUsage NONE = new ProcessUsage(0, 0, 0, 0);

    final long cpuNanos;
    final long gcMillis;
    final long diskBytesRead;
    final long diskBytesWritten;

    private ProcessUsage(long cpuNanos, long gcMillis, long diskBytesRead, long diskBytesWritten)
    {
        this.cpuNanos = cpuNanos;
        this.gcMillis = gcMillis;
        this.diskBytesRead = diskBytesRead;
        this.diskBytesWritten = diskBytesWritten;
    }

    static ProcessUsage ofThisProcess() throws Exception
    {
        return of(ManagementFactory.getPlatformMBeanServer(), ProcessHandle.current().pid());
    }

    static ProcessUsage of(MBeanServerConnection jvm, long pid) throws Exception
    {
        long cpu = (Long) jvm.getAttribute(new ObjectName(ManagementFactory.OPERATING_SYSTEM_MXBEAN_NAME), "ProcessCpuTime");
        long gc = 0;
        for (ObjectName collector : jvm.queryNames(new ObjectName(ManagementFactory.GARBAGE_COLLECTOR_MXBEAN_DOMAIN_TYPE + ",*"), null))
            gc += (Long) jvm.getAttribute(collector, "CollectionTime");

        long read = 0;
        long written = 0;
        // Unlike the bytes of the calls, these reached the disk; a read through a memory mapping is among them.
        Path io = Paths.get("/proc", Long.toString(pid), "io");
        for (String line : Files.readAllLines(io))
        {
            if (line.startsWith("read_bytes:"))
                read = Long.parseLong(line.substring(line.indexOf(' ') + 1));
            else if (line.startsWith("write_bytes:"))
                written = Long.parseLong(line.substring(line.indexOf(' ') + 1));
        }
        return new ProcessUsage(cpu, gc, read, written);
    }

    /**
     * The time that the CPUs of the machine worked since its start for any process or thread of the kernel. Interrupts are
     * left out: they belong to no process, and those of the network come from the load itself.
     *
     * @param stat the first line of {@code /proc/stat}, in hundredths of a second
     */
    static long machineCpuNanos(String stat)
    {
        String[] fields = stat.trim().split("\\s+");
        long busy = 0;
        // user nice system idle iowait irq softirq steal; the time of guests, which follows, is part of user and nice.
        for (int i = 1; i <= 8; i++)
        {
            if (i <= 3 || i == 8)
                busy += Long.parseLong(fields[i]);
        }
        return TimeUnit.MILLISECONDS.toNanos(busy * 10);
    }

    static long machineCpuNanos() throws IOException
    {
        return machineCpuNanos(Files.readAllLines(Paths.get("/proc/stat")).get(0));
    }

    static int machineCpus() throws IOException
    {
        return (int) Files.readAllLines(Paths.get("/proc/stat")).stream().filter(line -> line.matches("cpu\\d.*")).count();
    }

    ProcessUsage plus(ProcessUsage other)
    {
        return new ProcessUsage(cpuNanos + other.cpuNanos, gcMillis + other.gcMillis,
                                diskBytesRead + other.diskBytesRead, diskBytesWritten + other.diskBytesWritten);
    }

    ProcessUsage minus(ProcessUsage other)
    {
        return new ProcessUsage(cpuNanos - other.cpuNanos, gcMillis - other.gcMillis,
                                diskBytesRead - other.diskBytesRead, diskBytesWritten - other.diskBytesWritten);
    }

    /** The part of some CPUs that was used during a time. */
    double load(int cpus, double seconds)
    {
        return cpuNanos / 1e9 / seconds / cpus;
    }

    Map<String, Object> toMap(int cpus, double seconds)
    {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("cpuSeconds", TimeUnit.NANOSECONDS.toMillis(cpuNanos) / 1000.0);
        map.put("cpuLoad", load(cpus, seconds));
        map.put("gcMillis", gcMillis);
        map.put("diskBytesRead", diskBytesRead);
        map.put("diskBytesWritten", diskBytesWritten);
        return map;
    }
}
