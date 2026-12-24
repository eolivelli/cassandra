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

package org.apache.cassandra.index.json.read;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.monitoring.MonitorableImpl;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;

public class ReadStopTest
{
    private static final long HOUR = TimeUnit.HOURS.toNanos(1);

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static final class Command extends MonitorableImpl
    {
        @Override
        public String name()
        {
            return "command";
        }
    }

    @Test
    public void testDeadlineOfTheCommand()
    {
        Command command = new Command();
        long created = approxTime.now();
        command.setMonitoringTime(created, false, HOUR, HOUR);
        AtomicLong clock = new AtomicLong(created);
        ReadStop stop = new ReadStop(command, clock::get);
        assertThat(stop.getAsBoolean()).isFalse();
        clock.set(created + HOUR - 1);
        assertThat(stop.getAsBoolean()).isFalse();
        clock.set(created + HOUR);
        assertThat(stop.getAsBoolean()).isTrue();
        // once stopped, it stays stopped
        clock.set(created);
        assertThat(stop.getAsBoolean()).isTrue();
        // the clock of the stop signal alone decides: the command is not aborted by it
        assertThat(command.isAborted()).isFalse();
    }

    @Test
    public void testAbortedCommand()
    {
        Command command = new Command();
        command.setMonitoringTime(approxTime.now(), false, HOUR, HOUR);
        ReadStop stop = new ReadStop(command, approxTime::now);
        assertThat(stop.getAsBoolean()).isFalse();
        command.abort();
        assertThat(stop.getAsBoolean()).isTrue();
    }

    @Test
    public void testCommandThatTimedOut()
    {
        Command command = new Command();
        // the command measures its timeout on the global clock, long passed here
        command.setMonitoringTime(0, false, 1, 1);
        ReadStop stop = new ReadStop(command, () -> 0);
        assertThat(stop.getAsBoolean()).isTrue();
        assertThat(command.isAborted()).isTrue();
    }

    @Test
    public void testCommandNotMonitored()
    {
        Command command = new Command();
        ReadStop stop = new ReadStop(command, () -> Long.MAX_VALUE - 1);
        assertThat(stop.getAsBoolean()).isFalse();
        command.abort();
        assertThat(stop.getAsBoolean()).isTrue();
    }

    @Test
    public void testEndedQuery()
    {
        // a command without a deadline
        Command command = new Command();
        AtomicBoolean ended = new AtomicBoolean();
        ReadStop stop = new ReadStop(command, () -> Long.MAX_VALUE - 1, ended::get);
        assertThat(stop.getAsBoolean()).isFalse();
        ended.set(true);
        assertThat(stop.getAsBoolean()).isTrue();
        // once stopped, it stays stopped
        ended.set(false);
        assertThat(stop.getAsBoolean()).isTrue();
        assertThat(command.isAborted()).isFalse();
    }

    @Test
    public void testDeadlineBeyondTheLargestTime()
    {
        Command command = new Command();
        command.setMonitoringTime(approxTime.now(), false, Long.MAX_VALUE, Long.MAX_VALUE);
        ReadStop stop = new ReadStop(command, () -> Long.MAX_VALUE - 1);
        assertThat(stop.getAsBoolean()).isFalse();
    }
}
