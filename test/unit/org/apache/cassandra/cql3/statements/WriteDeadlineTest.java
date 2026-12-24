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

package org.apache.cassandra.cql3.statements;

import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.transport.Dispatcher;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The deadline that a statement or a batch gives the indexes that validate its updates.
 */
public class WriteDeadlineTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testWriteAndCounterTimeouts()
    {
        long writeTimeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);
        long counterTimeout = DatabaseDescriptor.getCounterWriteRpcTimeout(TimeUnit.MILLISECONDS);
        try
        {
            DatabaseDescriptor.setWriteRpcTimeout(1000);
            DatabaseDescriptor.setCounterWriteRpcTimeout(3000);
            assertThat(DatabaseDescriptor.getNativeTransportTimeout(TimeUnit.MILLISECONDS)).isGreaterThan(3000);

            Dispatcher.RequestTime requestTime = new Dispatcher.RequestTime(1_000_000_000L);
            assertThat(ModificationStatement.writeDeadline(requestTime, false))
            .isEqualTo(1_000_000_000L + TimeUnit.MILLISECONDS.toNanos(1000));
            assertThat(ModificationStatement.writeDeadline(requestTime, true))
            .isEqualTo(1_000_000_000L + TimeUnit.MILLISECONDS.toNanos(3000));

            // the client may stop waiting first
            Dispatcher.RequestTime queued = new Dispatcher.RequestTime(0, 1_000_000_000L);
            long nativeTimeout = DatabaseDescriptor.getNativeTransportTimeout(TimeUnit.NANOSECONDS);
            DatabaseDescriptor.setCounterWriteRpcTimeout(TimeUnit.NANOSECONDS.toMillis(nativeTimeout));
            assertThat(ModificationStatement.writeDeadline(queued, true)).isEqualTo(nativeTimeout);
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(writeTimeout);
            DatabaseDescriptor.setCounterWriteRpcTimeout(counterTimeout);
        }
    }
}
