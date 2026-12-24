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

package org.apache.cassandra.service.reads.thresholds;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Collections;

import org.junit.Test;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.ParamType;

import static org.junit.Assert.assertEquals;

public class WarningContextTest
{
    /**
     * A read warning fails an answer exactly when its counters give a reason of failure.
     */
    @Test
    public void failuresMatchTheCounters() throws UnknownHostException
    {
        InetAddressAndPort from = InetAddressAndPort.getByAddress(InetAddress.getByName("127.0.0.2"));
        for (ParamType type : ParamType.values())
        {
            boolean fails = new WarningContext().updateCounters(Collections.singletonMap(type, 1), from) != null;
            assertEquals(type.name(), type.name().endsWith("_FAIL"), fails);
            assertEquals(type.name(), fails, WarningContext.hasFailure(Collections.singleton(type)));
        }
    }
}
