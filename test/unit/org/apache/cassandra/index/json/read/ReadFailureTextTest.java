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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Map;

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The text of the error of a read that fails for reasons of the index. A client parses it on version 4 of the native
 * protocol, which has no codes of the reasons: when this test fails, as after a merge from upstream, that client must
 * be told of the new text.
 */
public class ReadFailureTextTest
{
    private static final String START = "Operation failed - received 1 responses and 2 failures: ";

    private static String text(InetAddressAndPort first, InetAddressAndPort second)
    {
        // it keeps the order
        Map<InetAddressAndPort, RequestFailureReason> reasons =
            ImmutableMap.of(first, RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                            second, RequestFailureReason.INDEX_OVERLOADED);
        return new ReadFailureException(ConsistencyLevel.QUORUM, 1, 2, false, reasons).getMessage();
    }

    private static InetAddressAndPort endpoint(String name, String address, int port) throws UnknownHostException
    {
        byte[] bytes = InetAddress.getByName(address).getAddress();
        return InetAddressAndPort.getByAddressOverrideDefaults(InetAddress.getByAddress(name, bytes), port);
    }

    @Test
    public void testReasonsAndEndpoints() throws Exception
    {
        // an IPv6 address is in brackets, with its eight groups: no "::", no leading zeros
        assertThat(text(endpoint(null, "127.0.0.1", 7000), endpoint(null, "2001:db8::1", 7001)))
        .isEqualTo(START + "INDEX_BUILD_IN_PROGRESS from /127.0.0.1:7000, " +
                   "INDEX_OVERLOADED from /[2001:db8:0:0:0:0:0:1]:7001");
        // the name of the host comes first when it is known
        assertThat(text(endpoint("localhost", "127.0.0.1", 7000), endpoint("node2", "2001:db8::1", 7001)))
        .isEqualTo(START + "INDEX_BUILD_IN_PROGRESS from localhost/127.0.0.1:7000, " +
                   "INDEX_OVERLOADED from node2/[2001:db8:0:0:0:0:0:1]:7001");
    }

    @Test
    public void testNamesOfTheReasons()
    {
        for (RequestFailureReason reason : RequestFailureReason.values())
            assertThat(reason.toString()).isEqualTo(reason.name()).matches("[A-Z][A-Z0-9_]*");
    }
}
