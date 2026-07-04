/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.perfparity;

import org.junit.Test;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Degenerate CLI arguments must be rejected up front with a clear message (exit non-zero via
 * {@link IllegalArgumentException}) — never silently produce an empty exit-0 report. Validation happens
 * before any engine connection is attempted, so these tests need no running engine.
 */
public class PerfParityArgsTest
{
    private static void assertRejected(String messageFragment, String... args)
    {
        try
        {
            PerfParity.run(args);
            fail("expected rejection of: " + String.join(" ", args));
        }
        catch (IllegalArgumentException e)
        {
            assertTrue("message '" + e.getMessage() + "' should mention " + messageFragment,
                       e.getMessage().contains(messageFragment));
        }
        catch (Exception e)
        {
            fail("expected IllegalArgumentException for '" + String.join(" ", args) + "' but got " + e);
        }
    }

    @Test
    public void testLoadRejectsDegenerateArgs()
    {
        assertRejected("--rows", "load", "--engine", "cassandra", "--workload", "text", "--rows", "0");
        assertRejected("--rows", "load", "--engine", "cassandra", "--workload", "text", "--rows", "-5");
        assertRejected("--threads", "load", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--threads", "0");
        assertRejected("--rate", "load", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--rate", "0");
    }

    @Test
    public void testRunRejectsDegenerateArgs()
    {
        assertRejected("--rows", "run", "--engine", "cassandra", "--workload", "text", "--rows", "0");
        assertRejected("--rows", "run", "--engine", "opensearch", "--workload", "text", "--rows", "-1");
        assertRejected("--threads", "run", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--threads", "-2");
        assertRejected("--warmup", "run", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--warmup", "-1");
        assertRejected("--duration", "run", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--duration", "0");
        assertRejected("--ops", "run", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--ops", "0");
        assertRejected("--rate", "run", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--rate", "-1");
        assertRejected("mutually exclusive",
                       "run", "--engine", "cassandra", "--workload", "text", "--rows", "10", "--duration", "5", "--ops", "5");
    }
}
