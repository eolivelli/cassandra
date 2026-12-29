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

package org.apache.cassandra.net;

import java.io.IOException;
import java.util.Arrays;
import java.util.function.Supplier;

import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.MutationVerbHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VerbTest
{
    /**
     * Every verb is read back from its id in every mode, except the DSE 5.1 repair stub, whose id is a verb only in
     * DSE_5_1 and stays unknown in the other modes.
     */
    @Test
    public void idsMatch()
    {
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                for (Verb v : Verb.getValues())
                {
                    if (v == Verb._DSE51_REPAIR && !mode.isDse51())
                        assertThrows(mode.name(), IllegalArgumentException.class, () -> Verb.fromId(v.id));
                    else
                        assertEquals(mode.name(), v, Verb.fromId(v.id));
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /** The ids are part of the protocol: a node of another release sends them. */
    @Test
    public void jsonIndexVerbsHaveFixedIds()
    {
        assertEquals(500, Verb.JSON_INDEX_SEARCH_REQ.id);
        assertEquals(501, Verb.JSON_INDEX_SEARCH_RSP.id);
        assertEquals(502, Verb.JSON_INDEX_CANCEL_REQ.id);
        assertEquals(503, Verb.JSON_INDEX_STALE_KEYS_REQ.id);
        assertEquals(504, Verb.JSON_INDEX_HELD_HINTS_REQ.id);
        assertEquals(505, Verb.JSON_INDEX_HELD_HINTS_RSP.id);
        assertEquals(Verb.JSON_INDEX_SEARCH_RSP, Verb.JSON_INDEX_SEARCH_REQ.responseVerb);
        assertTrue(Verb.JSON_INDEX_SEARCH_RSP.isResponse());
        assertEquals(Verb.JSON_INDEX_HELD_HINTS_RSP, Verb.JSON_INDEX_HELD_HINTS_REQ.responseVerb);
        assertTrue(Verb.JSON_INDEX_HELD_HINTS_RSP.isResponse());
    }

    /** A search never runs on the threads of the reads, nor takes the connection of gossip. */
    @Test
    public void jsonIndexVerbsHaveFixedAttributes()
    {
        // for the timeouts
        DatabaseDescriptor.daemonInitialization();
        for (Verb request : new Verb[]{ Verb.JSON_INDEX_SEARCH_REQ, Verb.JSON_INDEX_CANCEL_REQ,
                                        Verb.JSON_INDEX_STALE_KEYS_REQ, Verb.JSON_INDEX_HELD_HINTS_REQ })
            assertEquals(request.name(), Stage.IMMEDIATE, request.stage);
        assertEquals(Stage.REQUEST_RESPONSE, Verb.JSON_INDEX_SEARCH_RSP.stage);
        assertEquals(Stage.REQUEST_RESPONSE, Verb.JSON_INDEX_HELD_HINTS_RSP.stage);

        assertEquals(Verb.Priority.P3, Verb.JSON_INDEX_SEARCH_REQ.priority);
        assertEquals(Verb.Priority.P2, Verb.JSON_INDEX_SEARCH_RSP.priority);
        assertEquals(Verb.Priority.P1, Verb.JSON_INDEX_CANCEL_REQ.priority);
        assertEquals(Verb.Priority.P2, Verb.JSON_INDEX_STALE_KEYS_REQ.priority);
        assertEquals(Verb.Priority.P2, Verb.JSON_INDEX_HELD_HINTS_REQ.priority);
        assertEquals(Verb.Priority.P2, Verb.JSON_INDEX_HELD_HINTS_RSP.priority);

        long rangeTimeout = DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS);
        assertEquals(rangeTimeout, Verb.JSON_INDEX_SEARCH_REQ.expiresAfterNanos());
        assertEquals(rangeTimeout, Verb.JSON_INDEX_SEARCH_RSP.expiresAfterNanos());
        assertEquals(rangeTimeout, Verb.JSON_INDEX_CANCEL_REQ.expiresAfterNanos());
        long rpcTimeout = DatabaseDescriptor.getRpcTimeout(NANOSECONDS);
        assertEquals(rpcTimeout, Verb.JSON_INDEX_STALE_KEYS_REQ.expiresAfterNanos());
        assertEquals(rpcTimeout, Verb.JSON_INDEX_HELD_HINTS_REQ.expiresAfterNanos());
        assertEquals(rpcTimeout, Verb.JSON_INDEX_HELD_HINTS_RSP.expiresAfterNanos());
    }

    @Test
    public void verbName()
    {
        // MUTATION_RSP is the first
        Verb v = Verb.getValues().get(0);
        assertEquals("MUTATION_RSP", v.toString());
    }

    @Test
    public void invalidVerbIdThrows()
    {
        boolean threw = false;
        try
        {
            Verb.fromId(-1);
        }
        catch (IllegalArgumentException e)
        {
            threw = true;
        }
        assertTrue("Invalid verb identifier was valid", threw);
    }

    @Test
    public void mutationVerbHasMutationHandler()
    {
        Verb mutationReqVerb = Verb.fromId(Verb.MUTATION_REQ.id);
        assertEquals(MutationVerbHandler.instance, mutationReqVerb.handler());
    }

    @Test
    public void addNewVerbWithConflictingId()
    {
        boolean threw = false;
        try
        {
            addFakeVerb(Verb.UNUSED_CUSTOM_VERB.id, "FAKE_REQ");
        }
        catch (IllegalArgumentException ex)
        {
            threw = true;
        }
        assertTrue("Expected IllegalArgumentException when adding existing verb id", threw);
    }

    @Test
    public void addingTwoVerbsHasDistinctIds()
    {
        Verb FAKE_REQ = addFakeVerb(1, "FAKE_REQ");
        assertNotEquals(null, FAKE_REQ);
        assertEquals(FAKE_REQ, Verb.fromId(FAKE_REQ.id));

        Verb FAKE_REQ2 = addFakeVerb(256, "FAKE_REQ2");
        assertEquals(FAKE_REQ2, Verb.fromId(FAKE_REQ2.id));
        assertNotEquals(FAKE_REQ, Verb.fromId(FAKE_REQ2.id));
    }

    private Verb addFakeVerb(int id, String name)
    {
        return addFakeVerb(id, name, () -> MutationVerbHandler.instance);
    }

    private Verb addFakeVerb(int id, String name, Supplier<? extends IVerbHandler<?>> handler)
    {
        return Verb.addCustomVerb(name, id, Verb.Priority.P0, VerbTimeouts.writeTimeout, Stage.MUTATION, () -> NoPayload.serializer, handler, Verb.MUTATION_RSP);
    }

    private static class CountingVerbHandler implements IVerbHandler<Integer>
    {
        public int count;
        @Override
        public void doVerb(Message<Integer> message)
        {
            count++;
        }
    }

    private static class DoubleCaller implements IVerbHandler<Integer>
    {
        IVerbHandler<Integer> handler;
        public DoubleCaller(IVerbHandler<Integer> handler)
        {
           this.handler = handler;
        }

        @Override
        public void doVerb(Message<Integer> message) throws IOException
        {
            handler.doVerb(message);
            handler.doVerb(message);
        }
    }

    @Test
    public void decorateHandler() throws IOException
    {
        CountingVerbHandler handler = new CountingVerbHandler();
        Verb decoratedVerb = addFakeVerb(23, "DECORATED_VERB", () -> handler);

        Verb.decorateHandler(Arrays.asList(decoratedVerb), (oldHandler) -> new DoubleCaller((IVerbHandler<Integer>) oldHandler));
        decoratedVerb.handler().doVerb(null);
        assertEquals(2, handler.count);
    }
}
