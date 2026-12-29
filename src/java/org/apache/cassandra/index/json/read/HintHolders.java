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

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.hints.HintsEndpointProvider;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.hints.HintsService.HeldHints;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.JsonIndexVerbs;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;

/**
 * The other nodes, each of which can hold hints for this one: every node coordinates writes, whatever it replicates.
 */
interface HintHolders
{
    /**
     * @return the other nodes, and whether each can be asked: it is up, and of a release that knows the question
     */
    Map<InetAddressAndPort, Boolean> others();

    /**
     * Asks a node what it holds for this one.
     *
     * @param answer called once, on any thread, with null when no answer came
     */
    void ask(InetAddressAndPort holder, Consumer<HeldHints> answer);

    /**
     * Answers the questions of the others from now on. To be called once.
     *
     * @return the nodes of the ring
     */
    static HintHolders install()
    {
        JsonIndexVerbs.installHeldHints(NoPayload.serializer, HeldHintsSerializer.instance, Ring::answer);
        return new Ring();
    }

    /** The nodes that this one knows, by their messages. */
    final class Ring implements HintHolders
    {
        private Ring()
        {
        }

        @Override
        public Map<InetAddressAndPort, Boolean> others()
        {
            // those that were in the ring at the last start are known before gossip tells that they are up
            Set<InetAddressAndPort> nodes = new HashSet<>(StorageService.instance.getTokenMetadata().getAllEndpoints());
            nodes.addAll(Gossiper.instance.getLiveMembers());
            nodes.remove(FBUtilities.getBroadcastAddressAndPort());
            Map<InetAddressAndPort, Boolean> others = new HashMap<>();
            for (InetAddressAndPort node : nodes)
                others.put(node, Gossiper.instance.isAlive(node) && JsonIndexVerbs.isKnownBy(node));
            return others;
        }

        @Override
        public void ask(InetAddressAndPort holder, Consumer<HeldHints> answer)
        {
            Message<NoPayload> question = Message.outWithFlag(Verb.JSON_INDEX_HELD_HINTS_REQ, NoPayload.noPayload,
                                                              MessageFlag.CALL_BACK_ON_FAILURE);
            MessagingService.instance().sendWithCallback(question, holder, new RequestCallback<HeldHints>()
            {
                @Override
                public void onResponse(Message<HeldHints> message)
                {
                    answer.accept(message.payload);
                }

                @Override
                public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
                {
                    answer.accept(null);
                }

                @Override
                public boolean invokeOnFailure()
                {
                    return true;
                }
            });
        }

        private static void answer(Message<NoPayload> question)
        {
            UUID hostId = HintsEndpointProvider.instance.hostForEndpoint(question.from());
            if (hostId == null)
            {
                fail(question);
                return;
            }
            try
            {
                HintsService.instance.heldHints(hostId).addCallback((held, failure) -> {
                    if (failure == null)
                        MessagingService.instance().send(question.responseWith(held), question.respondTo());
                    else
                        fail(question);
                });
            }
            catch (Throwable t)
            {
                // as when the hints were stopped
                JVMStabilityInspector.inspectThrowable(t);
                fail(question);
            }
        }

        private static void fail(Message<NoPayload> question)
        {
            MessagingService.instance().send(question.failureResponse(RequestFailureReason.UNKNOWN),
                                             question.respondTo());
        }
    }

    /** Written by its ordinal. */
    final class HeldHintsSerializer implements IVersionedSerializer<HeldHints>
    {
        static final HeldHintsSerializer instance = new HeldHintsSerializer();
        private static final HeldHints[] VALUES = HeldHints.values();

        @Override
        public void serialize(HeldHints held, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(held.ordinal());
        }

        @Override
        public HeldHints deserialize(DataInputPlus in, int version) throws IOException
        {
            int ordinal = in.readUnsignedByte();
            if (ordinal >= VALUES.length)
                throw new IOException("Unknown answer about held hints: " + ordinal);
            return VALUES[ordinal];
        }

        @Override
        public long serializedSize(HeldHints held, int version)
        {
            return TypeSizes.BYTE_SIZE;
        }
    }
}
