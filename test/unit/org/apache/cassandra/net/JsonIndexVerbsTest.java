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

package org.apache.cassandra.net;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.IncompatibleSchemaException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StringSerializer;

import static org.apache.cassandra.net.MessagingService.current_version;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonIndexVerbsTest
{
    private static final Verb[] REQUESTS = { Verb.JSON_INDEX_SEARCH_REQ, Verb.JSON_INDEX_CANCEL_REQ,
                                             Verb.JSON_INDEX_STALE_KEYS_REQ, Verb.JSON_INDEX_HELD_HINTS_REQ };

    @BeforeClass
    public static void startup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void uninstall()
    {
        JsonIndexVerbs.searchRequest.uninstall();
        JsonIndexVerbs.searchResponse.uninstall();
        JsonIndexVerbs.cancelRequest.uninstall();
        JsonIndexVerbs.staleKeysRequest.uninstall();
        JsonIndexVerbs.heldHintsRequest.uninstall();
        JsonIndexVerbs.heldHintsResponse.uninstall();
    }

    /**
     * Each request reaches the handler that was installed for its verb, and the answers are read back.
     */
    @Test
    public void installedHandlersReceiveTheirMessages() throws IOException
    {
        List<String> received = new ArrayList<>();
        JsonIndexVerbs.<String, String>installSearch(StringSerializer.serializer, StringSerializer.serializer,
                                                     message -> received.add("search " + message.payload));
        JsonIndexVerbs.<String>installCancel(StringSerializer.serializer,
                                             message -> received.add("cancel " + message.payload));
        JsonIndexVerbs.<String>installStaleKeys(StringSerializer.serializer,
                                                message -> received.add("stale " + message.payload));
        JsonIndexVerbs.<String, String>installHeldHints(StringSerializer.serializer, StringSerializer.serializer,
                                                        message -> received.add("hints " + message.payload));
        for (Verb verb : REQUESTS)
            verb.handler().doVerb(roundTrip(Message.out(verb, "payload")));
        assertThat(received).containsExactly("search payload", "cancel payload", "stale payload",
                                             "hints payload");

        assertAnswer(Verb.JSON_INDEX_SEARCH_REQ, Verb.JSON_INDEX_SEARCH_RSP);
        assertAnswer(Verb.JSON_INDEX_HELD_HINTS_REQ, Verb.JSON_INDEX_HELD_HINTS_RSP);
    }

    private static void assertAnswer(Verb requestVerb, Verb answerVerb) throws IOException
    {
        Message<Object> request = roundTrip(Message.out(requestVerb, "payload"));
        Message<Object> answer = roundTrip(request.responseWith("answer"));
        assertThat(answer.verb()).isEqualTo(answerVerb);
        assertThat(answer.payload).isEqualTo("answer");
    }

    /**
     * On a node that has opened no JSON index the message fails as one about an unknown table does.
     */
    @Test
    public void nodeWithoutAnIndexRefusesTheMessages()
    {
        for (Verb verb : REQUESTS)
        {
            assertThatThrownBy(() -> verb.serializer().deserialize(new DataInputBuffer(new byte[8]), current_version))
            .isInstanceOf(IncompatibleSchemaException.class)
            .satisfies(e -> assertThat(RequestFailureReason.forException(e))
                            .isEqualTo(RequestFailureReason.INCOMPATIBLE_SCHEMA));
        }
    }

    /**
     * The same over the network, for messages of the small and of the large connection: the sender has the reason at
     * once, and its connections go on.
     */
    @Test
    public void connectionStaysUpWhenAMessageIsRefused() throws Exception
    {
        MessagingService messaging = MessagingService.instance();
        messaging.listen();
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        for (Verb verb : REQUESTS)
        {
            IVersionedAsymmetricSerializer<Object, Object> uninstalled = verb.serializer();
            Supplier<? extends IVersionedAsymmetricSerializer<?, ?>> original =
                verb.unsafeSetSerializer(() -> new IVersionedAsymmetricSerializer<byte[], Object>()
                {
                    @Override
                    public void serialize(byte[] payload, DataOutputPlus out, int version) throws IOException
                    {
                        out.write(payload);
                    }

                    @Override
                    public Object deserialize(DataInputPlus in, int version) throws IOException
                    {
                        return uninstalled.deserialize(in, version);
                    }

                    @Override
                    public long serializedSize(byte[] payload, int version)
                    {
                        return payload.length;
                    }
                });
            try
            {
                for (int size : new int[]{ 100, 200_000 })
                    assertThat(send(Message.out(verb, new byte[size]), node).get(1, TimeUnit.MINUTES))
                    .as("%s of %s bytes", verb, size).isEqualTo(RequestFailureReason.INCOMPATIBLE_SCHEMA);
            }
            finally
            {
                verb.unsafeSetSerializer(original);
            }
        }
        assertThat(send(Message.out(Verb.PING_REQ, PingRequest.forSmall), node).get(1, TimeUnit.MINUTES))
        .isEqualTo("answered");
        assertThat(send(Message.out(Verb.PING_REQ, PingRequest.forLarge), node).get(1, TimeUnit.MINUTES))
        .isEqualTo("answered");
        OutboundConnections connections = messaging.channelManagers.get(node);
        assertThat(connections.small.successfulConnections()).isEqualTo(1);
        assertThat(connections.large.successfulConnections()).isEqualTo(1);
    }

    /** @return completed with the reason of the failure, or with "answered" */
    private static CompletableFuture<Object> send(Message<?> message, InetAddressAndPort to)
    {
        CompletableFuture<Object> outcome = new CompletableFuture<>();
        MessagingService.instance().sendWithCallback(message, to, new RequestCallback<Object>()
        {
            @Override
            public void onResponse(Message<Object> answer)
            {
                outcome.complete("answered");
            }

            @Override
            public boolean invokeOnFailure()
            {
                return true;
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
            {
                outcome.complete(reason);
            }
        });
        return outcome;
    }

    @Test
    public void secondInstallationIsRefused() throws IOException
    {
        List<String> received = new ArrayList<>();
        JsonIndexVerbs.<String>installCancel(StringSerializer.serializer, message -> received.add("first"));
        assertThatThrownBy(() -> JsonIndexVerbs.<String>installCancel(StringSerializer.serializer,
                                                                      message -> received.add("second")))
        .isInstanceOf(IllegalStateException.class);
        Verb.JSON_INDEX_CANCEL_REQ.handler().doVerb(roundTrip(Message.out(Verb.JSON_INDEX_CANCEL_REQ, "payload")));
        assertThat(received).containsExactly("first");
        assertThatThrownBy(() -> JsonIndexVerbs.<String>installStaleKeys(StringSerializer.serializer, null))
        .isInstanceOf(NullPointerException.class);
    }

    @Test
    public void nodesOfOlderReleasesAreNotSentTheVerbs() throws Exception
    {
        assertThat(JsonIndexVerbs.isKnownBy(FBUtilities.getBroadcastAddressAndPort())).isTrue();
        assertThat(isKnownByNodeOf(FBUtilities.getReleaseVersionString())).isTrue();
        assertThat(isKnownByNodeOf("5.0.7.0-SNAPSHOT")).isTrue();
        assertThat(isKnownByNodeOf("5.0.8.0")).isTrue();
        assertThat(isKnownByNodeOf("5.1.0.0")).isTrue();
        assertThat(isKnownByNodeOf("5.0.6.9")).isFalse();
        assertThat(isKnownByNodeOf("4.0.11.0")).isFalse();
        // the release of a DSE 6.9 node
        assertThat(isKnownByNodeOf("4.0.0.6926")).isFalse();
        // gossip does not know the node
        assertThat(JsonIndexVerbs.isKnownBy(InetAddressAndPort.getByName("127.0.0.92"))).isFalse();
        // releases of Apache Cassandra
        for (String release : new String[]{ "5.0.7", "5.0.8", "5.0.9", "6.0-alpha2", "6.0.0" })
            assertThat(isKnownByNodeOf(release)).as(release).isFalse();
    }

    private static boolean isKnownByNodeOf(String release) throws Exception
    {
        InetAddressAndPort node = InetAddressAndPort.getByName("127.0.0.91");
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        state.addApplicationState(ApplicationState.RELEASE_VERSION,
                                  VersionedValue.unsafeMakeVersionedValue(release, 1));
        Gossiper.instance.endpointStateMap.put(node, state);
        try
        {
            return JsonIndexVerbs.isKnownBy(node);
        }
        finally
        {
            Gossiper.instance.endpointStateMap.remove(node);
        }
    }

    private static Message<Object> roundTrip(Message<?> message) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, current_version);
            assertThat(out.getLength()).isEqualTo(message.serializedSize(current_version));
            return Message.serializer.deserialize(new DataInputBuffer(out.toByteArray()),
                                                  FBUtilities.getBroadcastAddressAndPort(), current_version);
        }
    }
}
