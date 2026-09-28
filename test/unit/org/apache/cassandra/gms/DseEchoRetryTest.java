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

package org.apache.cassandra.gms;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Bytes;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallbacks;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_DISABLE_THREAD_VALIDATION;
import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The gossiper marks a peer up when it answers an echo request, and sends one request per endpoint state of the peer. In
 * DSE 6 compatibility mode, a request an identified DSE 6 node leaves unanswered is sent again once its timeout has
 * passed, and one it refuses once a gossip interval has passed, the next time gossip brings the peer's state
 * ({@link DseEchoRetries}); any other peer, and every peer outside the mode, still gets one request per state.
 * <p>
 * The echo requests are captured and dropped before they reach the network; an answer or a failure response is
 * delivered to the callback the gossiper registered, removed first as the response handler does. The requests are timed
 * with a clock the test moves; the callbacks are registered with the real clock and the request timeout of 10 s, which
 * no test comes near, so none of them expires on its own. The storage service is not running: the peer is identified
 * as the storage service does when it reads the NET_VERSION of the peer's state ({@link DsePeers#fromGossipedNetVersion}).
 */
public class DseEchoRetryTest
{
    private static final List<Token> TOKENS = Collections.singletonList(Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes("k")));
    private static final long REQUEST_TIMEOUT_MILLIS = 10_000;
    /** What DSE 6.8 gossips as its NET_VERSION: its relative messaging version shifted by 8 bits (A04). */
    private static final int DSE_6_8_NET_VERSION = DseVersion.DSE_6_8_65.relativeMessagingVersion << 8;

    private static InetAddressAndPort peer;

    private final VersionedValue.VersionedValueFactory factory = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
    /** The echo requests sent to the peer, each with the callback registered for it, in order. */
    private final List<Sent> echoes = new CopyOnWriteArrayList<>();
    private final BiPredicate<Message<?>, InetAddressAndPort> captureToPeer = this::capture;
    private final Logger retriesLogger = (Logger) LoggerFactory.getLogger(DseEchoRetries.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final AtomicLong clockNanos = new AtomicLong(TimeUnit.DAYS.toNanos(1));

    private InternodeCompatibilityMode modeBefore;
    private long requestTimeoutBefore;
    private Level levelBefore;
    private int generation;
    private int heartbeat;

    private static final class Sent
    {
        final Message<?> message;
        final RequestCallbacks.CallbackInfo callback;

        Sent(Message<?> message, RequestCallbacks.CallbackInfo callback)
        {
            this.message = message;
            this.callback = callback;
        }
    }

    @BeforeClass
    public static void startup() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        peer = InetAddressAndPort.getByName("127.0.0.221");
        // the gossiper checks that state changes run on the gossip stage; the property is read when the class initialises
        try (WithProperties properties = new WithProperties().set(GOSSIP_DISABLE_THREAD_VALIDATION, true))
        {
            Gossiper.instance.getClass();
        }
    }

    @Before
    public void setUp()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        requestTimeoutBefore = DatabaseDescriptor.getRpcTimeout(TimeUnit.MILLISECONDS);
        DatabaseDescriptor.setRpcTimeout(REQUEST_TIMEOUT_MILLIS);
        DsePeers.reset();
        Gossiper.instance.unsafeAnnulEndpoint(peer);
        Gossiper.instance.dseEchoRetries.setClock(clockNanos::get);
        MessagingService.instance().outboundSink.add(captureToPeer);
        levelBefore = retriesLogger.getLevel();
        retriesLogger.setLevel(Level.DEBUG);
        logged.start();
        retriesLogger.addAppender(logged);
        generation = (int) FBUtilities.now().getEpochSecond();
        heartbeat = 1;
    }

    @After
    public void tearDown()
    {
        retriesLogger.detachAppender(logged);
        logged.stop();
        retriesLogger.setLevel(levelBefore);
        MessagingService.instance().outboundSink.remove(captureToPeer);
        for (Sent echo : echoes)
            MessagingService.instance().callbacks.remove(echo.message.id(), peer);
        Gossiper.instance.dseEchoRetries.setClock(Clock.Global::nanoTime);
        Gossiper.instance.unsafeAnnulEndpoint(peer);
        DsePeers.reset();
        DatabaseDescriptor.setRpcTimeout(requestTimeoutBefore);
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
    }

    /** Captures and drops every message to the peer; the callback of a request is registered before it is sent. */
    private boolean capture(Message<?> message, InetAddressAndPort to)
    {
        if (!peer.equals(to))
            return true;
        if (message.verb() == Verb.ECHO_REQ)
            echoes.add(new Sent(message, MessagingService.instance().callbacks.get(message.id(), to)));
        return false;
    }

    private static void mode(InternodeCompatibilityMode mode)
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(mode);
    }

    /** Gossip brings the peer's state with the given status, the current generation and a new heartbeat. */
    private void gossip(VersionedValue status)
    {
        EndpointState state = new EndpointState(new HeartBeatState(generation, heartbeat++));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
        Gossiper.instance.applyStateLocally(ImmutableMap.of(peer, state));
    }

    private void gossipNormal()
    {
        gossip(factory.normal(TOKENS));
    }

    /**
     * The peer restarts: a new generation, first gossiped with a dead state (hibernating here), as in the lab, where this
     * node logged "Not marking ... alive due to dead state" for the first state of the restarted DSE node.
     */
    private void restartedInADeadState()
    {
        generation++;
        gossip(factory.hibernate(true));
    }

    private void advanceMillis(long millis)
    {
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }

    /** Moves the clock just short of the request timeout: the last request is not due. */
    private void justBeforeTheRequestTimeout()
    {
        advanceMillis(REQUEST_TIMEOUT_MILLIS - 1);
    }

    /** Moves the clock past the request timeout of the last request. */
    private void afterTheRequestTimeout()
    {
        advanceMillis(REQUEST_TIMEOUT_MILLIS + 1);
    }

    private void afterAGossipInterval()
    {
        advanceMillis(Gossiper.intervalInMillis + 1);
    }

    /** The peer answers the request: the response handler removes its callback and passes the answer on. */
    private static void answer(Sent echo)
    {
        assertThat(echo.callback).as("callback of the echo request").isNotNull();
        MessagingService.instance().callbacks.remove(echo.message.id(), peer);
        echo.callback.callback.onResponse(echo.message.emptyResponse());
    }

    /**
     * The peer refuses the request, as DSE does while it is not ready to answer echo requests: the response handler
     * removes its callback and passes the failure on.
     */
    private static void refuse(Sent echo)
    {
        assertThat(echo.callback).as("callback of the echo request").isNotNull();
        MessagingService.instance().callbacks.remove(echo.message.id(), peer);
        echo.callback.callback.onFailure(peer, RequestFailureReason.UNKNOWN);
    }

    /**
     * True when the echo request asks for a failure response: its callback handles failures and the message carries the
     * failure-callback flag (bit 0 of the flags, {@code MessageFlag.CALL_BACK_ON_FAILURE}) and, in DSE 6 compatibility
     * mode, serialized at messaging version 11, the failure-callback param ({@code CAL_BAC} as a flag param: the UTF-8 key,
     * an int length 1 and the byte 0, A02 Q02.12); false when none of them is the case.
     */
    private static boolean asksForAFailureResponse(Sent echo) throws Exception
    {
        boolean invokeOnFailure = echo.callback.callback.invokeOnFailure();
        assertThat((echo.message.header.flags() & 1) != 0).as("the flag of the message matches the callback")
                                                          .isEqualTo(invokeOnFailure);
        if (!DatabaseDescriptor.isDse6CompatibilityMode())
            return invokeOnFailure; // the pre-4.0 layout exists only in the mode
        byte[] param;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUTF("CAL_BAC");
            out.writeInt(1);
            out.writeByte(0);
            param = out.toByteArray();
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(echo.message, out, VERSION_3014);
            assertThat(Bytes.indexOf(out.toByteArray(), param) >= 0).as("the param on the wire matches the callback")
                                                                    .isEqualTo(invokeOnFailure);
        }
        return invokeOnFailure;
    }

    /** The peer is identified as a DSE node by the NET_VERSION of its state, as the storage service does. */
    private static void identifiedByItsNetVersion()
    {
        DsePeers.fromGossipedNetVersion(peer, DSE_6_8_NET_VERSION);
        assertThat(DsePeers.isDse(peer)).isTrue();
    }

    private static boolean isUp()
    {
        return Gossiper.instance.isAlive(peer);
    }

    /** The attempt number of the last request recorded for the peer, 0 when none is. */
    private static int recordedAttempt()
    {
        return Gossiper.instance.dseEchoRetries.recordedAttempt(peer);
    }

    private List<String> lines(Level level)
    {
        return logged.list.stream()
                          .filter(event -> event.getLevel() == level)
                          .map(ILoggingEvent::getFormattedMessage)
                          .collect(Collectors.toList());
    }

    private static String retryLine(String what, long millisAgo, int attempt)
    {
        return "DSE 6 compatibility mode: DSE node " + peer + ' ' + what + " the echo request sent " + millisAgo +
               " ms ago; sending it again (attempt " + attempt + "), since it stays down until one is answered";
    }

    /**
     * The lab sequence: a DSE node restarts, gossips a dead state under the new generation ("Not marking alive due to dead
     * state"), then NORMAL under the same generation; the echo request sent then gets no answer. It is sent again once the
     * request timeout has passed, not before, and the answer marks the node up, with one info line; no further request
     * follows, and the next state counts its attempts from 1 again. The requests to the identified DSE node ask for a
     * failure response.
     */
    @Test
    public void testUnansweredEchoToDseNodeIsSentAgainAndMarksItUp() throws Exception
    {
        mode(InternodeCompatibilityMode.DSE_6);
        gossipNormal();
        assertThat(asksForAFailureResponse(echoes.get(0))).as("not identified yet: sent as upstream").isFalse();
        identifiedByItsNetVersion();
        answer(echoes.get(0));
        assertThat(isUp()).isTrue();

        restartedInADeadState();
        assertThat(isUp()).isFalse();
        assertThat(echoes).hasSize(1);
        assertThat(recordedAttempt()).isZero();

        gossipNormal();
        assertThat(echoes).as("the echo request on NORMAL").hasSize(2);
        assertThat(asksForAFailureResponse(echoes.get(1))).as("identified: asks for a failure response").isTrue();
        assertThat(recordedAttempt()).isEqualTo(1);
        justBeforeTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).as("not sent again before the request timeout").hasSize(2);

        advanceMillis(2);
        gossipNormal();
        assertThat(echoes).as("sent again after the request timeout").hasSize(3);
        assertThat(recordedAttempt()).isEqualTo(2);
        assertThat(isUp()).isFalse();
        assertThat(lines(Level.DEBUG)).containsExactly(retryLine("did not answer", REQUEST_TIMEOUT_MILLIS + 1, 2));
        assertThat(lines(Level.INFO)).isEmpty();

        answer(echoes.get(2));
        assertThat(isUp()).isTrue();
        assertThat(recordedAttempt()).isZero();
        assertThat(lines(Level.INFO)).containsExactly("DSE 6 compatibility mode: DSE node " + peer +
                                                      " answered the echo request sent again (attempt 2); marking it up");

        afterTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).as("no request to a node that is up").hasSize(3);

        restartedInADeadState();
        gossipNormal();
        assertThat(echoes).as("the echo request for the next state").hasSize(4);
        assertThat(recordedAttempt()).isEqualTo(1);
    }

    /**
     * The timeout that counts is the one the request was sent with: a request sent with a short timeout is due after it
     * even once the request timeout was raised, and one sent with the raised timeout is not due before that.
     */
    @Test
    public void testTheTimeoutOfTheRequestCounts()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        DatabaseDescriptor.setRpcTimeout(REQUEST_TIMEOUT_MILLIS * 6);
        afterTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).as("due after the timeout it was sent with").hasSize(2);

        advanceMillis(REQUEST_TIMEOUT_MILLIS * 6 - 1);
        gossipNormal();
        assertThat(echoes).as("sent with the raised timeout: not due just before it").hasSize(2);

        advanceMillis(2);
        gossipNormal();
        assertThat(echoes).as("due after the raised timeout").hasSize(3);
    }

    /**
     * A DSE node refusing the request with a failure response (A04: while it is not ready to answer echo requests) gets it
     * again a gossip interval after it was sent, without waiting for the request timeout; a late refusal of an earlier
     * request does not make the last one due.
     */
    @Test
    public void testRefusedEchoToDseNodeIsSentAgainAfterAGossipInterval()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        refuse(echoes.get(0));
        advanceMillis(Gossiper.intervalInMillis - 1);
        gossipNormal();
        assertThat(echoes).as("not sent again within a gossip interval").hasSize(1);

        advanceMillis(2);
        gossipNormal();
        assertThat(echoes).as("sent again after a gossip interval").hasSize(2);
        assertThat(recordedAttempt()).isEqualTo(2);
        assertThat(lines(Level.DEBUG)).containsExactly(retryLine("refused (UNKNOWN)", Gossiper.intervalInMillis + 1, 2));

        echoes.get(0).callback.callback.onFailure(peer, RequestFailureReason.UNKNOWN);
        afterAGossipInterval();
        gossipNormal();
        assertThat(echoes).as("the last request was not refused").hasSize(2);

        answer(echoes.get(1));
        assertThat(isUp()).isTrue();
    }

    /**
     * The failure response a DSE node sends at messaging version 11 (A02, A03 Q03.03: the FAIL flag and the 2-byte
     * FAIL_REASON param, no payload) is decoded as a failure and reaches the callback of the echo request with its reason,
     * which makes it due after a gossip interval. DSE sends it as INTERNAL_RESPONSE (A03 Q03.03, A13); REQUEST_RESPONSE,
     * which A02 names, is decoded the same way. The layout comes from those answers, not from a capture yet.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testDseFailureResponseAtTheDialectReachesTheCallback() throws Exception
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        for (Verb responseVerb : new Verb[]{ Verb.INTERNAL_RSP, Verb.REQUEST_RSP })
        {
            Sent echo = echoes.get(echoes.size() - 1);
            Message<?> failure = deserializeAtTheDialect(dseFailureResponse(echo.message.id(), responseVerb.id));
            assertThat(failure.verb()).as(responseVerb.toString()).isEqualTo(Verb.FAILURE_RSP);
            // dispatched as the inbound path does: the handler of FAILURE_RSP is the response handler
            ((IVerbHandler<Object>) failure.verb().handler()).doVerb((Message<Object>) failure);
            assertThat(MessagingService.instance().callbacks.get(echo.message.id(), peer)).as("callback used").isNull();

            int before = echoes.size();
            afterAGossipInterval();
            gossipNormal();
            assertThat(echoes).as("sent again after the failure response as " + responseVerb).hasSize(before + 1);
            assertThat(lines(Level.DEBUG)).last()
                                          .isEqualTo(retryLine("refused (UNKNOWN)", Gossiper.intervalInMillis + 1, before + 1));
        }
    }

    /** A DSE failure response at messaging version 11 to the request {@code id}, laid out as DSE sends it. */
    private static byte[] dseFailureResponse(long id, int verbId) throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeInt(0xCA552DFA);
            out.writeInt((int) id);
            out.writeInt((int) FBUtilities.now().toEpochMilli());
            byte[] address = peer.getAddress().getAddress();
            out.writeByte(address.length);
            out.write(address);
            out.writeInt(verbId);
            out.writeInt(2);
            out.writeUTF("FAIL");
            out.writeInt(1);
            out.writeByte(0);
            out.writeUTF("FAIL_REASON");
            out.writeInt(2);
            out.writeShort(RequestFailureReason.UNKNOWN.code);
            out.writeInt(0);
            return out.toByteArray();
        }
    }

    private static Message<?> deserializeAtTheDialect(byte[] bytes) throws Exception
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            Message<?> message = Message.serializer.deserialize(in, peer, VERSION_3014);
            assertThat(in.available()).isZero();
            return message;
        }
    }

    /**
     * The debug line of the retries is logged for attempts 2 and 3, then every tenth, while a DSE node keeps refusing the
     * requests.
     */
    @Test
    public void testRetriesAreLoggedForTheFirstAttemptsThenEveryTenth()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        for (int attempt = 2; attempt <= 21; attempt++)
        {
            refuse(echoes.get(echoes.size() - 1));
            afterAGossipInterval();
            gossipNormal();
        }
        assertThat(echoes).hasSize(21);
        assertThat(recordedAttempt()).isEqualTo(21);
        String refused = "refused (UNKNOWN)";
        long ago = Gossiper.intervalInMillis + 1;
        assertThat(lines(Level.DEBUG)).containsExactly(retryLine(refused, ago, 2), retryLine(refused, ago, 3),
                                                       retryLine(refused, ago, 10), retryLine(refused, ago, 20));
    }

    /**
     * A request to an identified DSE node that this node drops (its connection closed with the request queued) or that
     * expires in the outbound queue reaches the callback as TIMEOUT, through the request callbacks, and is sent again
     * after a gossip interval, with its own debug line.
     */
    @Test
    public void testRequestDroppedOrExpiredOnThisNode()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        MessagingService.instance().callbacks.onDiscardOnClose(echoes.get(0).message, peer);
        awaitTheFailureOfTheLastRequest();
        afterAGossipInterval();
        gossipNormal();
        assertThat(echoes).as("sent again after its drop").hasSize(2);

        MessagingService.instance().callbacks.onExpired(echoes.get(1).message, peer);
        awaitTheFailureOfTheLastRequest();
        afterAGossipInterval();
        gossipNormal();
        assertThat(echoes).as("sent again after its expiry").hasSize(3);

        String dropped = "did not answer (the request expired or was dropped on this node)";
        long ago = Gossiper.intervalInMillis + 1;
        assertThat(lines(Level.DEBUG)).containsExactly(retryLine(dropped, ago, 2), retryLine(dropped, ago, 3));
    }

    /** The request callbacks report the failure of the last request (asynchronously) as TIMEOUT. */
    private static void awaitTheFailureOfTheLastRequest()
    {
        Util.spinAssertEquals(RequestFailureReason.TIMEOUT, () -> Gossiper.instance.dseEchoRetries.recordedFailure(peer), 5);
    }

    /**
     * A request sent without the flag (to a DSE node not identified yet) that this node drops is not reported to its
     * callback, as upstream: it waits for its timeout.
     */
    @Test
    public void testRequestWithoutTheFlagDroppedOnThisNode() throws Exception
    {
        mode(InternodeCompatibilityMode.DSE_6);
        gossipNormal();
        identifiedByItsNetVersion();
        assertThat(asksForAFailureResponse(echoes.get(0))).isFalse();
        MessagingService.instance().callbacks.onDiscardOnClose(echoes.get(0).message, peer);
        // the callback is removed, and with invokeOnFailure false nothing is submitted to report the failure
        assertThat(MessagingService.instance().callbacks.get(echoes.get(0).message.id(), peer)).isNull();
        afterAGossipInterval();
        gossipNormal();
        assertThat(echoes).as("not sent again within its timeout").hasSize(1);
        assertThat(Gossiper.instance.dseEchoRetries.recordedFailure(peer)).isNull();

        advanceMillis(REQUEST_TIMEOUT_MILLIS);
        gossipNormal();
        assertThat(echoes).as("sent again after its timeout").hasSize(2);
        long ago = REQUEST_TIMEOUT_MILLIS + Gossiper.intervalInMillis + 1;
        assertThat(lines(Level.DEBUG)).containsExactly(retryLine("did not answer", ago, 2));
    }

    /**
     * A late answer to the first request, in the window where its callback expired but was not reaped yet, marks the node
     * up too, without the info line; the one sent again finds nothing to do.
     */
    @Test
    public void testLateAnswerToTheFirstRequest()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        afterTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).hasSize(2);

        answer(echoes.get(0));
        assertThat(isUp()).isTrue();
        assertThat(recordedAttempt()).isZero();
        answer(echoes.get(1));
        assertThat(isUp()).isTrue();
        assertThat(lines(Level.INFO)).isEmpty();
    }

    /**
     * Outside the mode the request is sent once per state, as upstream, without asking for a failure response, also after
     * a failure response or the request timeout, and for a peer identified as a DSE node while the mode was on; nothing is
     * recorded or logged.
     */
    @Test
    public void testNoneModeSendsOneRequestPerState() throws Exception
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        mode(InternodeCompatibilityMode.NONE);
        gossipNormal();
        assertThat(asksForAFailureResponse(echoes.get(0))).isFalse();
        refuse(echoes.get(0));
        afterAGossipInterval();
        afterTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).hasSize(1);
        assertThat(isUp()).isFalse();
        assertThat(recordedAttempt()).isZero();

        // a new state gets its own request, as upstream
        restartedInADeadState();
        gossipNormal();
        assertThat(echoes).hasSize(2);
        answer(echoes.get(1));
        assertThat(isUp()).isTrue();
        assertThat(recordedAttempt()).isZero();
        assertThat(logged.list).isEmpty();
    }

    /**
     * In the mode, a peer not identified as a DSE node (HCD 1.2, this software) gets one request per state, without the
     * failure-callback flag.
     */
    @Test
    public void testPeerNotIdentifiedAsDseGetsOneRequestPerState() throws Exception
    {
        mode(InternodeCompatibilityMode.DSE_6);
        DsePeers.presume(peer, "stored release 4.0.0.6865");
        gossipNormal();
        assertThat(asksForAFailureResponse(echoes.get(0))).isFalse();
        refuse(echoes.get(0));
        afterAGossipInterval();
        afterTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).as("presumed").hasSize(1);

        identifiedByItsNetVersion();
        DsePeers.fromGossipedNetVersion(peer, 12);
        assertThat(DsePeers.isDse(peer)).isFalse();
        afterTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).as("identified, then cleared by gossip").hasSize(1);
        assertThat(isUp()).isFalse();
    }

    /** A DSE node identified after the first request (by the state the request was sent for) still gets it again. */
    @Test
    public void testIdentifiedAfterTheFirstRequest() throws Exception
    {
        mode(InternodeCompatibilityMode.DSE_6);
        gossipNormal();
        identifiedByItsNetVersion();
        afterTheRequestTimeout();
        gossipNormal();
        assertThat(echoes).hasSize(2);
        assertThat(asksForAFailureResponse(echoes.get(1))).isTrue();
        answer(echoes.get(1));
        assertThat(isUp()).isTrue();
    }

    /** A dead state stops the requests: the peer is marked down, its record dropped, and nothing is sent again. */
    @Test
    public void testDeadStateStopsTheRequests()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        assertThat(recordedAttempt()).isEqualTo(1);

        restartedInADeadState();
        assertThat(recordedAttempt()).isZero();
        afterTheRequestTimeout();
        gossip(factory.hibernate(true));
        assertThat(echoes).hasSize(1);
        assertThat(isUp()).isFalse();
    }

    /** A removed node is forgotten with its record, so nothing is sent again for a node that left. */
    @Test
    public void testRemovedNodeDropsTheRecord()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        assertThat(recordedAttempt()).isEqualTo(1);

        Gossiper.instance.removeEndpoint(peer);
        assertThat(recordedAttempt()).isZero();
        assertThat(DsePeers.isDse(peer)).isFalse();
    }

    /** An evicted node is forgotten with its record too. */
    @Test
    public void testEvictedNodeDropsTheRecord()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        assertThat(recordedAttempt()).isEqualTo(1);

        Gossiper.instance.evictFromMembership(peer);
        assertThat(recordedAttempt()).isZero();
        assertThat(DsePeers.isDse(peer)).isFalse();
        assertThat(Gossiper.instance.getEndpointStateMap()).doesNotContainKey(peer);
    }

    /** The test cleanup of the gossiper drops the records. */
    @Test
    public void testClearUnsafeDropsTheRecords()
    {
        mode(InternodeCompatibilityMode.DSE_6);
        identifiedByItsNetVersion();
        gossipNormal();
        assertThat(recordedAttempt()).isEqualTo(1);

        Gossiper.instance.clearUnsafe();
        assertThat(recordedAttempt()).isZero();
    }
}
