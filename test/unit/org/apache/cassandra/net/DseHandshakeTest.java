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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoop;
import io.netty.util.concurrent.Future; // checkstyle: permit this import
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.DseFixtures.Handshake;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.HandshakeProtocol.Accept;
import org.apache.cassandra.net.HandshakeProtocol.ConfirmOutboundPre40;
import org.apache.cassandra.net.HandshakeProtocol.Initiate;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result.MessagingSuccess;
import org.apache.cassandra.net.OutboundConnectionInitiator.SslFallbackConnectionType;
import org.apache.cassandra.net.OutboundConnectionSettings.Framing;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.OutboundConnectionInitiator.initiateMessaging;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The pre-4.0 handshake of the DSE 6 compatibility mode, against the bytes real DSE nodes exchange
 * (fixtures of stage 0) and over real sockets: DSE's first message is answered with the 3.0.14 dialect and
 * the third message completes the handshake; our first message to a known DSE peer is the pre-4.0 one; a
 * DSE reply to our 4.0-style first message makes us reconnect at the dialect. With the mode off, every
 * pre-4.0 byte sequence is rejected exactly as before.
 */
public class DseHandshakeTest
{
    private static final SocketFactory factory = new SocketFactory();
    private InternodeCompatibilityMode modeBefore;

    @BeforeClass
    public static void startup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @AfterClass
    public static void cleanup() throws InterruptedException
    {
        factory.shutdownNow();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
    }

    private static void dse6()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
    }

    private static void none()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
    }

    private static byte[] bytes(ByteBuf buf)
    {
        byte[] out = new byte[buf.readableBytes()];
        buf.getBytes(buf.readerIndex(), out);
        buf.release();
        return out;
    }

    // ---- message layouts, against the captured bytes ----

    @Test
    public void dseFirstMessageIsDecodedOnlyInDse6Mode() throws Exception
    {
        for (DseVersion version : DseVersion.values())
        {
            for (Handshake captured : DseFixtures.handshakes(version))
            {
                dse6();
                Initiate initiate = Initiate.maybeDecode(Unpooled.wrappedBuffer(captured.msg1));
                assertThat(initiate).as(version + " msg1 in DSE_6").isNotNull();
                assertThat(initiate.isPre40()).isTrue();
                assertThat(initiate.requestMessagingVersion).isEqualTo(DseCompat.DSE_VERSION_BYTE);
                assertThat(initiate.type.isMessaging()).isTrue();
                assertThat(initiate.from).isNull();

                none();
                assertThat(Initiate.maybeDecode(Unpooled.wrappedBuffer(captured.msg1))).as(version + " msg1 in NONE").isNull();
            }
        }
    }

    @Test
    public void ourPre40FirstMessageRoundTrips() throws Exception
    {
        dse6();
        Initiate sent = new Initiate(DseCompat.DSE_DIALECT, null, SMALL_MESSAGES, Framing.UNPROTECTED, null);
        byte[] encoded = bytes(sent.encode());
        assertThat(encoded).hasSize(8);
        assertThat(encoded[0] & 0xFF).isEqualTo(0xCA);
        assertThat(encoded[1] & 0xFF).isEqualTo(0x55);
        // the requested version sits in bits 8-15 of the flags, no min/max
        int flags = ByteBuffer.wrap(encoded, 4, 4).getInt();
        assertThat((flags >>> 8) & 0xFF).isEqualTo(DseCompat.DSE_DIALECT);
        assertThat(flags >>> 16).isEqualTo(0);

        Initiate decoded = Initiate.maybeDecode(Unpooled.wrappedBuffer(encoded));
        assertThat(decoded).isEqualTo(sent);
        assertThat(decoded.isPre40()).isTrue();
        assertThat(decoded.requestMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);

        none();
        assertThat(Initiate.maybeDecode(Unpooled.wrappedBuffer(encoded))).isNull();
    }

    @Test
    public void ourSecondMessageToDseIsTheDialectOnly()
    {
        byte[] reply = bytes(Accept.respondPre40(DseCompat.DSE_DIALECT, Unpooled.buffer(4).alloc()));
        assertThat(reply).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
    }

    @Test
    public void thirdMessageOfDseIsDecodedAsVersionAndAddress() throws Exception
    {
        for (DseVersion version : DseVersion.values())
        {
            for (Handshake captured : DseFixtures.handshakes(version))
            {
                ConfirmOutboundPre40 confirm = ConfirmOutboundPre40.maybeDecode(Unpooled.wrappedBuffer(captured.msg3));
                assertThat(confirm).isNotNull();
                // DSE to DSE: its own version, relative << 8; the address is the connecting node, without port
                assertThat(confirm.maxMessagingVersion).isEqualTo(version.relativeMessagingVersion << 8);
                assertThat(confirm.from.getAddress().getHostAddress()).isEqualTo(captured.client);
            }
        }
        // what we send: the dialect and our address, 9 bytes for IPv4, decodable by the same reader
        InetAddressAndPort us = InetAddressAndPort.getByName("192.168.57.21:7000");
        byte[] ours = bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, us).encode());
        assertThat(ours).hasSize(9);
        ConfirmOutboundPre40 decoded = ConfirmOutboundPre40.maybeDecode(Unpooled.wrappedBuffer(ours));
        assertThat(decoded.maxMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
        assertThat(decoded.from.getAddress()).isEqualTo(us.getAddress());
    }

    @Test
    public void dseSecondMessageToOur40StyleFirstMessageMeansReconnectAtTheDialect() throws Exception
    {
        byte[] dseReply = { 0, 0, 6, 0 }; // 1536: DSE 6.9.7+, captured (A31)
        byte[] dse68Reply = { 0, 0, 4, 0 }; // 1024: DSE 6.8
        byte[] hcdReply = { 0, 0, 0, 11 };  // a peer already at the dialect

        dse6();
        for (byte[] reply : new byte[][]{ dseReply, dse68Reply, hcdReply })
        {
            Accept accept = Accept.maybeDecode(Unpooled.wrappedBuffer(reply), current_version);
            assertThat(accept).isNotNull();
            assertThat(accept.useMessagingVersion).isEqualTo(0);
            assertThat(accept.maxMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
        }
        // and to our pre-4.0 first message, the peer echoes the dialect
        Accept echoed = Accept.maybeDecode(Unpooled.wrappedBuffer(hcdReply), DseCompat.DSE_DIALECT);
        assertThat(echoed.useMessagingVersion).isEqualTo(0);
        assertThat(echoed.maxMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);

        none();
        for (byte[] reply : new byte[][]{ dse68Reply, hcdReply })
            assertThat(Accept.maybeDecode(Unpooled.wrappedBuffer(reply), current_version)).isNull();
        // a 4.0-style reply is unaffected by the mode: 8 bytes plus CRC are needed, so 4 bytes are "not yet"
        dse6();
        assertThat(Accept.maybeDecode(Unpooled.wrappedBuffer(new byte[]{ 0, 0, 0, (byte) VERSION_40 }), current_version)).isNull();
    }

    // ---- over real sockets ----

    private static InboundSockets openInbound() throws Exception
    {
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withAcceptMessaging(null));
        inbound.open();
        return inbound;
    }

    private static InetAddressAndPort bindAddress(InboundSockets inbound)
    {
        return inbound.sockets().stream().map(s -> s.settings.bindAddress).findFirst().get();
    }

    /** A DSE node connects to us: its first message, our 4-byte answer, its third message, the connection is established at 11. */
    @Test
    public void dseNodeConnectsToUs() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        // the third message carries the address only: the peer is recorded with the default storage port
        InetAddressAndPort dsePeer = InetAddressAndPort.getByAddress(InetAddressAndPort.getByName("127.0.0.77").getAddress());
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            Handshake captured = DseFixtures.handshakes(DseVersion.DSE_6_9_26).get(0);
            try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
            {
                socket.setSoTimeout(10_000);
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                DataInputStream in = new DataInputStream(socket.getInputStream());
                out.write(captured.msg1); // CA 55 2D FA 06 00 FF 00
                out.flush();
                byte[] reply = new byte[4];
                in.readFully(reply);
                assertThat(reply).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
                // DSE then confirms at the version we answered (A19 Q19.02), with its address
                out.write(bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, dsePeer).encode()));
                out.flush();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!MessagingService.instance().versions.knows(dsePeer) && System.nanoTime() < deadline)
                    Thread.sleep(20);
                assertThat(MessagingService.instance().versions.knows(dsePeer)).as("pipeline set up for the DSE peer").isTrue();
                assertThat(MessagingService.instance().versions.getRaw(dsePeer)).isEqualTo(DseCompat.DSE_DIALECT);
            }
        }
        finally
        {
            MessagingService.instance().versions.reset(dsePeer);
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /**
     * The same first message with the mode off: no answer at all (the inbound handler waits for a 4.0-style message
     * that never completes, then the handshake timeout closes the socket, exactly as before this mode existed).
     */
    @Test
    public void dseNodeIsRefusedWithTheModeOff() throws Exception
    {
        none();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            Handshake captured = DseFixtures.handshakes(DseVersion.DSE_6_9_26).get(0);
            try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
            {
                socket.setSoTimeout(2_000);
                socket.getOutputStream().write(captured.msg1);
                socket.getOutputStream().flush();
                int read;
                try
                {
                    read = socket.getInputStream().read();
                }
                catch (java.net.SocketTimeoutException e)
                {
                    read = -1; // no reply within the wait: as good as a close for this check
                }
                assertThat(read).as("no reply to a DSE first message with the mode off").isEqualTo(-1);
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /** We connect to a peer we know speaks the dialect: pre-4.0 first message, 4-byte answer, third message, success at 11. */
    @Test
    public void weConnectToADseNodeAtTheDialect() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            EventLoop eventLoop = factory.defaultGroup().next();
            Future<Result<MessagingSuccess>> future =
                initiateMessaging(eventLoop, SMALL_MESSAGES, SslFallbackConnectionType.SERVER_CONFIG,
                                  new OutboundConnectionSettings(endpoint).withDefaults(ConnectionCategory.MESSAGING),
                                  DseCompat.DSE_DIALECT,
                                  AsyncPromise.withExecutor(eventLoop));
            Result<MessagingSuccess> result = future.get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.SUCCESS);
            assertThat(result.success().messagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
            result.success().channel.close();
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /** Our 4.0-style first message reaches a DSE node: it answers its own version (1536) and we retry at the dialect. */
    @Test
    public void dseAnswerToOur40StyleMessageMakesUsRetry() throws Exception
    {
        dse6();
        try (ServerSocket fakeDse = new ServerSocket(0, 1, InetAddressAndPort.getByName("127.0.0.1").getAddress()))
        {
            Thread server = new Thread(() -> {
                try (Socket socket = fakeDse.accept())
                {
                    socket.setSoTimeout(10_000);
                    byte[] first = new byte[8];
                    new DataInputStream(socket.getInputStream()).readFully(first); // magic + flags of our 4.0-style message
                    socket.getOutputStream().write(new byte[]{ 0, 0, 6, 0 });     // DSE 6.9: 1536
                    socket.getOutputStream().flush();
                    Thread.sleep(200);
                }
                catch (IOException | InterruptedException ignore)
                {
                }
            });
            server.start();
            InetAddressAndPort endpoint = InetAddressAndPort.getByAddressOverrideDefaults(fakeDse.getInetAddress(), fakeDse.getLocalPort());
            EventLoop eventLoop = factory.defaultGroup().next();
            Future<Result<MessagingSuccess>> future =
                initiateMessaging(eventLoop, SMALL_MESSAGES, SslFallbackConnectionType.SERVER_CONFIG,
                                  new OutboundConnectionSettings(endpoint).withDefaults(ConnectionCategory.MESSAGING),
                                  AsyncPromise.withExecutor(eventLoop));
            Result<MessagingSuccess> result = future.get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.RETRY);
            assertThat(result.retry().withMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
            server.join(5_000);
        }
    }

    /** With the mode off, the same 4-byte answer is a failed handshake, as before. */
    @Test
    public void dseAnswerIsAFailureWithTheModeOff() throws Exception
    {
        none();
        try (ServerSocket fakeDse = new ServerSocket(0, 1, InetAddressAndPort.getByName("127.0.0.1").getAddress()))
        {
            Thread server = new Thread(() -> {
                try (Socket socket = fakeDse.accept())
                {
                    socket.setSoTimeout(10_000);
                    new DataInputStream(socket.getInputStream()).readFully(new byte[8]);
                    socket.getOutputStream().write(new byte[]{ 0, 0, 6, 0 });
                    socket.getOutputStream().flush();
                    Thread.sleep(200);
                }
                catch (IOException | InterruptedException ignore)
                {
                }
            });
            server.start();
            InetAddressAndPort endpoint = InetAddressAndPort.getByAddressOverrideDefaults(fakeDse.getInetAddress(), fakeDse.getLocalPort());
            EventLoop eventLoop = factory.defaultGroup().next();
            Future<Result<MessagingSuccess>> future =
                initiateMessaging(eventLoop, SMALL_MESSAGES, SslFallbackConnectionType.SERVER_CONFIG,
                                  new OutboundConnectionSettings(endpoint).withDefaults(ConnectionCategory.MESSAGING),
                                  AsyncPromise.withExecutor(eventLoop));
            assertThatThrownBy(() -> future.get(20, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
            server.join(5_000);
        }
    }

    /** The 4.0-style handshake between two nodes of this software is unchanged by the mode. */
    @Test
    public void fortyStyleHandshakeUnchangedInDse6Mode() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            EventLoop eventLoop = factory.defaultGroup().next();
            Future<Result<MessagingSuccess>> future =
                initiateMessaging(eventLoop, SMALL_MESSAGES, SslFallbackConnectionType.SERVER_CONFIG,
                                  new OutboundConnectionSettings(endpoint).withDefaults(ConnectionCategory.MESSAGING),
                                  AsyncPromise.withExecutor(eventLoop));
            Result<MessagingSuccess> result = future.get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.SUCCESS);
            assertThat(result.success().messagingVersion).isEqualTo(current_version);
            result.success().channel.close();
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    @Test
    public void streamingFromADsePeerIsRefused() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            // a pre-4.0 first message with the streaming bit (bit 3) set
            Initiate streaming = new Initiate(DseCompat.DSE_DIALECT, null, ConnectionType.STREAMING, Framing.UNPROTECTED, null);
            try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
            {
                socket.setSoTimeout(10_000);
                socket.getOutputStream().write(bytes(streaming.encode()));
                socket.getOutputStream().flush();
                assertThat(socket.getInputStream().read()).as("closed without a reply").isEqualTo(-1);
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }
}
