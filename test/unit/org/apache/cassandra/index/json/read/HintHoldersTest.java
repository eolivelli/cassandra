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

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.hints.HintsService.HeldHints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The question about held hints when it gets no answer about them.
 */
public class HintHoldersTest
{
    private static HintHolders holders;

    private final BlockingQueue<Message<?>> sent = new LinkedBlockingQueue<>();

    @BeforeClass
    public static void install()
    {
        SchemaLoader.prepareServer();
        holders = HintHolders.install();
    }

    /** Nothing leaves the node. */
    private void keepMessages()
    {
        MessagingService.instance().outboundSink.add((message, to) -> {
            sent.add(message);
            return false;
        });
    }

    @After
    public void sendMessages()
    {
        MessagingService.instance().outboundSink.clear();
    }

    /** The holder says why it does not know, and not that it holds none. */
    @Test
    public void holderThatCannotTell() throws Exception
    {
        keepMessages();
        assertThat(answer().payload).isEqualTo(RequestFailureReason.UNKNOWN);

        StorageService.instance.getTokenMetadata().updateHostId(UUID.randomUUID(),
                                                                FBUtilities.getBroadcastAddressAndPort());
        assertThat(answer().payload).isEqualTo(HeldHints.NONE);

        HintsService.instance.shutdownBlocking();
        assertThat(answer().payload).isEqualTo(RequestFailureReason.UNKNOWN);
    }

    private Message<?> answer() throws Exception
    {
        Verb.JSON_INDEX_HELD_HINTS_REQ.handler().doVerb(
            (Message) Message.out(Verb.JSON_INDEX_HELD_HINTS_REQ, NoPayload.noPayload));
        return sent.poll(1, TimeUnit.MINUTES);
    }

    /** The asker is told once, to ask again. */
    @Test
    public void holderThatDoesNotAnswer() throws Exception
    {
        keepMessages();
        long timeout = DatabaseDescriptor.getRpcTimeout(TimeUnit.MILLISECONDS);
        DatabaseDescriptor.setRpcTimeout(100);
        try
        {
            BlockingQueue<List<HeldHints>> answers = new LinkedBlockingQueue<>();
            holders.ask(InetAddressAndPort.getByName("127.0.0.2"), held -> {
                List<HeldHints> answer = new ArrayList<>();
                answer.add(held);
                answers.add(answer);
            });
            assertThat(sent.poll(1, TimeUnit.MINUTES).verb()).isEqualTo(Verb.JSON_INDEX_HELD_HINTS_REQ);
            assertThat(answers.poll(1, TimeUnit.MINUTES)).containsExactly((HeldHints) null);
        }
        finally
        {
            DatabaseDescriptor.setRpcTimeout(timeout);
        }
    }
}
