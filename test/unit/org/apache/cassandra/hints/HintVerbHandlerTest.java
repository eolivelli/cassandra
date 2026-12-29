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

package org.apache.cassandra.hints;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the listeners of the received hints are told.
 */
public class HintVerbHandlerTest
{
    private static final String KEYSPACE = "hint_verb_handler_test";
    private static final String TABLE = "table";

    private final List<Long> told = new ArrayList<>();
    private final LongConsumer listener = told::add;

    @BeforeClass
    public static void defineSchema()
    {
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
    }

    @After
    public void clear()
    {
        HintVerbHandler.removeListener(listener);
        MessagingService.instance().outboundSink.clear();
        HintsService.instance.deleteAllHints();
    }

    @Test
    public void listenerIsToldTheCreationTimeOfTheHintsOfThisNode() throws IOException
    {
        MessagingService.instance().outboundSink.add((message, to) -> false);
        HintVerbHandler.addListener(listener);
        long creationTime = FBUtilities.timestampMicros() / 1000 - 1234;
        HintVerbHandler.instance.doVerb(hint(StorageService.instance.getLocalHostUUID(), creationTime));
        assertThat(told).containsExactly(creationTime);
        // stored for another node
        HintVerbHandler.instance.doVerb(hint(UUID.randomUUID(), creationTime));
        assertThat(told).hasSize(1);
    }

    @Test
    public void listenerIsNotToldOfTheHintsThatThisNodeDoesNotApply() throws IOException
    {
        MessagingService.instance().outboundSink.add((message, to) -> false);
        HintVerbHandler.addListener(listener);
        UUID local = StorageService.instance.getLocalHostUUID();
        // of a table that was dropped
        HintVerbHandler.instance.doVerb(Message.out(Verb.HINT_REQ, new HintMessage(local, TableId.generate())));
        // of a token that another node owns now
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.6");
        Message<HintMessage> hint = hint(local, 1000);
        try
        {
            ring.updateNormalToken(hint.payload.hint.mutation.key().getToken(), other);
            ring.updateHostId(UUID.randomUUID(), other);
            HintVerbHandler.instance.doVerb(hint);
        }
        finally
        {
            ring.removeEndpoint(other);
        }
        assertThat(told).isEmpty();
    }

    @Test
    public void hintIsAppliedWhenAListenerThrows() throws Exception
    {
        BlockingQueue<Message<?>> sent = new LinkedBlockingQueue<>();
        MessagingService.instance().outboundSink.add((message, to) -> {
            sent.add(message);
            return false;
        });
        LongConsumer failing = creationTime -> {
            throw new IllegalStateException("test");
        };
        HintVerbHandler.addListener(failing);
        HintVerbHandler.addListener(listener);
        try
        {
            HintVerbHandler.instance.doVerb(hint(StorageService.instance.getLocalHostUUID(), 1000));
        }
        finally
        {
            HintVerbHandler.removeListener(failing);
        }
        assertThat(told).hasSize(1);
        assertThat(sent.poll(1, TimeUnit.MINUTES).verb()).isEqualTo(Verb.HINT_RSP);
    }

    private static Message<HintMessage> hint(UUID hostId, long creationTime)
    {
        Mutation mutation = new RowUpdateBuilder(Schema.instance.getTableMetadata(KEYSPACE, TABLE),
                                                 creationTime * 1000, "key").clustering("column")
                                                                            .add("val", "value")
                                                                            .build();
        return Message.out(Verb.HINT_REQ, new HintMessage(hostId, Hint.create(mutation, creationTime)));
    }
}
