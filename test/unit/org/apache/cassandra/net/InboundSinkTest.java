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
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.Ticker;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.IndexRangeIncompleteException;
import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * How {@link InboundSink#accept} answers and logs the failure of a message handler.
 */
public class InboundSinkTest
{
    private static final InetAddressAndPort PEER = peer();

    private final List<Message<?>> sent = new CopyOnWriteArrayList<>();
    // never goes back, so that the limits of a test do not depend on the tests that ran before it
    private static final AtomicLong NOW_NANOS = new AtomicLong(TimeUnit.DAYS.toNanos(1));
    private Logger expectedLogger;
    private Logger sinkLogger;
    private ListAppender<ILoggingEvent> appender;

    @BeforeClass
    public static void setUpClass()
    {
        // the rate-limited loggers are built later, so their statements expire by the same clock
        NoSpamLogger.unsafeSetTicker(NOW_NANOS::get);
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp()
    {
        MessagingService.instance().outboundSink.add((message, to) -> {
            sent.add(message);
            return false;
        });
        NoSpamLogger.unsafeSetClock(NOW_NANOS::get);
        NOW_NANOS.addAndGet(TimeUnit.SECONDS.toNanos(1) + 1);
        appender = new ListAppender<>();
        appender.start();
        expectedLogger = (Logger) LoggerFactory.getLogger(ExpectedReadFailure.class);
        expectedLogger.addAppender(appender);
        sinkLogger = (Logger) LoggerFactory.getLogger(InboundSink.class);
        sinkLogger.addAppender(appender);
    }

    @AfterClass
    public static void tearDownClass()
    {
        NoSpamLogger.unsafeSetTicker(Ticker.systemTicker());
    }

    @After
    public void tearDown()
    {
        sinkLogger.detachAppender(appender);
        expectedLogger.detachAppender(appender);
        NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
        MessagingService.instance().outboundSink.clear();
    }

    /**
     * Each expected read failure, including one that the reason map does not know, is answered with its reason and
     * logged at WARN at most once per second per exception class, whatever its message, instead of being rethrown.
     */
    @Test
    public void expectedReadFailureIsAnsweredWithItsReasonAndLoggedAtALimitedRate()
    {
        RuntimeException[][] failures = {
            { new IndexOverloadedException("overloaded 1"), new IndexOverloadedException("overloaded 2") },
            { new IndexResultTooLargeException("too large 1"), new IndexResultTooLargeException("too large 2") },
            { new IndexRangeIncompleteException("incomplete 1"), new IndexRangeIncompleteException("incomplete 2") },
            { new UnmappedExpectedReadFailure("unmapped 1"), new UnmappedExpectedReadFailure("unmapped 2") } };
        RequestFailureReason[] reasons = { RequestFailureReason.INDEX_OVERLOADED,
                                           RequestFailureReason.INDEX_RESULT_TOO_LARGE,
                                           RequestFailureReason.INDEX_RANGE_INCOMPLETE,
                                           RequestFailureReason.INDEX_NOT_AVAILABLE };
        for (int i = 0; i < failures.length; i++)
        {
            sent.clear();
            appender.list.clear();
            NOW_NANOS.addAndGet(TimeUnit.SECONDS.toNanos(1) + 1);

            failingSink(failures[i][0]).accept(request());
            failingSink(failures[i][1]).accept(request());
            assertFailureResponses(reasons[i], 2);
            assertLogged(Level.WARN, failures[i][0].getClass().getSimpleName() + ": " + failures[i][0].getMessage());

            NOW_NANOS.addAndGet(TimeUnit.SECONDS.toNanos(1) + 1);
            failingSink(failures[i][1]).accept(request());
            assertFailureResponses(reasons[i], 3);
            assertLogged(Level.WARN,
                         failures[i][0].getClass().getSimpleName() + ": " + failures[i][0].getMessage(),
                         failures[i][1].getClass().getSimpleName() + ": " + failures[i][1].getMessage());
        }
    }

    @Test
    public void expectedReadFailureWithoutMessage()
    {
        failingSink(new UnmappedExpectedReadFailure(null)).accept(request());
        assertFailureResponses(RequestFailureReason.INDEX_NOT_AVAILABLE, 1);
        assertLogged(Level.WARN, UnmappedExpectedReadFailure.class.getSimpleName() + ": null");
    }

    /**
     * An expected read failure wrapped in another exception is not recognised.
     */
    @Test
    public void wrappedExpectedReadFailureIsAnsweredAsUnknownAndRethrown()
    {
        RuntimeException failure = new RuntimeException(new IndexOverloadedException("wrapped"));
        InboundSink sink = failingSink(failure);

        assertSame(failure, assertThrows(RuntimeException.class, () -> sink.accept(request())));
        assertFailureResponses(RequestFailureReason.UNKNOWN, 1);
        assertLogged(Level.WARN);
    }

    /**
     * Any other runtime failure is still answered with {@link RequestFailureReason#UNKNOWN} and rethrown.
     */
    @Test
    public void otherFailureIsAnsweredAsUnknownAndRethrown()
    {
        RuntimeException failure = new IllegalStateException("handler failed");
        InboundSink sink = failingSink(failure);

        assertSame(failure, assertThrows(IllegalStateException.class, () -> sink.accept(request())));
        assertFailureResponses(RequestFailureReason.UNKNOWN, 1);
        assertLogged(Level.ERROR);
    }

    @Test
    public void checkedFailureIsAnsweredAsUnknownAndRethrownWrapped()
    {
        IOException failure = new IOException("handler failed");
        InboundSink sink = failingSink(failure);

        assertSame(failure, assertThrows(RuntimeException.class, () -> sink.accept(request())).getCause());
        assertFailureResponses(RequestFailureReason.UNKNOWN, 1);
        assertLogged(Level.ERROR);
    }

    /**
     * An index that is not available is logged at a limited rate of its own: at WARN when it can still become
     * available, and at ERROR when its build failed. Indexes of the same name in two keyspaces do not share a rate.
     */
    @Test
    public void indexNotAvailableIsAnsweredWithItsReasonAndLogged()
    {
        IndexNotAvailableException first = new IndexNotAvailableException("ks1", index("first"), false);
        IndexNotAvailableException second = new IndexNotAvailableException("ks1", index("second"), false);
        IndexNotAvailableException failed = new IndexNotAvailableException("ks2", index("first"), true);
        for (IndexNotAvailableException failure : Arrays.asList(first, second, failed, first, second, failed))
            failingSink(failure).accept(request());
        assertFailureResponses(RequestFailureReason.INDEX_NOT_AVAILABLE, 6);
        assertLogged(Level.WARN, "IndexNotAvailableException: " + first.getMessage(),
                     "IndexNotAvailableException: " + second.getMessage());
        assertLogged(Level.ERROR, "IndexNotAvailableException: " + failed.getMessage());
    }

    /**
     * The coordinator logs its own overload in the same way, with an exception that is not an expected read failure.
     */
    @Test
    public void overloadOfTheCoordinatorIsLogged()
    {
        ExpectedReadFailure.logAtLimitedRate(new OverloadedException("no memory"));
        ExpectedReadFailure.logAtLimitedRate(new OverloadedException("no memory"));
        assertLogged(Level.WARN, "OverloadedException: no memory");
    }

    private static Index index(String name)
    {
        IndexMetadata metadata = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM,
                                                                  Collections.emptyMap());
        Index index = mock(Index.class);
        when(index.getIndexMetadata()).thenReturn(metadata);
        return index;
    }

    @Test
    public void abortedOperationIsAnsweredAsTimeoutAndNotLogged()
    {
        failingSink(new AbortedOperationException()).accept(request());
        assertFailureResponses(RequestFailureReason.TIMEOUT, 1);
        assertLogged(Level.ERROR);
        assertLogged(Level.WARN);
    }

    private static InboundSink failingSink(Throwable failure)
    {
        InboundSink sink = new InboundSink(MessagingService.instance());
        sink.add(message -> {
            throw InboundSinkTest.<RuntimeException>sneakyThrow(failure);
        });
        return sink;
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> E sneakyThrow(Throwable failure) throws E
    {
        throw (E) failure;
    }

    private static Message<NoPayload> request()
    {
        return Message.builder(Verb.ECHO_REQ, noPayload)
                      .from(PEER)
                      .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                      .build();
    }

    private void assertFailureResponses(RequestFailureReason reason, int count)
    {
        assertEquals(count, sent.size());
        for (Message<?> response : sent)
        {
            assertEquals(Verb.FAILURE_RSP, response.verb());
            assertEquals(reason, response.payload);
        }
    }

    private void assertLogged(Level level, String... messages)
    {
        List<String> logged = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
        {
            if (event.getLevel() == level)
                logged.add(event.getFormattedMessage());
        }
        assertEquals(Arrays.asList(messages), logged);
    }

    private static InetAddressAndPort peer()
    {
        try
        {
            return InetAddressAndPort.getByName("127.0.0.2");
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * A marked exception that the reason map does not know.
     */
    private static final class UnmappedExpectedReadFailure extends RuntimeException implements ExpectedReadFailure
    {
        UnmappedExpectedReadFailure(String message)
        {
            super(message);
        }

        @Override
        public RequestFailureReason getReason()
        {
            return RequestFailureReason.INDEX_NOT_AVAILABLE;
        }
    }
}
