/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.exceptions;
import java.util.EnumSet;

import org.junit.Test;

import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.IndexRangeIncompleteException;
import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class RequestFailureReasonTest
{
    private static final RequestFailureReason[] REASONS = RequestFailureReason.values();
    private static final Object[][] EXPECTED_VALUES =
    {
    { 0, "UNKNOWN" },
    { 1, "READ_TOO_MANY_TOMBSTONES" },
    { 2, "TIMEOUT" },
    { 3, "INCOMPATIBLE_SCHEMA" },
    { 4, "READ_SIZE" },
    { 5, "NODE_DOWN" },
    { 6, "INDEX_NOT_AVAILABLE" },
    { 7, "READ_TOO_MANY_INDEXES" },
    { 500, "UNKNOWN_COLUMN" },
    { 501, "UNKNOWN_TABLE" },
    { 502, "REMOTE_STORAGE_FAILURE" },
    { 503, "INDEX_BUILD_IN_PROGRESS" },
    { 504, "FEATURE_NEEDS_INDEX_REBUILD" },
    { 505, "INDEX_OVERLOADED" },
    { 506, "INDEX_RESULT_TOO_LARGE" },
    { 507, "INDEX_RANGE_INCOMPLETE" }
    };
    @Test
    public void testEnumCodesAndNames()
    {
        for (int i = 0; i < REASONS.length; i++)
        {
            assertEquals("RequestFailureReason code mismatch for " +
                         REASONS[i].name(), EXPECTED_VALUES[i][0], REASONS[i].code);
            assertEquals("RequestFailureReason name mismatch for code " +
                         REASONS[i].code, EXPECTED_VALUES[i][1], REASONS[i].name());
        }
        assertEquals("Number of RequestFailureReason enum constants has changed. Update the test.",
                     EXPECTED_VALUES.length, REASONS.length);
    }

    @Test
    public void testMayBeServedByAnotherReplica()
    {
        EnumSet<RequestFailureReason> actual = EnumSet.noneOf(RequestFailureReason.class);
        for (RequestFailureReason reason : REASONS)
        {
            if (reason.mayBeServedByAnotherReplica())
                actual.add(reason);
        }
        assertEquals(EnumSet.of(RequestFailureReason.TIMEOUT,
                                RequestFailureReason.INCOMPATIBLE_SCHEMA,
                                RequestFailureReason.NODE_DOWN,
                                RequestFailureReason.INDEX_NOT_AVAILABLE,
                                RequestFailureReason.UNKNOWN_TABLE,
                                RequestFailureReason.UNKNOWN_COLUMN,
                                RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                                RequestFailureReason.INDEX_OVERLOADED),
                     actual);
    }

    @Test
    public void testFromCode()
    {
        // Test valid codes
        for (Object[] expected : EXPECTED_VALUES)
        {
            int code = (Integer) expected[0];
            RequestFailureReason expectedReason = RequestFailureReason.valueOf((String) expected[1]);
            assertEquals(expectedReason, RequestFailureReason.fromCode(code));
        }

        // Test invalid codes
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(200));
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(999));
        assertThrows(IllegalArgumentException.class, () -> RequestFailureReason.fromCode(-1));

        // Below codes will map to UKNOWN until we rebase on the newer Apache Cassandra version, where they are not UNKNOWN.
        // We leave them UNKNOWN for now to prevent future conflicts with Apache
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(9));
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(10));
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.fromCode(11));
    }

    @Test
    public void testExceptionSubclassMapping()
    {
        // Create a subclass of UnknownTableException
        class CustomUnknownTableException extends UnknownTableException 
        {
            public CustomUnknownTableException()
            {
                super("ks", TableId.generate());
            }
        }

        // Verify the subclass maps correctly
        // `UnknownTableException` extends` IncompatibleSchemaException`
        RequestFailureReason result = RequestFailureReason.forException(new CustomUnknownTableException());
        assertTrue("Expected either UNKNOWN_TABLE or INCOMPATIBLE_SCHEMA but got " + result,
                   result == RequestFailureReason.UNKNOWN_TABLE || 
                   result == RequestFailureReason.INCOMPATIBLE_SCHEMA);
        
        // Verify the parent class still maps correctly
        assertEquals(RequestFailureReason.UNKNOWN_TABLE,
                     RequestFailureReason.forException(new UnknownTableException("ks", TableId.generate())));
        
        // Test unmapped exception returns UNKNOWN
        assertEquals(RequestFailureReason.UNKNOWN, 
                     RequestFailureReason.forException(new RuntimeException("test")));
    }

    @Test
    public void testExpectedReadFailuresKeepTheirReason()
    {
        RuntimeException[] failures = { new IndexOverloadedException("overloaded"),
                                        new IndexResultTooLargeException("too large"),
                                        new IndexRangeIncompleteException("incomplete"),
                                        new UnmappedExpectedReadFailure() };
        RequestFailureReason[] reasons = { RequestFailureReason.INDEX_OVERLOADED,
                                           RequestFailureReason.INDEX_RESULT_TOO_LARGE,
                                           RequestFailureReason.INDEX_RANGE_INCOMPLETE,
                                           RequestFailureReason.INDEX_NOT_AVAILABLE };
        for (int i = 0; i < failures.length; i++)
        {
            assertTrue(failures[i] instanceof ExpectedReadFailure);
            assertEquals(reasons[i], ((ExpectedReadFailure) failures[i]).getReason());
            assertEquals(reasons[i], RequestFailureReason.forException(failures[i]));
        }
    }

    @Test
    public void testWrappedExpectedReadFailureIsUnknown()
    {
        assertEquals(RequestFailureReason.UNKNOWN,
                     RequestFailureReason.forException(new RuntimeException(new IndexOverloadedException("wrapped"))));
    }

    @Test
    public void testUnmarkedReasonIsNotUsed()
    {
        class UnmarkedFailure extends RuntimeException implements InternalRequestExecutionException
        {
            @Override
            public RequestFailureReason getReason()
            {
                return RequestFailureReason.INCOMPATIBLE_SCHEMA;
            }
        }
        assertEquals(RequestFailureReason.UNKNOWN, RequestFailureReason.forException(new UnmarkedFailure()));
    }

    @Test
    public void testDroppedKeyspace()
    {
        assertEquals(RequestFailureReason.INCOMPATIBLE_SCHEMA,
                     RequestFailureReason.forException(new UnknownKeyspaceException("ks")));
    }

    @Test
    public void testSerializationRoundTrip() throws Exception
    {
        int[] versions = { MessagingService.VERSION_40, MessagingService.VERSION_50, MessagingService.VERSION_DS_10,
                           MessagingService.VERSION_DS_11, MessagingService.VERSION_DS_12,
                           MessagingService.VERSION_DS_20 };
        for (int version : versions)
        {
            for (RequestFailureReason reason : REASONS)
            {
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    RequestFailureReason.serializer.serialize(reason, out, version);
                    assertEquals(RequestFailureReason.serializer.serializedSize(reason, version), out.getLength());
                    if (reason.code >= 505)
                        assertEquals(2, out.getLength());
                    try (DataInputBuffer in = new DataInputBuffer(out.getData()))
                    {
                        assertEquals(reason, RequestFailureReason.serializer.deserialize(in, version));
                    }
                }
            }
        }
    }

    /**
     * A marked exception that {@code exceptionToReasonMap} does not know.
     */
    private static final class UnmappedExpectedReadFailure extends RuntimeException implements ExpectedReadFailure
    {
        @Override
        public RequestFailureReason getReason()
        {
            return RequestFailureReason.INDEX_NOT_AVAILABLE;
        }
    }
}
