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

import java.util.Map;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;

/**
 * The failure of a query whose patterns read too many terms on a replica, whose message says what to do.
 */
final class TooManyTermsFailure extends ReadFailureException
{
    TooManyTermsFailure(ConsistencyLevel consistency, int received, int blockFor, boolean dataPresent,
                        Map<InetAddressAndPort, RequestFailureReason> failures)
    {
        super("The search of the JSON index failed: " + IndexReads.TOO_MANY_TERMS, consistency, received, blockFor,
              dataPresent, Map.copyOf(failures));
    }

    /**
     * @return the failure of a read, with this message when it is that of a replica that read too many terms
     */
    static ReadFailureException of(ReadFailureException failure)
    {
        if (!failure.failureReasonByEndpoint.containsValue(RequestFailureReason.INDEX_RESULT_TOO_LARGE))
            return failure;
        TooManyTermsFailure tooMany = new TooManyTermsFailure(failure.consistency, failure.received, failure.blockFor,
                                                              failure.dataPresent, failure.failureReasonByEndpoint);
        tooMany.initCause(failure);
        return tooMany;
    }
}
