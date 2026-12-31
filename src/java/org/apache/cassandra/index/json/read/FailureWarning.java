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

import java.util.EnumSet;
import java.util.Set;
import java.util.TreeSet;

import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.service.ClientWarn;

/**
 * Tells the client why a read of the index failed: the codes of the reasons are sent only from version 5 of the native
 * protocol on.
 */
final class FailureWarning
{
    /**
     * Clients on version 4 of the native protocol find the warning by {@link #START} and read the names of the reasons
     * after {@link #FAILED}: neither may change without telling them.
     */
    private static final String START = "The read of the JSON index ";
    private static final String FAILED = " failed: ";

    /** Not {@code INDEX_RESULT_TOO_LARGE}, for which the client gets the error of {@link ExpensiveQuery}. */
    private static final Set<RequestFailureReason> INDEX_REASONS =
        EnumSet.of(RequestFailureReason.INDEX_NOT_AVAILABLE,
                   RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                   RequestFailureReason.INDEX_OVERLOADED,
                   RequestFailureReason.INDEX_RANGE_INCOMPLETE);

    private FailureWarning()
    {
    }

    /**
     * Warns the client when a replica failed the read for a reason of the index. The whole text is a contract with the
     * clients: the names of all the reasons, those that are not of the index included, each once and in their order.
     *
     * @param failure that ends the statement
     */
    static void warn(RowFilter.CustomExpression expression, ReadFailureException failure)
    {
        boolean isOfIndex = false;
        Set<String> names = new TreeSet<>();
        for (RequestFailureReason reason : failure.failureReasonByEndpoint.values())
        {
            isOfIndex |= INDEX_REASONS.contains(reason);
            names.add(reason.name());
        }
        if (isOfIndex)
            ClientWarn.instance.warn(START + expression.getTargetIndex().name + FAILED + String.join(", ", names));
    }
}
