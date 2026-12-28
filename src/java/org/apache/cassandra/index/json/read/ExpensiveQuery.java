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

import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;

/**
 * The error of a query that is too expensive because of what it asks: it would fail on every replica, until the client
 * changes it.
 */
final class ExpensiveQuery
{
    private ExpensiveQuery()
    {
    }

    /**
     * @param reason the limit, its setting, and what to change. Two parts of the message are a contract with the
     * clients: the beginning, up to the reason, and the name of the setting in the reason, {@code json_index.<name>},
     * by which they tell the causes apart. So each cause has a setting of its own, and names no other
     */
    static InvalidRequestException refused(RowFilter.CustomExpression expression, String reason, Throwable cause)
    {
        return new InvalidRequestException("The query of the JSON index " + expression.getTargetIndex().name +
                                           " is too expensive: " + reason, cause);
    }

    /**
     * @return the error for the client when a replica failed the read since the query is too expensive, else null
     */
    @Nullable
    static InvalidRequestException refused(RowFilter.CustomExpression expression, ReadFailureException failure)
    {
        // a replica sends only a code, for one cause: the terms
        return failure.failureReasonByEndpoint.containsValue(RequestFailureReason.INDEX_RESULT_TOO_LARGE)
               ? refused(expression, tooManyTerms("on the coordinator, a replica can have less"), failure)
               : null;
    }

    /**
     * @param where the limit has the value that it has here
     */
    static String tooManyTerms(String where)
    {
        return "its patterns read more strings in a shard than json_index.max_pattern_terms allows (" +
               DatabaseDescriptor.getRawConfig().json_index.max_pattern_terms + ' ' + where + "): start the pattern " +
               "with the first characters of the strings, or add a selective condition";
    }
}
