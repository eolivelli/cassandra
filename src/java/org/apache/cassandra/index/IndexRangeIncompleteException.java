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

package org.apache.cassandra.index;

import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;

/**
 * Thrown when an index cannot read the whole range of a read that asked for a complete one.
 */
public final class IndexRangeIncompleteException extends RuntimeException implements ExpectedReadFailure
{
    public IndexRangeIncompleteException(String message)
    {
        super(message);
    }

    @Override
    public RequestFailureReason getReason()
    {
        return RequestFailureReason.INDEX_RANGE_INCOMPLETE;
    }
}
