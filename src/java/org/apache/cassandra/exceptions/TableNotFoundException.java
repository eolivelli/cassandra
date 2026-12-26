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
package org.apache.cassandra.exceptions;

import org.apache.cassandra.schema.TableId;

/**
 * Thrown when a table has no store on this node: it was dropped, or it is not created yet. The request that finds it on
 * the coordinator is invalid, as if it came after the drop; a read that finds it on a replica fails there with
 * {@link RequestFailureReason#UNKNOWN_TABLE}.
 */
public class TableNotFoundException extends InvalidRequestException implements ExpectedReadFailure
{
    /** Not serialized: JMX sends exceptions, and the message has the id. */
    public final transient TableId id;

    public TableNotFoundException(TableId id)
    {
        super("Cannot find table, it may have been dropped or not be created yet. Table id " + id);
        this.id = id;
    }

    @Override
    public String logKey()
    {
        return getMessage();
    }

    @Override
    public RequestFailureReason getReason()
    {
        return RequestFailureReason.UNKNOWN_TABLE;
    }
}
