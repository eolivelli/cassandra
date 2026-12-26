/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.exceptions;

/**
 * Thrown when a keyspace is not in the schema of this node, for example because it was dropped. The request that finds
 * it on the coordinator is invalid, as if it came after the drop.
 */
public class UnknownKeyspaceException extends InvalidRequestException implements ExpectedReadFailure
{
    public final String keyspaceName;

    public UnknownKeyspaceException(String keyspaceName)
    {
        super("Could not find a keyspace " + keyspaceName);
        this.keyspaceName = keyspaceName;
    }

    @Override
    public String logKey()
    {
        return getMessage();
    }

    @Override
    public RequestFailureReason getReason()
    {
        return RequestFailureReason.INCOMPATIBLE_SCHEMA;
    }
}
