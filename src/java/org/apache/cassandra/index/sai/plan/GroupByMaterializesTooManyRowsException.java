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

package org.apache.cassandra.index.sai.plan;

import org.apache.cassandra.exceptions.InternalRequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;

/**
 * Thrown when a SAI index-ordered {@code GROUP BY} query (Mode R aggregation on an indexed non-PK column) tries to
 * materialize more rows than allowed by the {@code sai_group_by_rows_fail_threshold} guardrail. Such queries stream
 * ALL matching rows (their {@code DataLimits} are unbounded: the user {@code LIMIT} counts groups and is applied at
 * the coordinator fold), so this guardrail is the only bound on the heap consumed by the per-replica row accumulation
 * in {@code TopKProcessor#filter} and the coordinator-side collection in {@code TopKProcessor#reorder}.
 * <p>
 * As an {@link InternalRequestExecutionException}, a replica-side breach is reported to clients with
 * {@link RequestFailureReason#SAI_GROUP_BY_ROWS_EXCEEDED}, following the {@code AutomatonTermsExceededException}
 * precedent (the detailed message, including the threshold, is available in the replica logs; the failure protocol
 * only carries the reason code). A coordinator-side breach surfaces the message directly as an invalid-request error.
 */
public class GroupByMaterializesTooManyRowsException extends RuntimeException implements InternalRequestExecutionException
{
    public GroupByMaterializesTooManyRowsException(String message)
    {
        super(message);
    }

    @Override
    public RequestFailureReason getReason()
    {
        return RequestFailureReason.SAI_GROUP_BY_ROWS_EXCEEDED;
    }
}
