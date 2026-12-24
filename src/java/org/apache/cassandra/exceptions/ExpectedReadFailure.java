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

import java.util.concurrent.TimeUnit;

import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.NoSpamLogger;

/**
 * Marks the exceptions with which a replica refuses a read in the normal course of its work, such as a search beyond
 * its limits. They are logged at a limited rate, and the coordinator gets their {@linkplain #getReason() reason}
 * whether the read was local or remote. They must be thrown unwrapped on the thread of the read: a marked exception
 * that is the cause of another one is not recognised, and the read fails as for any other exception.
 */
public interface ExpectedReadFailure extends InternalRequestExecutionException
{
    /**
     * Logs an expected refusal at WARN, with its message and without its stack trace, at most once per second per
     * exception class.
     *
     * @param failure the exception of the refusal
     */
    static void logAtLimitedRate(Throwable failure)
    {
        NoSpamLogger.getLogger(LoggerFactory.getLogger(ExpectedReadFailure.class), 1, TimeUnit.SECONDS)
                    .getStatement(failure.getClass().getName(), "{}: {}", TimeUnit.SECONDS.toNanos(1))
                    .warn(failure.getClass().getSimpleName(), failure.getMessage());
    }
}
