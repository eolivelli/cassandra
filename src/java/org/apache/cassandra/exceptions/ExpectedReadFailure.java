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
     * @return what the failures that share a line of the log have in common, apart from their class
     */
    default String logKey()
    {
        return "";
    }

    /**
     * @return whether the failures go on until an operator acts: they are logged at ERROR
     */
    default boolean needsOperator()
    {
        return false;
    }

    /**
     * Logs an expected refusal at WARN, or at ERROR if it {@linkplain #needsOperator() needs an operator}, with its
     * message and without its stack trace, at most once per second per exception class and {@link #logKey()}.
     *
     * @param failure the exception of the refusal: one that is not an {@link ExpectedReadFailure}, as the coordinator
     *                throws for its own overload, has no key and is logged at WARN
     */
    static void logAtLimitedRate(Throwable failure)
    {
        String key = failure.getClass().getName();
        NoSpamLogger.Level level = NoSpamLogger.Level.WARN;
        if (failure instanceof ExpectedReadFailure)
        {
            ExpectedReadFailure expected = (ExpectedReadFailure) failure;
            key += ' ' + expected.logKey();
            if (expected.needsOperator())
                level = NoSpamLogger.Level.ERROR;
        }
        NoSpamLogger.log(LoggerFactory.getLogger(ExpectedReadFailure.class), level, key, 1, TimeUnit.SECONDS,
                         "{}: {}", failure.getClass().getSimpleName(), failure.getMessage());
    }
}
