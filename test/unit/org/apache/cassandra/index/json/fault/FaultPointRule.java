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

package org.apache.cassandra.index.json.fault;

import org.jboss.byteman.rule.exception.ThrowException;

/**
 * Adds {@link FaultPoints} to the code under test of a unit test that runs with {@code BMUnitRunner}:
 * <pre>
 * {@code @BMRule(name = "...", targetClass = "...", targetMethod = "...", targetLocation = FaultPointRule.AT_ENTRY,
 *         action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"my point\")")}
 * </pre>
 * The rule must be compiled: an interpreted one wraps every exception in one of Byteman. For another location, add
 * {@link #COMPILE} to it.
 */
public final class FaultPointRule
{
    public static final String COMPILE = "\nCOMPILE";
    public static final String AT_ENTRY = "AT ENTRY" + COMPILE;
    public static final String AT_EXIT = "AT EXIT" + COMPILE;

    private FaultPointRule()
    {
    }

    /** {@link FaultPoints#hit}, with an exception that Byteman unwraps in the method of the rule. */
    public static void hit(String point)
    {
        try
        {
            FaultPoints.hit(point);
        }
        catch (Throwable t)
        {
            throw new ThrowException(t);
        }
    }
}
