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

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.utils.Shared;

/**
 * Named points of the code where a test stops, fails or delays the threads that pass.
 * <p>
 * A point is a call of {@link #hit}, added to the code under test by {@link FaultPointRule} in unit tests, and by
 * {@code FaultPointInjector} in in-JVM dtests, where the test and all the instances share this class. A point that is
 * not armed does nothing.
 */
@Shared
public final class FaultPoints
{
    private static final ConcurrentMap<String, Fault> armed = new ConcurrentHashMap<>();

    private FaultPoints()
    {
    }

    /** Holds every thread that reaches the point until the fault is closed. */
    public static Fault stop(String point)
    {
        return arm(point, "Stop at " + point, Fault::hold);
    }

    /**
     * Fails every thread that reaches the point.
     *
     * @param failure creates the exception; a checked one is thrown even if the method does not declare it
     */
    public static Fault fail(String point, Supplier<? extends Throwable> failure)
    {
        return arm(point, "Failure at " + point, fault -> { throw failure.get(); });
    }

    /** Delays every thread that reaches the point. */
    public static Fault delay(String point, long millis)
    {
        return arm(point, "Delay at " + point,
                   fault -> Uninterruptibles.sleepUninterruptibly(millis, TimeUnit.MILLISECONDS));
    }

    /** Called by the code under test when it reaches the point. */
    public static void hit(String point)
    {
        Fault fault = armed.get(point);
        if (fault != null)
            fault.apply();
    }

    private static Fault arm(String point, String description, Fault.Effect effect)
    {
        return armed.compute(point, (name, current) -> {
            if (current != null && !current.isClosed())
                throw new IllegalStateException("Already armed: " + current);
            return new Fault(description, effect);
        });
    }
}
