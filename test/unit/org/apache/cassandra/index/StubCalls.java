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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * The calls that a stub received, with their arguments, in order. Thread safe.
 */
public class StubCalls
{
    private static final class Call
    {
        final String method;
        final List<Object> arguments;

        Call(String method, List<Object> arguments)
        {
            this.method = method;
            this.arguments = arguments;
        }
    }

    private final Queue<Call> calls = new ConcurrentLinkedQueue<>();

    void record(String method, Object... arguments)
    {
        calls.add(new Call(method, Arrays.asList(arguments)));
    }

    /**
     * @return the arguments of each call to the method, in the order of the calls
     */
    public List<List<Object>> to(String method)
    {
        List<List<Object>> arguments = new ArrayList<>();
        for (Call call : calls)
        {
            if (call.method.equals(method))
                arguments.add(call.arguments);
        }
        return arguments;
    }

    public void clear()
    {
        calls.clear();
    }
}
