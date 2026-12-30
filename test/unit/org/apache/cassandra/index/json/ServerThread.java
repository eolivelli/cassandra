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


package org.apache.cassandra.index.json;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs a test on a thread with the stack that a server gives to its threads, those that index, build and read included.
 * The threads of the tests can have a larger one, which hides a recursion.
 */
public final class ServerThread
{
    private static final Path OPTIONS = Paths.get("conf/jvm-server.options");
    private static final Pattern STACK = Pattern.compile("-Xss(\\d+)k");

    private ServerThread()
    {
    }

    public interface Task
    {
        void run() throws Throwable;
    }

    /**
     * @throws AssertionError if the task fails, with its failure as the cause
     */
    public static void run(Task task) throws Exception
    {
        List<Long> kilobytes = new ArrayList<>();
        for (String line : Files.readAllLines(OPTIONS))
        {
            Matcher option = STACK.matcher(line.trim());
            if (option.matches())
                kilobytes.add(Long.parseLong(option.group(1)));
        }
        assertThat(kilobytes).as("-Xss in %s", OPTIONS).hasSize(1);

        Throwable[] failure = new Throwable[1];
        Thread thread = new Thread(null, () -> {
            try
            {
                task.run();
            }
            catch (Throwable t)
            {
                failure[0] = t;
            }
        }, "server", kilobytes.get(0) << 10);
        thread.start();
        thread.join();
        if (failure[0] != null)
            throw new AssertionError("Failed on the thread of a server: " + failure[0], failure[0]);
    }
}
