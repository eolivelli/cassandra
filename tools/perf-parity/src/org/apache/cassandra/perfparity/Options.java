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

package org.apache.cassandra.perfparity;

import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Minimal {@code --key value} argument parser; unknown keys are rejected against the command's allowed set. */
final class Options
{
    private final Map<String, String> values = new LinkedHashMap<>();

    static Options parse(String[] args, int from, String... allowedKeys)
    {
        Set<String> allowed = new HashSet<>(Arrays.asList(allowedKeys));
        Options options = new Options();
        for (int i = from; i < args.length; i++)
        {
            String key = args[i];
            if (!key.startsWith("--"))
                throw new IllegalArgumentException("unexpected argument '" + key + "' (options start with --)");
            String name = key.substring(2);
            if (!allowed.contains(name))
                throw new IllegalArgumentException("unknown option --" + name + " (allowed: --" +
                                                   String.join(", --", allowedKeys) + ')');
            if (i + 1 >= args.length)
                throw new IllegalArgumentException("option --" + name + " needs a value");
            options.values.put(name, args[++i]);
        }
        return options;
    }

    String get(String key, String defaultValue)
    {
        return values.getOrDefault(key, defaultValue);
    }

    String require(String key)
    {
        String v = values.get(key);
        if (v == null)
            throw new IllegalArgumentException("missing required option --" + key);
        return v;
    }

    long getLong(String key, long defaultValue)
    {
        String v = values.get(key);
        return v == null ? defaultValue : Long.parseLong(v);
    }

    long requireLong(String key)
    {
        return Long.parseLong(require(key));
    }

    double getDouble(String key, double defaultValue)
    {
        String v = values.get(key);
        return v == null ? defaultValue : Double.parseDouble(v);
    }

    int getInt(String key, int defaultValue)
    {
        String v = values.get(key);
        return v == null ? defaultValue : Integer.parseInt(v);
    }

    boolean has(String key)
    {
        return values.containsKey(key);
    }
}
