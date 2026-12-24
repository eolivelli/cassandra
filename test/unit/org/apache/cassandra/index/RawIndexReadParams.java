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

import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;

import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * Raw bytes written in place of an index read parameter, so that a test can send a value that a node never writes.
 * A test class installs two Byteman rules on {@link IndexReadParamSerializer}: {@code serializedSize} returns
 * {@link #size} and {@code serialize} calls {@link #write} for a value {@linkplain #mark marked} here.
 */
public final class RawIndexReadParams
{
    public static final String SERIALIZER = "org.apache.cassandra.index.IndexReadParamSerializer";
    public static final String IS_RAW = "org.apache.cassandra.index.RawIndexReadParams.isRaw($1)";
    public static final String SIZE = "return org.apache.cassandra.index.RawIndexReadParams.size($1)";
    public static final String WRITE = "org.apache.cassandra.index.RawIndexReadParams.write($1, $2); return";

    private static final Map<Object, byte[]> raw = Collections.synchronizedMap(new IdentityHashMap<>());

    private RawIndexReadParams()
    {
    }

    /**
     * @return the value, which is now written as the given bytes
     */
    public static <T> T mark(T value, byte[] bytes)
    {
        raw.put(value, bytes);
        return value;
    }

    public static void clear()
    {
        raw.clear();
    }

    public static boolean isRaw(Object value)
    {
        return raw.containsKey(value);
    }

    public static long size(Object value)
    {
        return raw.get(value).length;
    }

    public static void write(Object value, DataOutputPlus out) throws IOException
    {
        out.write(raw.get(value));
    }
}
