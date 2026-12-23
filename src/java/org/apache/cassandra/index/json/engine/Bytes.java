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

package org.apache.cassandra.index.json.engine;

import java.util.Arrays;

import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * An immutable sequence of bytes, ordered as unsigned bytes: a term, a key or a binary value.
 */
public final class Bytes implements Comparable<Bytes>
{
    private final byte[] array;

    private Bytes(byte[] array)
    {
        this.array = array;
    }

    /**
     * @param array it is not copied, so it must not be modified afterwards
     */
    public static Bytes wrap(byte... array)
    {
        return new Bytes(array);
    }

    /**
     * @return the array itself, not a copy: it must not be modified
     */
    public byte[] array()
    {
        return array;
    }

    public int length()
    {
        return array.length;
    }

    @Override
    public int compareTo(Bytes other)
    {
        return Arrays.compareUnsigned(array, other.array);
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof Bytes && Arrays.equals(array, ((Bytes) other).array);
    }

    @Override
    public int hashCode()
    {
        return Arrays.hashCode(array);
    }

    @Override
    public String toString()
    {
        return ByteArrayUtil.bytesToHex(array);
    }
}
