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

package org.apache.cassandra.index.json.journal;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;

import org.apache.cassandra.utils.vint.VIntCoding;

/**
 * The definition of a JSON index in a generation: its name, its creation nonce and its options.
 */
public final class IndexDefinition extends JournalValue
{
    private final String name;
    private final String nonce;
    private final SortedMap<String, String> options;

    /**
     * @param nonce the creation nonce, 32 lower-case hexadecimal digits
     */
    public IndexDefinition(String name, String nonce, Map<String, String> options)
    {
        this.name = Objects.requireNonNull(name);
        this.nonce = Ids.hex(nonce, 16);
        this.options = Ids.map(options);
    }

    /**
     * @return the bytes that a definition takes in a record: its name and its options, each string with its length
     * before it, and the nonce
     */
    public static long serializedSize(String name, Map<String, String> options)
    {
        long bytes = stringSize(name) + 16 + VIntCoding.computeUnsignedVIntSize(options.size());
        for (Map.Entry<String, String> option : options.entrySet())
            bytes += stringSize(option.getKey()) + stringSize(option.getValue());
        return bytes;
    }

    private static long stringSize(String value)
    {
        int length = value.getBytes(StandardCharsets.UTF_8).length;
        return VIntCoding.computeUnsignedVIntSize(length) + length;
    }

    public String name()
    {
        return name;
    }

    public String nonce()
    {
        return nonce;
    }

    public SortedMap<String, String> options()
    {
        return options;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "name", name, "nonce", nonce, "options", options };
    }
}
