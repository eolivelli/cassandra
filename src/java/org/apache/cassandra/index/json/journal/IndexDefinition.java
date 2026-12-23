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

import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;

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
