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

import java.util.Arrays;

/**
 * A value of the journal: immutable, equal to another of the same class with equal fields.
 */
abstract class JournalValue
{
    /**
     * @return the names and the values of the fields, alternately, in the order of their bytes
     */
    abstract Object[] fields();

    @Override
    public final boolean equals(Object other)
    {
        return other != null && other.getClass() == getClass()
               && Arrays.deepEquals(fields(), ((JournalValue) other).fields());
    }

    @Override
    public final int hashCode()
    {
        return 31 * getClass().hashCode() + Arrays.deepHashCode(fields());
    }

    @Override
    public String toString()
    {
        Object[] fields = fields();
        StringBuilder text = new StringBuilder(getClass().getSimpleName()).append('{');
        for (int i = 0; i < fields.length; i += 2)
            text.append(i == 0 ? "" : ", ").append(fields[i]).append('=').append(fields[i + 1]);
        return text.append('}').toString();
    }
}
