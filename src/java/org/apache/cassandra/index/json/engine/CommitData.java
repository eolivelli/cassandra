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

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * What a commit carries besides the documents.
 */
public final class CommitData
{
    private final Map<String, String> userData;
    private final Set<String> maintainedVectorIndexes;

    /**
     * @param userData opaque to the engine
     * @param maintainedVectorIndexes the nonces of the vector indexes for which the writer of the commit gives every
     * document a vector id
     */
    public CommitData(Map<String, String> userData, Set<String> maintainedVectorIndexes)
    {
        this.userData = Collections.unmodifiableMap(new TreeMap<>(userData));
        this.maintainedVectorIndexes = Collections.unmodifiableSet(new TreeSet<>(maintainedVectorIndexes));
    }

    public Map<String, String> userData()
    {
        return userData;
    }

    public Set<String> maintainedVectorIndexes()
    {
        return maintainedVectorIndexes;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof CommitData
               && userData.equals(((CommitData) other).userData)
               && maintainedVectorIndexes.equals(((CommitData) other).maintainedVectorIndexes);
    }

    @Override
    public int hashCode()
    {
        return 31 * userData.hashCode() + maintainedVectorIndexes.hashCode();
    }

    @Override
    public String toString()
    {
        return userData + " vector indexes " + maintainedVectorIndexes;
    }
}
