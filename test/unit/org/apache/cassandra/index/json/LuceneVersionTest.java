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

import org.junit.Test;

import org.apache.lucene.util.Version;

import static org.junit.Assert.assertEquals;

public class LuceneVersionTest
{
    /** The Lucene version whose on-disk format the JSON index writes. */
    private static final Version LUCENE_VERSION = Version.fromBits(9, 8, 0);

    @Test
    public void testLuceneVersionOfTheBuild()
    {
        assertEquals("The on-disk format of the JSON index belongs to Lucene, so a Lucene upgrade is a planned step " +
                     "for that index and not only a dependency change: plan how its existing files are read or " +
                     "rebuilt, then change the version expected here.",
                     LUCENE_VERSION, Version.LATEST);
    }
}
