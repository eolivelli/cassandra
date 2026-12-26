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

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.schema.IndexMetadata;

import static org.junit.Assert.assertNull;

public class SingletonIndexGroupTest
{
    @Test
    public void groupWithoutItsIndexAnswersNull()
    {
        SingletonIndexGroup group = new SingletonIndexGroup();
        assertAnswersNull(group);

        Index index = new StubIndex(null, IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM, Map.of()));
        group.addIndex(index);
        group.removeIndex(index);
        assertAnswersNull(group);
    }

    private static void assertAnswersNull(SingletonIndexGroup group)
    {
        assertNull(group.getFlushObserver(null, null, null, 0));
        assertNull(group.indexerFor(index -> true, null, null, 0, null, IndexTransaction.Type.UPDATE, null));
        assertNull(group.queryPlanFor(RowFilter.none()));
    }
}
