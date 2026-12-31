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

import java.io.IOException;

/**
 * What the tests of other packages look at in an engine of this package.
 */
public final class EngineProbe
{
    private EngineProbe()
    {
    }

    /**
     * @return the views of the engine that are open: none once it is closed and no reader is left open
     */
    public static int openViews(ShardEngine engine)
    {
        return ((LuceneShardEngine) engine).openViews();
    }

    /**
     * Has the engine fail, as after an I/O error of a write.
     */
    public static void fail(ShardEngine engine)
    {
        ((LuceneShardEngine) engine).fail(new IOException("test"));
    }
}
