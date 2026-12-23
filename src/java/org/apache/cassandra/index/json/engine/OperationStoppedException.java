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

/**
 * A search, a count, the match of a row or a maintenance operation ended early because it was told to stop. The engine
 * and the reader are not affected. It has no stack trace, since it is thrown for every read that times out.
 */
public class OperationStoppedException extends RuntimeException
{
    public OperationStoppedException()
    {
        super("Stopped", null, false, false);
    }
}
