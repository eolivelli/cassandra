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

import java.util.Map;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.TableMetadata;

/**
 * Index of the JSON documents of a {@code text} column. It is not implemented: {@code CREATE INDEX} is always rejected,
 * so the class is never instantiated.
 */
public abstract class JsonIndex implements Index
{
    static final String NOT_AVAILABLE = "JsonIndex is not available yet";

    /**
     * Called by reflection when an index of this class is created, see {@link Index}.
     */
    public static Map<String, String> validateOptions(Map<String, String> options, TableMetadata metadata)
    {
        throw new InvalidRequestException(NOT_AVAILABLE);
    }
}
