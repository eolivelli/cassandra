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

import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.test.ReadsDuringDropAndCreateTest;

/**
 * The reads of a JSON index while the table and the index are dropped and created again.
 */
public class JsonReadsDuringDropAndCreateTest extends ReadsDuringDropAndCreateTest
{
    @Override
    protected void configure(IInstanceConfig config)
    {
        config.set("storage_compatibility_mode", "NONE")
              .set("json_index", Map.of("allow_create", true));
    }

    @Override
    protected String createIndex()
    {
        return "CREATE CUSTOM INDEX t_v_idx ON " + TABLE + " (v) USING 'JsonIndex'";
    }

    @Override
    protected String value()
    {
        return "{\"a\": 1}";
    }

    @Override
    protected boolean isRefusalWithoutIndex(String message)
    {
        return false;
    }

    @Override
    protected String indexQuery()
    {
        return "SELECT k, v FROM " + TABLE + " WHERE expr(t_v_idx, ?)";
    }

    @Override
    protected String indexQueryValue()
    {
        return "{\"filter\": {\"a\": 1}}";
    }

    @Override
    protected String indexQueryValueAfterWrites()
    {
        return "{\"filter\": {\"a\": 1}, \"refresh\": \"wait_for\"}";
    }
}
