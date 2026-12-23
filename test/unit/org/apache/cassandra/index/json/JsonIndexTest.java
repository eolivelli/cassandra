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

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.exceptions.InvalidRequestException;

import static org.assertj.core.api.Assertions.assertThat;

public class JsonIndexTest extends CQLTester
{
    @Test
    public void createIndexIsRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");

        assertRejected("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
        assertRejected("CREATE CUSTOM INDEX ON %s (doc) USING 'jsonindex'");
        assertRejected("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
        assertRejected("CREATE CUSTOM INDEX IF NOT EXISTS doc_idx ON %s (doc) USING 'JsonIndex'");
        assertRejected("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' WITH OPTIONS = { 'max_paths': '100' }");
        assertRejected("CREATE CUSTOM INDEX ON %s () USING 'JsonIndex'");

        assertThat(currentTableMetadata().indexes).isEmpty();
    }

    private void assertRejected(String statement) throws Throwable
    {
        assertInvalidThrowMessage(JsonIndex.NOT_AVAILABLE, InvalidRequestException.class, statement);
    }
}
