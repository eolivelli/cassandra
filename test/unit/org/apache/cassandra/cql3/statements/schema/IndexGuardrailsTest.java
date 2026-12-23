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

package org.apache.cassandra.cql3.statements.schema;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.schema.CreateIndexStatement.IndexGuardrails;
import org.apache.cassandra.schema.IndexMetadata;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;

public class IndexGuardrailsTest
{
    private static final String JSON_INDEX = "org.apache.cassandra.index.json.JsonIndex";

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    // unloading a trusted implementation also removes its alias, so this class uses the full class name
    @After
    public void restoreTrustedIndexImplementations()
    {
        IndexMetadata.loadTrustedIndexImplementations(null);
    }

    @Test
    public void jsonIndexHasNoThresholds()
    {
        assertNoThresholds(JSON_INDEX);

        // nor those of the trusted implementations
        IndexMetadata.loadTrustedIndexImplementations(JSON_INDEX);
        assertNoThresholds(JSON_INDEX);
    }

    private static void assertNoThresholds(String className)
    {
        IndexGuardrails guardrails = IndexGuardrails.forClassName(className);
        assertSame(IndexGuardrails.JSON, guardrails);
        assertFalse(guardrails.hasPerTableThreshold());
        assertFalse(guardrails.hasTotalThreshold());
    }
}
