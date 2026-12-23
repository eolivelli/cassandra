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

package org.apache.cassandra.test.microbench.index.json;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.Test;

import org.apache.cassandra.utils.JsonUtils;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class ReferenceDocumentTest
{
    private static final long SEED = 42;

    @Test
    public void testSizeAndPaths() throws Exception
    {
        assertShape(ReferenceDocument.SMALL, 1024, 20);
        assertShape(ReferenceDocument.WIDE, 4096, 200);
    }

    private static void assertShape(ReferenceDocument document, int size, int count) throws Exception
    {
        Set<String> firstPaths = null;
        for (long index = 0; index < 100_000; index++)
        {
            String json = document.generate(index % 10, index);
            assertEquals(size, json.getBytes(UTF_8).length);

            Set<String> paths = new HashSet<>();
            int values = collect(JsonUtils.JSON_OBJECT_MAPPER.readTree(json), "", paths);
            assertEquals(count, values);
            assertEquals(count, paths.size());
            if (firstPaths == null)
                firstPaths = paths;
            assertEquals(firstPaths, paths);
        }
        assertEquals(size, document.size);
        assertEquals(count, document.paths);
    }

    /** Collects the paths of the scalars below a node and returns the number of scalars. */
    private static int collect(JsonNode node, String path, Set<String> paths)
    {
        if (node.isValueNode())
        {
            paths.add(path);
            return 1;
        }
        assertTrue(path, node.isObject());
        int values = 0;
        for (Map.Entry<String, JsonNode> field : node.properties())
            values += collect(field.getValue(), path + '.' + field.getKey(), paths);
        return values;
    }

    /** Results are comparable only while the documents stay the same: with a new hash, kept data sets must be loaded again. */
    @Test
    public void testDocumentsDoNotChange()
    {
        assertEquals("32f25d39f1be1a82a8880108477d2b60", hash(ReferenceDocument.SMALL, SEED));
        assertEquals("d46aa1052775c80c8896e04ec23a7fa8", hash(ReferenceDocument.WIDE, SEED));
    }

    @Test
    public void testSeedAndIndexChangeTheDocument()
    {
        for (ReferenceDocument document : ReferenceDocument.values())
        {
            assertEquals(document.generate(SEED, 7), document.generate(SEED, 7));
            assertNotEquals(document.generate(SEED, 7), document.generate(SEED, 8));
            assertNotEquals(document.generate(SEED, 7), document.generate(SEED + 1, 7));
            // the seed and the index have different roles
            assertNotEquals(document.generate(SEED, 7), document.generate(7, SEED));
            assertNotEquals(document.generate(1, 1), document.generate(2, 2));

            // two sequences with nearby seeds share no documents
            Set<String> documents = new HashSet<>();
            for (long index = 0; index < 1000; index++)
            {
                documents.add(document.generate(SEED, index));
                documents.add(document.generate(SEED + 1, index));
            }
            assertEquals(2000, documents.size());
        }
    }

    @Test
    public void testChoicesAreSkewed() throws Exception
    {
        Map<String, Integer> statuses = new HashMap<>();
        Map<String, Integer> words = new HashMap<>();
        for (long index = 0; index < 10_000; index++)
        {
            JsonNode json = JsonUtils.JSON_OBJECT_MAPPER.readTree(ReferenceDocument.SMALL.generate(SEED, index));
            statuses.merge(json.get("status").textValue(), 1, Integer::sum);
            for (String word : json.get("description").textValue().split(" "))
                words.merge(word, 1, Integer::sum);
        }
        assertEquals(8, statuses.size());
        assertTrue(statuses.toString(), statuses.get("delivered") > 5 * statuses.get("refunded"));
        assertTrue(Integer.toString(words.size()), words.size() > 4000);
    }

    private static String hash(ReferenceDocument document, long seed)
    {
        Hasher hasher = Hashing.murmur3_128().newHasher();
        for (long index = 0; index < 1000; index++)
            hasher.putString(document.generate(seed, index), UTF_8);
        return hasher.hash().toString();
    }
}
