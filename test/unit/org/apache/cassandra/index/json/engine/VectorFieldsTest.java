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
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.document.DedicatedPaths;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The vector id and hash that the documents of a shard name, as a refresh reads them.
 */
public class VectorFieldsTest
{
    private static final String NONCE = "000102030405060708090a0b0c0d0e0f";
    private static final FieldDescription ID = FieldDescription.vectorId(NONCE);
    private static final FieldDescription HASH = FieldDescription.vectorHash(NONCE);

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final DocumentBuilder builder =
        new DocumentBuilder(DocumentSettings.builder().idType(UTF8Type.instance).vectorIndexes(List.of(NONCE)).build(),
                            DedicatedPaths.create(10, List.of()));

    @BeforeClass
    public static void loadConfiguration()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testOldIdFromLastReaderAndNewIdFromNextOne() throws IOException
    {
        Path directory = folder.getRoot().toPath().resolve("shard");
        try (ShardEngine engine = VectorFieldsMeasurements.create(directory, 16L << 20))
        {
            long id = (5L << 40) + 1;
            engine.apply(List.of(document("replaced", 1, vector(id, 11)),
                                 document("cleared", 1, vector(id + 1, 12)),
                                 document("without", 1, PathIndexValues.builder().noVector(NONCE).build())));
            engine.refresh();
            try (ShardReader last = engine.acquireReader())
            {
                engine.apply(List.of(document("replaced", 2, vector(id + 2, 13)),
                                     document("cleared", 2, PathIndexValues.builder().noVector(NONCE).build())));
                engine.refresh();
                try (ShardReader next = engine.acquireReader())
                {
                    assertThat(id(last, "replaced")).isEqualTo(id);
                    assertThat(id(next, "replaced")).isEqualTo(id + 2);
                    assertThat(next.lookup(key("replaced")).longValue(HASH)).isEqualTo(13);
                    assertThat(id(last, "cleared")).isEqualTo(id + 1);
                    assertThat(id(next, "cleared")).isEqualTo(-1);
                    assertThat(next.lookup(key("cleared")).hasValue(HASH)).isFalse();
                    assertThat(id(next, "without")).isEqualTo(-1);
                }
            }
            engine.commit(() -> new CommitData(Map.of(), Set.of()));
        }
    }

    private static PathIndexValues vector(long id, long hash)
    {
        return PathIndexValues.builder().vector(NONCE, id, hash).build();
    }

    private static long id(ShardReader reader, String key) throws IOException
    {
        return reader.lookup(key(key)).longValue(ID);
    }

    private static DocumentKey key(String key)
    {
        ByteBuffer bytes = ByteBufferUtil.bytes(key);
        return DocumentBuilder.key(bytes, Murmur3Partitioner.instance.getToken(bytes).getLongValue());
    }

    private DocumentUpdate document(String key, long timestamp, PathIndexValues vectors)
    {
        ByteBuffer json = ByteBufferUtil.bytes("{\"a\": " + timestamp + '}');
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(timestamp, 2_000_000_000L, 0, 2_000_000_000L, json), 7, false);
        return DocumentUpdate.replace(builder.document(key(key), stamp, json, false, (k, parsed) -> vectors));
    }
}
