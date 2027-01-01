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
package org.apache.cassandra.index.json.document;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import org.junit.Test;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.PathTree;

import static org.assertj.core.api.Assertions.assertThat;

public class VectorPathTest
{
    private static final String NONCE = "0123456789abcdeffedcba9876543210";

    private final VectorPath path = new VectorPath(NONCE, "image.embedding", 3, VectorSimilarityFunction.COSINE);

    private float[] vectorOf(String json)
    {
        List<float[]> found = new ArrayList<>();
        DocumentSettings settings = DocumentSettings.builder().vectorIndexes(List.of(NONCE))
                                                    .vectorPaths(PathTree.of(List.of("image.embedding"))).build();
        DocumentKey key = DocumentKey.of(Bytes.wrap((byte) 1), Bytes.wrap((byte) 1), 1);
        new DocumentBuilder(settings, DedicatedPaths.restore(10, List.of()))
            .documentWithVectors(key, new DocumentStamp(DocumentVersion.of(1, 0, 0, 0, null), 1, false),
                                 ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)), false, (k, document) -> {
                                     found.add(path.vectorOf(document));
                                     return PathIndexValues.NONE;
                                 });
        assertThat(found).hasSize(1);
        return found.get(0);
    }

    private static String binary(float... values)
    {
        ByteBuffer bytes = ByteBuffer.allocate(values.length * Float.BYTES);
        bytes.asFloatBuffer().put(values);
        return "{\"image\":{\"embedding\":{\"$binary\":\"" + Base64.getEncoder().encodeToString(bytes.array()) + "\"}}}";
    }

    @Test
    public void testArraysAndBinaryValues()
    {
        assertThat(vectorOf("{\"image\":{\"embedding\":[1,-0.5,2e-3]}}")).containsExactly(1, -0.5f, 2e-3f);
        assertThat(vectorOf(binary(1, -0.5f, 2e-3f))).containsExactly(1, -0.5f, 2e-3f);
        assertThat(path.invalidValues()).isZero();
    }

    @Test
    public void testNoVector()
    {
        assertThat(vectorOf("{}")).isNull();
        assertThat(vectorOf("{\"image\":1}")).isNull();
        assertThat(vectorOf("{\"image\":{\"embedding\":null}}")).isNull();
        assertThat(path.invalidValues()).isZero();
    }

    @Test
    public void testValuesThatTheIndexRefuses()
    {
        String[] refused = { "[1,2]", "[1,2,3,4]", "[1,2,\"3\"]", "[0,0,1e-7]", "[1,2,1e18]", "\"text\"", "{\"a\":1}" };
        for (String value : refused)
            assertThat(vectorOf("{\"image\":{\"embedding\":" + value + "}}")).isNull();
        assertThat(path.invalidValues()).isEqualTo(refused.length);
        assertThat(vectorOf(binary(1, 2))).isNull();
        assertThat(vectorOf(binary(1, 2, Float.NaN))).isNull();
        assertThat(vectorOf("{\"image\":{\"embedding\":{\"$binary\":\"****\"}}}")).isNull();
    }
}
