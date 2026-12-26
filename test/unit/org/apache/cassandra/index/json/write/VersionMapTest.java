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

package org.apache.cassandra.index.json.write;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.document.DedicatedPaths;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentStamp;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.document.PathIndexer;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ObjectSizes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class VersionMapTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static DocumentKey key(int key)
    {
        Bytes bytes = Bytes.wrap((byte) key);
        return DocumentKey.of(bytes, bytes, key);
    }

    private static VersionMap.Entry entry(long timestamp)
    {
        return new VersionMap.Entry(DocumentVersion.of(timestamp, Long.MAX_VALUE, 0, Long.MAX_VALUE, null), 0, false,
                                    false, PathIndexValues.NONE);
    }

    /**
     * A key put before a refresh stays until it has returned; one put during the refresh stays until the next one.
     */
    @Test
    public void testRefreshForgetsTheKeysPutBeforeIt()
    {
        VersionMap versions = new VersionMap();
        versions.put(key(1), entry(1));
        assertThat(versions.get(key(1)).version().timestamp()).isEqualTo(1);
        assertThat(versions.get(key(2))).isNull();

        versions.beforeRefresh();
        versions.put(key(2), entry(2));
        assertThat(versions.get(key(1))).isNotNull();
        assertThat(versions.get(key(2))).isNotNull();
        assertThat(versions.currentBytes()).isEqualTo(entry(2).bytes(key(2)));
        assertThat(versions.bytes()).isEqualTo(entry(1).bytes(key(1)) + entry(2).bytes(key(2)));
        assertThat(versions.refreshes()).isZero();

        versions.afterRefresh();
        assertThat(versions.refreshes()).isEqualTo(1);
        assertThat(versions.get(key(1))).isNull();
        assertThat(versions.get(key(2))).isNotNull();

        versions.beforeRefresh();
        versions.afterRefresh();
        assertThat(versions.get(key(2))).isNull();
        assertThat(versions.bytes()).isZero();
    }

    /**
     * After a refresh that failed, the keys put before it stay until a refresh returns.
     */
    @Test
    public void testFailedRefreshKeepsTheKeys()
    {
        VersionMap versions = new VersionMap();
        versions.put(key(1), entry(1));
        versions.beforeRefresh();
        versions.put(key(2), entry(2));
        versions.beforeRefresh();
        versions.put(key(3), entry(3));
        assertThat(versions.get(key(1))).isNotNull();
        versions.afterRefresh();
        assertThat(versions.get(key(1))).isNull();
        assertThat(versions.get(key(2))).isNotNull();
        assertThat(versions.get(key(3))).isNotNull();
    }

    /**
     * A key put again replaces its entry and its bytes; the newest entry of a key is found first.
     */
    @Test
    public void testPutAgainReplaces()
    {
        VersionMap versions = new VersionMap();
        versions.put(key(1), entry(1));
        versions.put(key(1), entry(2));
        assertThat(versions.bytes()).isEqualTo(entry(2).bytes(key(1)));
        versions.beforeRefresh();
        versions.put(key(1), entry(3));
        assertThat(versions.get(key(1)).version().timestamp()).isEqualTo(3);

        PathIndexValues vectors = PathIndexValues.builder().vector("n", 1, 2).build();
        VersionMap other = new VersionMap();
        other.put(key(1), new VersionMap.Entry(null, 0, true, false, vectors));
        long withoutVectors = new VersionMap.Entry(null, 0, true, false, PathIndexValues.NONE).bytes(key(1));
        assertThat(other.bytes()).isEqualTo(withoutVectors + VersionMap.VECTOR_COLLECTIONS_BYTES +
                                            2 * VersionMap.VECTOR_FIELD_BYTES);
        assertThat(vectors.vectorFields()).hasSize(2);
        assertThat(other.get(key(1)).isPlaceholder()).isTrue();
    }

    /**
     * The heap that the map counts is at least the heap that its entries take, and at most a tenth more: keys of
     * several sizes, made as the queue makes them, documents and placeholders, without vector fields and with a vector
     * of their own each. The keys are random, so that the map holds no bin of colliding hashes.
     */
    @Test
    public void testCountedHeapIsTheMeasuredOne()
    {
        checkCountedHeap(4, false, false);
        checkCountedHeap(16, false, false);
        checkCountedHeap(64, false, false);
        checkCountedHeap(4, true, false);
        checkCountedHeap(4, true, true);
        checkCountedHeap(4, false, true);
    }

    private static void checkCountedHeap(int keyBytes, boolean vectors, boolean placeholder)
    {
        DocumentSettings settings = DocumentSettings.builder().limits(QueueFixture.LIMITS).build();
        DocumentBuilder builder = new DocumentBuilder(settings, DedicatedPaths.create(10, List.of()));
        ByteBuffer json = ByteBufferUtil.bytes("{\"a\":1}");
        VersionMap versions = new VersionMap();
        Random random = new Random(keyBytes);
        int entries = 2000;
        for (int i = 0; i < entries; i++)
        {
            byte[] array = new byte[keyBytes];
            random.nextBytes(array);
            ByteBuffer bytes = ByteBuffer.wrap(array);
            DocumentKey key = DocumentBuilder.key(bytes, i * 7919L);
            DocumentVersion version = DocumentVersion.of(i, Long.MAX_VALUE, 0, Long.MAX_VALUE, json);
            DocumentDescription document = placeholder
                                           ? builder.placeholder(key, null, false, builder.withoutVectors())
                                           : builder.document(key, new DocumentStamp(version, 3, false), json, false,
                                                              PathIndexer.NONE);
            // the vectors of a document are its own, as the map entry takes them from it
            PathIndexValues values = PathIndexValues.vectorsOf(vectors
                                                               ? builder.placeholder(key, null, false, ownVector(i))
                                                               : document);
            versions.put(key, new VersionMap.Entry(placeholder ? null : version, placeholder ? 0 : 3, placeholder,
                                                   false, values));
        }
        long measured = ObjectSizes.measureDeep(versions) - ObjectSizes.measureDeep(new VersionMap());
        String context = keyBytes + " bytes, vectors " + vectors + ", placeholder " + placeholder + ": counted " +
                         versions.bytes() + ", measured " + measured;
        assertThat(versions.bytes()).as(context).isGreaterThanOrEqualTo(measured);
        assertThat(versions.bytes()).as(context).isLessThanOrEqualTo(measured + measured / 10);
    }

    /**
     * The same for keys that the base table no longer has, whose entries share one object.
     */
    @Test
    public void testCountedHeapOfRemovedKeysIsTheMeasuredOne()
    {
        VersionMap versions = new VersionMap();
        Random random = new Random(0);
        int entries = 2000;
        for (int i = 0; i < entries; i++)
        {
            byte[] array = new byte[16];
            random.nextBytes(array);
            versions.put(DocumentBuilder.key(ByteBuffer.wrap(array), i * 7919L), VersionMap.Entry.REMOVED);
        }
        long measured = ObjectSizes.measureDeep(versions) - ObjectSizes.measureDeep(new VersionMap());
        String context = "counted " + versions.bytes() + ", measured " + measured;
        assertThat(versions.bytes()).as(context).isGreaterThanOrEqualTo(measured);
        assertThat(versions.bytes()).as(context).isLessThanOrEqualTo(measured + measured / 10);
    }

    private static PathIndexValues ownVector(int id)
    {
        return PathIndexValues.builder().vector(QueueFixture.NONCE, id + 1, id).build();
    }

    @Test
    public void testOnlyAPlaceholderHasNoVersion()
    {
        assertThatThrownBy(() -> new VersionMap.Entry(null, 0, false, false, null))
        .isInstanceOf(IllegalArgumentException.class);
    }
}
